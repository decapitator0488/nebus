from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime
from uuid import UUID, uuid4

from common_model.events import PAYMENT_CREATED_EVENT, PaymentCreatedEvent

from payments.application.commands import CreatePaymentCommand, normalize_amount
from payments.application.errors import (
    IdempotencyConflictError,
    IdempotencyKeyAlreadyExistsError,
)
from payments.application.ports import OutboxEvent, UnitOfWorkFactory
from payments.domain.entities import Payment


def _utcnow() -> datetime:
    return datetime.now(UTC)


class CreatePaymentUseCase:
    """Creates a payment and its outbox event in one transaction.

    A repeated request with the same idempotency key and equivalent payload
    returns the existing payment without adding a new outbox event. Reusing
    the key with a different payload raises ``IdempotencyConflictError``. A
    concurrent insert with the same key is resolved by re-reading the payment
    after the unique constraint violation.
    """

    def __init__(
        self,
        uow_factory: UnitOfWorkFactory,
        *,
        clock: Callable[[], datetime] = _utcnow,
        id_factory: Callable[[], UUID] = uuid4,
    ) -> None:
        self._uow_factory = uow_factory
        self._clock = clock
        self._id_factory = id_factory

    async def execute(self, command: CreatePaymentCommand) -> Payment:
        idempotency_key = command.idempotency_key.strip()
        request_hash = command.request_hash

        try:
            async with self._uow_factory() as uow:
                existing = await uow.payments.get_by_idempotency_key(idempotency_key)
                if existing is not None:
                    return self._resolve_existing(
                        existing, request_hash, idempotency_key
                    )

                now = self._clock()
                payment_id = self._id_factory()
                event_id = self._id_factory()
                payment = Payment.create(
                    id=payment_id,
                    idempotency_key=idempotency_key,
                    request_hash=request_hash,
                    amount=normalize_amount(command.amount),
                    currency=command.currency,
                    description=command.description,
                    metadata=command.metadata,
                    webhook_url=command.webhook_url,
                    created_at=now,
                )
                event = PaymentCreatedEvent(
                    event_id=event_id,
                    payment_id=payment.id,
                    occurred_at=now,
                )
                outbox_event = OutboxEvent(
                    id=event_id,
                    payment_id=payment.id,
                    event_type=PAYMENT_CREATED_EVENT,
                    payload=event.model_dump(mode="json"),
                    created_at=now,
                )
                await uow.payments.add(payment)
                await uow.outbox.add(outbox_event)
                await uow.commit()
                return payment
        except IdempotencyKeyAlreadyExistsError as exc:
            async with self._uow_factory() as uow:
                existing = await uow.payments.get_by_idempotency_key(idempotency_key)
            if existing is None:
                raise
            if existing.request_hash != request_hash:
                raise IdempotencyConflictError(idempotency_key) from exc
            return existing

    @staticmethod
    def _resolve_existing(
        existing: Payment, request_hash: str, idempotency_key: str
    ) -> Payment:
        if existing.request_hash != request_hash:
            raise IdempotencyConflictError(idempotency_key)
        return existing
