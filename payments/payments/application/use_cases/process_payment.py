from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Literal
from uuid import UUID

from common_model.enums import Currency, PaymentStatus
from common_model.events import PaymentCreatedEvent
from common_model.webhooks import WebhookPayload

from payments.application.errors import PaymentNotFoundError, PaymentStillPendingError
from payments.application.ports import (
    PaymentGateway,
    UnitOfWorkFactory,
    WebhookNotifier,
)
from payments.domain.entities import Payment


def _utcnow() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True, slots=True)
class ProcessPaymentResult:
    payment_id: UUID
    status: PaymentStatus
    processed_now: bool
    notified: bool


class ProcessPaymentUseCase:
    """Processes a ``payment.created`` event idempotently.

    1. If the payment is ``pending``, the gateway is called once and the
       terminal status is persisted with a conditional update. The emulation
       is never repeated for an already terminal payment.
    2. If ``notified_at`` is empty, the webhook is sent and recorded. A
       repeated delivery after successful notification is ignored.
    Infrastructure failures (gateway/database/webhook) propagate to the
    consumer's retry middleware.
    """

    def __init__(
        self,
        uow_factory: UnitOfWorkFactory,
        gateway: PaymentGateway,
        notifier: WebhookNotifier,
        *,
        clock: Callable[[], datetime] = _utcnow,
    ) -> None:
        self._uow_factory = uow_factory
        self._gateway = gateway
        self._notifier = notifier
        self._clock = clock

    async def execute(
        self, event: PaymentCreatedEvent, *, attempt: int = 1
    ) -> ProcessPaymentResult:
        processed_now = await self._process_if_pending(event)
        payment = await self._load(event)

        if payment.status is PaymentStatus.PENDING:
            # The conditional update lost or did not become visible yet.
            raise PaymentStillPendingError(payment.id)

        if payment.notified_at is not None:
            return ProcessPaymentResult(
                payment_id=payment.id,
                status=payment.status,
                processed_now=processed_now,
                notified=False,
            )

        payload = self._build_webhook_payload(event, payment)
        await self._notifier.notify(
            payment.webhook_url,
            payload,
            event_id=event.event_id,
            attempt=attempt,
        )
        notified_at = self._clock()
        async with self._uow_factory() as uow:
            await uow.payments.mark_notified(payment.id, notified_at)
            await uow.commit()
        return ProcessPaymentResult(
            payment_id=payment.id,
            status=payment.status,
            processed_now=processed_now,
            notified=True,
        )

    async def _process_if_pending(self, event: PaymentCreatedEvent) -> bool:
        async with self._uow_factory() as uow:
            payment = await uow.payments.get(event.payment_id)
        if payment is None:
            raise PaymentNotFoundError(event.payment_id)
        if payment.status is not PaymentStatus.PENDING:
            return False

        outcome = await self._gateway.process(payment)
        processed_at = self._clock()
        async with self._uow_factory() as uow:
            updated = await uow.payments.mark_processed(
                payment.id, outcome, processed_at
            )
            if updated:
                await uow.commit()
            else:
                await uow.rollback()
        return updated

    async def _load(self, event: PaymentCreatedEvent) -> Payment:
        async with self._uow_factory() as uow:
            payment = await uow.payments.get(event.payment_id)
        if payment is None:
            raise PaymentNotFoundError(event.payment_id)
        return payment

    @staticmethod
    def _build_webhook_payload(
        event: PaymentCreatedEvent, payment: Payment
    ) -> WebhookPayload:
        event_type: Literal["payment.succeeded", "payment.failed"] = (
            "payment.succeeded"
            if payment.status is PaymentStatus.SUCCEEDED
            else "payment.failed"
        )
        return WebhookPayload(
            event_id=event.event_id,
            event_type=event_type,
            payment_id=payment.id,
            status=payment.status,
            amount=payment.amount,
            currency=Currency(payment.currency),
            description=payment.description,
            metadata=payment.metadata,
            created_at=payment.created_at,
            processed_at=payment.processed_at,
        )
