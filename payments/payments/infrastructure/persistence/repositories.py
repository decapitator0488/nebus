from __future__ import annotations

from datetime import datetime
from typing import Any, cast
from uuid import UUID

from common_model.enums import PaymentStatus
from sqlalchemy import CursorResult, delete, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from payments.application.errors import IdempotencyKeyAlreadyExistsError
from payments.application.ports import OutboxEvent
from payments.domain.entities import Payment
from payments.infrastructure.persistence.mappers import (
    outbox_to_domain,
    payment_to_domain,
    payment_to_model,
)
from payments.infrastructure.persistence.models import OutboxModel, PaymentModel

_TERMINAL_STATUSES = frozenset({PaymentStatus.SUCCEEDED, PaymentStatus.FAILED})
_IDEMPOTENCY_CONSTRAINT = "uq_payments_idempotency_key"


def is_idempotency_violation(exc: IntegrityError) -> bool:
    """Returns True when an IntegrityError is the idempotency-key unique race."""

    orig = exc.orig
    constraint_name = getattr(orig, "constraint_name", None)
    if constraint_name == _IDEMPOTENCY_CONSTRAINT:
        return True
    return _IDEMPOTENCY_CONSTRAINT in str(orig)


class SqlAlchemyPaymentRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get(self, payment_id: UUID) -> Payment | None:
        model = await self._session.get(
            PaymentModel, payment_id, populate_existing=True
        )
        return payment_to_domain(model) if model is not None else None

    async def get_by_idempotency_key(self, key: str) -> Payment | None:
        result = await self._session.execute(
            select(PaymentModel)
            .where(PaymentModel.idempotency_key == key)
            .execution_options(populate_existing=True)
        )
        model = result.scalar_one_or_none()
        return payment_to_domain(model) if model is not None else None

    async def add(self, payment: Payment) -> None:
        # Flush immediately: the payment row must exist before the outbox row
        # is inserted (FK outbox.payment_id -> payments.id), and a concurrent
        # idempotency-key race surfaces here as a domain-level port error.
        self._session.add(payment_to_model(payment))
        try:
            await self._session.flush()
        except IntegrityError as exc:
            if is_idempotency_violation(exc):
                raise IdempotencyKeyAlreadyExistsError(payment.idempotency_key) from exc
            raise

    async def mark_processed(
        self,
        payment_id: UUID,
        outcome: PaymentStatus,
        processed_at: datetime,
    ) -> bool:
        if outcome not in _TERMINAL_STATUSES:
            raise ValueError(f"terminal outcome expected, got {outcome!r}")
        result = await self._session.execute(
            update(PaymentModel)
            .where(
                PaymentModel.id == payment_id,
                PaymentModel.status == PaymentStatus.PENDING.value,
            )
            .values(status=outcome.value, processed_at=processed_at)
            .execution_options(synchronize_session=False)
        )
        return cast(CursorResult[Any], result).rowcount == 1

    async def mark_notified(self, payment_id: UUID, notified_at: datetime) -> None:
        await self._session.execute(
            update(PaymentModel)
            .where(PaymentModel.id == payment_id)
            .values(notified_at=notified_at)
            .execution_options(synchronize_session=False)
        )


class SqlAlchemyOutboxRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def add(self, event: OutboxEvent) -> None:
        self._session.add(
            OutboxModel(
                id=event.id,
                payment_id=event.payment_id,
                event_type=event.event_type,
                payload=event.payload,
                created_at=event.created_at,
                published_at=event.published_at,
            )
        )

    async def lock_pending(self, *, limit: int) -> list[OutboxEvent]:
        result = await self._session.execute(
            select(OutboxModel)
            .where(OutboxModel.published_at.is_(None))
            .order_by(OutboxModel.created_at, OutboxModel.id)
            .limit(limit)
            .with_for_update(skip_locked=True)
            .execution_options(populate_existing=True)
        )
        return [outbox_to_domain(model) for model in result.scalars().all()]

    async def mark_published(self, event_id: UUID, published_at: datetime) -> None:
        await self._session.execute(
            update(OutboxModel)
            .where(OutboxModel.id == event_id)
            .values(published_at=published_at)
            .execution_options(synchronize_session=False)
        )

    async def delete_published_before(
        self, cutoff: datetime, *, limit: int = 1000
    ) -> int:
        expired_ids = (
            select(OutboxModel.id)
            .where(
                OutboxModel.published_at.is_not(None),
                OutboxModel.published_at < cutoff,
            )
            .order_by(OutboxModel.created_at, OutboxModel.id)
            .limit(limit)
        )
        result = await self._session.execute(
            delete(OutboxModel).where(OutboxModel.id.in_(expired_ids))
        )
        return int(cast(CursorResult[Any], result).rowcount or 0)
