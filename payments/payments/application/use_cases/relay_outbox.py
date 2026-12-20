from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime

from common_model.events import (
    PAYMENT_CREATED_EVENT,
    InvalidEventPayloadError,
    parse_payment_created_event,
)

from payments.application.errors import InvalidOutboxPayloadError
from payments.application.ports import EventPublisher, UnitOfWorkFactory


def _utcnow() -> datetime:
    return datetime.now(UTC)


class RelayOutboxUseCase:
    """Publishes unpublished outbox events with at-least-once delivery.

    Pending rows are locked with ``FOR UPDATE SKIP LOCKED`` and published
    inside the same transaction. ``published_at`` is committed only after the
    publisher confirms. A crash between broker confirm and database commit can
    publish an event twice; consumers are idempotent.
    """

    def __init__(
        self,
        uow_factory: UnitOfWorkFactory,
        publisher: EventPublisher,
        *,
        batch_size: int = 50,
        clock: Callable[[], datetime] = _utcnow,
    ) -> None:
        if batch_size < 1:
            raise ValueError("batch_size must be positive")
        self._uow_factory = uow_factory
        self._publisher = publisher
        self._batch_size = batch_size
        self._clock = clock

    async def run_once(self) -> int:
        async with self._uow_factory() as uow:
            entries = await uow.outbox.lock_pending(limit=self._batch_size)
            for entry in entries:
                if entry.event_type != PAYMENT_CREATED_EVENT:
                    raise InvalidOutboxPayloadError(
                        entry.id, f"unknown event_type {entry.event_type!r}"
                    )
                try:
                    event = parse_payment_created_event(entry.payload)
                except InvalidEventPayloadError as exc:
                    raise InvalidOutboxPayloadError(
                        entry.id, "payload is not a valid PaymentCreatedEvent"
                    ) from exc
                await self._publisher.publish(event, message_id=str(entry.id))
                await uow.outbox.mark_published(entry.id, self._clock())
            await uow.commit()
            return len(entries)

    async def delete_published_before(
        self, cutoff: datetime, *, batch_size: int = 1000
    ) -> int:
        """Deletes one batch of published rows whose publication is old."""

        async with self._uow_factory() as uow:
            deleted = await uow.outbox.delete_published_before(cutoff, limit=batch_size)
            await uow.commit()
            return deleted
