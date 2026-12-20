"""Ports (interfaces) that infrastructure adapters implement."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Protocol, Self
from uuid import UUID

from common_model.enums import PaymentStatus
from common_model.events import PaymentCreatedEvent
from common_model.webhooks import WebhookPayload

from payments.domain.entities import Payment


@dataclass(slots=True)
class OutboxEvent:
    """Persistence-agnostic representation of an outbox row."""

    id: UUID
    payment_id: UUID
    event_type: str
    payload: dict[str, Any]
    created_at: datetime
    published_at: datetime | None = None


class PaymentRepository(Protocol):
    async def get(self, payment_id: UUID) -> Payment | None: ...

    async def get_by_idempotency_key(self, key: str) -> Payment | None: ...

    async def add(self, payment: Payment) -> None: ...

    async def mark_processed(
        self,
        payment_id: UUID,
        outcome: PaymentStatus,
        processed_at: datetime,
    ) -> bool:
        """Conditionally updates a pending payment; returns True if updated."""
        ...

    async def mark_notified(self, payment_id: UUID, notified_at: datetime) -> None: ...


class OutboxRepository(Protocol):
    async def add(self, event: OutboxEvent) -> None: ...

    async def lock_pending(self, *, limit: int) -> list[OutboxEvent]:
        """Locks and returns the oldest unpublished rows (SKIP LOCKED)."""
        ...

    async def mark_published(self, event_id: UUID, published_at: datetime) -> None: ...

    async def delete_published_before(
        self, cutoff: datetime, *, limit: int = 1000
    ) -> int: ...


class UnitOfWork(Protocol):
    payments: PaymentRepository
    outbox: OutboxRepository

    async def __aenter__(self) -> Self: ...

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: Any,
    ) -> None: ...

    async def commit(self) -> None: ...

    async def rollback(self) -> None: ...


UnitOfWorkFactory = Callable[[], UnitOfWork]


class PaymentGateway(Protocol):
    async def process(self, payment: Payment) -> PaymentStatus: ...


class WebhookNotifier(Protocol):
    async def notify(
        self,
        url: str,
        payload: WebhookPayload,
        *,
        event_id: UUID,
        attempt: int,
    ) -> None: ...


class EventPublisher(Protocol):
    async def publish(
        self,
        event: PaymentCreatedEvent,
        *,
        message_id: str | None = None,
    ) -> None: ...
