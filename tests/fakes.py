"""In-memory fakes for application port tests."""

from __future__ import annotations

from copy import deepcopy
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any
from uuid import UUID, uuid4

from common_model.enums import Currency, PaymentStatus
from common_model.events import PaymentCreatedEvent
from common_model.webhooks import WebhookPayload
from payments.application.errors import IdempotencyKeyAlreadyExistsError
from payments.application.ports import OutboxEvent
from payments.domain.entities import Payment

FIXED_NOW = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)


def make_payment(
    *,
    payment_id: UUID | None = None,
    idempotency_key: str = "key-1",
    request_hash: str = "hash-1",
    amount: Decimal = Decimal("100.00"),
    currency: Currency = Currency.RUB,
    description: str = "Order",
    metadata: dict[str, Any] | None = None,
    webhook_url: str = "https://example.com/webhook",
    created_at: datetime = FIXED_NOW,
    status: PaymentStatus = PaymentStatus.PENDING,
    processed_at: datetime | None = None,
    notified_at: datetime | None = None,
) -> Payment:
    payment = Payment.create(
        id=payment_id or uuid4(),
        idempotency_key=idempotency_key,
        request_hash=request_hash,
        amount=amount,
        currency=currency,
        description=description,
        metadata=metadata or {},
        webhook_url=webhook_url,
        created_at=created_at,
    )
    if status is not PaymentStatus.PENDING:
        payment.complete(status, processed_at or FIXED_NOW)
    if notified_at is not None:
        payment.mark_notified(notified_at)
    return payment


@dataclass
class InMemoryStore:
    payments: dict[UUID, Payment] = field(default_factory=dict)
    outbox: dict[UUID, OutboxEvent] = field(default_factory=dict)
    commits: int = 0

    def seed_payment(self, payment: Payment) -> Payment:
        self.payments[payment.id] = deepcopy(payment)
        return payment

    def seed_outbox(self, event: OutboxEvent) -> OutboxEvent:
        self.outbox[event.id] = deepcopy(event)
        return event


class InMemoryUnitOfWork:
    """Transaction-scoped fake with snapshot/commit/rollback semantics."""

    def __init__(self, store: InMemoryStore) -> None:
        self._store = store
        self._working_payments: dict[UUID, Payment] = {}
        self._working_outbox: dict[UUID, OutboxEvent] = {}
        self._payments: InMemoryPaymentRepository | None = None
        self._outbox: InMemoryOutboxRepository | None = None

    @property
    def payments(self) -> InMemoryPaymentRepository:
        assert self._payments is not None, "unit of work is not entered"
        return self._payments

    @property
    def outbox(self) -> InMemoryOutboxRepository:
        assert self._outbox is not None, "unit of work is not entered"
        return self._outbox

    async def __aenter__(self) -> InMemoryUnitOfWork:
        self._working_payments = deepcopy(self._store.payments)
        self._working_outbox = deepcopy(self._store.outbox)
        self._payments = InMemoryPaymentRepository(self)
        self._outbox = InMemoryOutboxRepository(self)
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: Any,
    ) -> None:
        if exc_type is not None:
            await self.rollback()

    async def commit(self) -> None:
        self._store.payments = deepcopy(self._working_payments)
        self._store.outbox = deepcopy(self._working_outbox)
        self._store.commits += 1

    async def rollback(self) -> None:
        self._working_payments = deepcopy(self._store.payments)
        self._working_outbox = deepcopy(self._store.outbox)


class InMemoryPaymentRepository:
    def __init__(self, uow: InMemoryUnitOfWork) -> None:
        self._uow = uow

    async def get(self, payment_id: UUID) -> Payment | None:
        payment = self._uow._working_payments.get(payment_id)
        return deepcopy(payment) if payment is not None else None

    async def get_by_idempotency_key(self, key: str) -> Payment | None:
        for payment in self._uow._working_payments.values():
            if payment.idempotency_key == key:
                return deepcopy(payment)
        return None

    async def add(self, payment: Payment) -> None:
        self._uow._working_payments[payment.id] = deepcopy(payment)

    async def mark_processed(
        self,
        payment_id: UUID,
        outcome: PaymentStatus,
        processed_at: datetime,
    ) -> bool:
        payment = self._uow._working_payments.get(payment_id)
        if payment is None or payment.status is not PaymentStatus.PENDING:
            return False
        payment.complete(outcome, processed_at)
        return True

    async def mark_notified(self, payment_id: UUID, notified_at: datetime) -> None:
        payment = self._uow._working_payments.get(payment_id)
        if payment is not None and payment.notified_at is None:
            payment.mark_notified(notified_at)


class InMemoryOutboxRepository:
    def __init__(self, uow: InMemoryUnitOfWork) -> None:
        self._uow = uow

    async def add(self, event: OutboxEvent) -> None:
        self._uow._working_outbox[event.id] = deepcopy(event)

    async def lock_pending(self, *, limit: int) -> list[OutboxEvent]:
        pending = [
            event
            for event in self._uow._working_outbox.values()
            if event.published_at is None
        ]
        pending.sort(key=lambda event: (event.created_at, event.id))
        return [deepcopy(event) for event in pending[:limit]]

    async def mark_published(self, event_id: UUID, published_at: datetime) -> None:
        event = self._uow._working_outbox.get(event_id)
        if event is not None:
            event.published_at = published_at

    async def delete_published_before(
        self, cutoff: datetime, *, limit: int = 1000
    ) -> int:
        expired = [
            event
            for event in self._uow._working_outbox.values()
            if event.published_at is not None and event.published_at < cutoff
        ]
        expired.sort(key=lambda event: (event.created_at, event.id))
        for event in expired[:limit]:
            del self._uow._working_outbox[event.id]
        return min(len(expired), limit)


class InMemoryUnitOfWorkFactory:
    def __init__(self, store: InMemoryStore) -> None:
        self.store = store
        self.opened = 0

    def __call__(self) -> InMemoryUnitOfWork:
        self.opened += 1
        return InMemoryUnitOfWork(self.store)


class RacingUnitOfWork(InMemoryUnitOfWork):
    """Simulates a concurrent insert winning the idempotency-key race."""

    def __init__(self, store: InMemoryStore, winner: Payment) -> None:
        super().__init__(store)
        self._winner = winner

    async def commit(self) -> None:
        self._store.payments[self._winner.id] = deepcopy(self._winner)
        raise IdempotencyKeyAlreadyExistsError()


class RacingUnitOfWorkFactory(InMemoryUnitOfWorkFactory):
    def __init__(self, store: InMemoryStore, winner: Payment) -> None:
        super().__init__(store)
        self._winner = winner
        self._raced = False

    def __call__(self) -> InMemoryUnitOfWork:
        self.opened += 1
        if not self._raced:
            self._raced = True
            return RacingUnitOfWork(self.store, self._winner)
        return InMemoryUnitOfWork(self.store)


class FakeGateway:
    def __init__(
        self,
        outcome: PaymentStatus = PaymentStatus.SUCCEEDED,
        *,
        errors: list[Exception] | None = None,
    ) -> None:
        self.outcome = outcome
        self.calls: list[UUID] = []
        self._errors = list(errors or [])

    async def process(self, payment: Payment) -> PaymentStatus:
        self.calls.append(payment.id)
        if self._errors:
            raise self._errors.pop(0)
        return self.outcome


class FakeNotifier:
    def __init__(self, *, failures: int = 0) -> None:
        self.calls: list[dict[str, Any]] = []
        self._failures = failures

    async def notify(
        self,
        url: str,
        payload: WebhookPayload,
        *,
        event_id: UUID,
        attempt: int,
    ) -> None:
        self.calls.append(
            {
                "url": url,
                "payload": payload,
                "event_id": event_id,
                "attempt": attempt,
            }
        )
        if self._failures > 0:
            self._failures -= 1
            raise RuntimeError("webhook is unavailable")


class FakePublisher:
    def __init__(self, *, fail_on: int | None = None) -> None:
        self.calls: list[dict[str, Any]] = []
        self._fail_on = fail_on
        self._failed_once = False

    async def publish(
        self,
        event: PaymentCreatedEvent,
        *,
        message_id: str | None = None,
    ) -> None:
        if (
            self._fail_on is not None
            and not self._failed_once
            and len(self.calls) == self._fail_on
        ):
            self._failed_once = True
            raise RuntimeError("broker is unavailable")
        self.calls.append({"event": event, "message_id": message_id})
