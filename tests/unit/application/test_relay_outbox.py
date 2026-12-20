from __future__ import annotations

from datetime import UTC, datetime, timedelta
from uuid import UUID

import pytest
from common_model.events import PaymentCreatedEvent
from payments.application.errors import InvalidOutboxPayloadError
from payments.application.ports import OutboxEvent
from payments.application.use_cases.relay_outbox import RelayOutboxUseCase

from tests.fakes import (
    FIXED_NOW,
    FakePublisher,
    InMemoryStore,
    InMemoryUnitOfWorkFactory,
)


def _outbox_event(
    index: int,
    *,
    created_at: datetime | None = None,
    published_at: datetime | None = None,
    payload: dict[str, object] | None = None,
    event_type: str = "payment.created",
) -> OutboxEvent:
    event_id = UUID(f"00000000-0000-0000-0000-{index:012d}")
    payment_id = UUID(f"10000000-0000-0000-0000-{index:012d}")
    if payload is None:
        event = PaymentCreatedEvent(
            event_id=event_id,
            payment_id=payment_id,
            occurred_at=created_at or FIXED_NOW,
        )
        payload = event.model_dump(mode="json")
    return OutboxEvent(
        id=event_id,
        payment_id=payment_id,
        event_type=event_type,
        payload=payload,
        created_at=created_at or FIXED_NOW,
        published_at=published_at,
    )


async def test_publishes_pending_events_in_order_and_marks_them_published() -> None:
    store = InMemoryStore()
    later = store.seed_outbox(
        _outbox_event(3, created_at=FIXED_NOW + timedelta(seconds=2))
    )
    first = store.seed_outbox(_outbox_event(1, created_at=FIXED_NOW))
    second = store.seed_outbox(
        _outbox_event(2, created_at=FIXED_NOW + timedelta(seconds=1))
    )
    already = store.seed_outbox(
        _outbox_event(4, created_at=FIXED_NOW, published_at=FIXED_NOW)
    )
    publisher = FakePublisher()
    relay = RelayOutboxUseCase(
        InMemoryUnitOfWorkFactory(store),
        publisher,
        batch_size=2,
        clock=lambda: FIXED_NOW + timedelta(seconds=10),
    )

    published = await relay.run_once()

    assert published == 2
    assert [call["message_id"] for call in publisher.calls] == [
        str(first.id),
        str(second.id),
    ]
    assert all(
        isinstance(call["event"], PaymentCreatedEvent) for call in publisher.calls
    )
    assert store.outbox[first.id].published_at == FIXED_NOW + timedelta(seconds=10)
    assert store.outbox[second.id].published_at == FIXED_NOW + timedelta(seconds=10)
    assert store.outbox[later.id].published_at is None
    assert store.outbox[already.id].published_at == FIXED_NOW
    assert store.commits == 1

    assert await relay.run_once() == 1
    assert [call["message_id"] for call in publisher.calls][-1] == str(later.id)


async def test_publish_failure_rolls_back_publication_marks() -> None:
    store = InMemoryStore()
    first = store.seed_outbox(_outbox_event(1))
    second = store.seed_outbox(
        _outbox_event(2, created_at=FIXED_NOW + timedelta(seconds=1))
    )
    publisher = FakePublisher(fail_on=1)
    relay = RelayOutboxUseCase(InMemoryUnitOfWorkFactory(store), publisher)

    with pytest.raises(RuntimeError, match="broker is unavailable"):
        await relay.run_once()

    assert len(publisher.calls) == 1
    assert store.commits == 0
    assert store.outbox[first.id].published_at is None
    assert store.outbox[second.id].published_at is None

    assert await relay.run_once() == 2
    assert store.outbox[first.id].published_at is not None
    assert store.outbox[second.id].published_at is not None


async def test_invalid_outbox_payload_raises_without_publishing() -> None:
    store = InMemoryStore()
    store.seed_outbox(_outbox_event(1, payload={"event_id": "broken"}))
    publisher = FakePublisher()
    relay = RelayOutboxUseCase(InMemoryUnitOfWorkFactory(store), publisher)

    with pytest.raises(InvalidOutboxPayloadError):
        await relay.run_once()

    assert publisher.calls == []
    assert store.commits == 0
    assert store.outbox[next(iter(store.outbox))].published_at is None


async def test_unknown_event_type_raises_without_publishing() -> None:
    store = InMemoryStore()
    store.seed_outbox(_outbox_event(1, event_type="payment.unknown"))
    publisher = FakePublisher()
    relay = RelayOutboxUseCase(InMemoryUnitOfWorkFactory(store), publisher)

    with pytest.raises(InvalidOutboxPayloadError):
        await relay.run_once()

    assert publisher.calls == []


async def test_cleanup_deletes_only_old_published_events() -> None:
    store = InMemoryStore()
    now = datetime(2026, 1, 10, tzinfo=UTC)
    old = now - timedelta(hours=200)
    recent = now - timedelta(hours=1)
    old_published = store.seed_outbox(
        _outbox_event(1, created_at=old, published_at=old)
    )
    recent_published = store.seed_outbox(
        _outbox_event(2, created_at=recent, published_at=recent)
    )
    old_unpublished = store.seed_outbox(_outbox_event(3, created_at=old))
    relay = RelayOutboxUseCase(InMemoryUnitOfWorkFactory(store), FakePublisher())

    deleted = await relay.delete_published_before(now - timedelta(hours=168))

    assert deleted == 1
    assert old_published.id not in store.outbox
    assert recent_published.id in store.outbox
    assert old_unpublished.id in store.outbox
    assert store.commits == 1


async def test_cleanup_respects_batch_limit() -> None:
    store = InMemoryStore()
    now = datetime(2026, 1, 10, tzinfo=UTC)
    old = now - timedelta(hours=200)
    for index in range(1, 4):
        store.seed_outbox(_outbox_event(index, created_at=old, published_at=old))
    relay = RelayOutboxUseCase(InMemoryUnitOfWorkFactory(store), FakePublisher())

    assert await relay.delete_published_before(now, batch_size=2) == 2
    assert await relay.delete_published_before(now, batch_size=2) == 1
    assert store.outbox == {}


@pytest.mark.parametrize("batch_size", [0, -1])
def test_batch_size_must_be_positive(batch_size: int) -> None:
    with pytest.raises(ValueError):
        RelayOutboxUseCase(
            InMemoryUnitOfWorkFactory(InMemoryStore()),
            FakePublisher(),
            batch_size=batch_size,
        )
