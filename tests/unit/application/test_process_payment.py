from __future__ import annotations

from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest
from common_model.enums import PaymentStatus
from common_model.events import PaymentCreatedEvent
from payments.application.errors import PaymentNotFoundError
from payments.application.use_cases.process_payment import ProcessPaymentUseCase

from tests.fakes import (
    FIXED_NOW,
    FakeGateway,
    FakeNotifier,
    InMemoryStore,
    InMemoryUnitOfWorkFactory,
    make_payment,
)

PAYMENT_ID = UUID("11111111-1111-1111-1111-111111111111")
EVENT_ID = UUID("22222222-2222-2222-2222-222222222222")


def _event(payment_id: UUID = PAYMENT_ID) -> PaymentCreatedEvent:
    return PaymentCreatedEvent(
        event_id=EVENT_ID,
        payment_id=payment_id,
        occurred_at=FIXED_NOW,
    )


def _use_case(
    store: InMemoryStore,
    gateway: FakeGateway,
    notifier: FakeNotifier,
) -> ProcessPaymentUseCase:
    clock = iter([FIXED_NOW + timedelta(seconds=3), FIXED_NOW + timedelta(seconds=4)])
    return ProcessPaymentUseCase(
        InMemoryUnitOfWorkFactory(store),
        gateway,
        notifier,
        clock=lambda: next(clock, FIXED_NOW + timedelta(seconds=9)),
    )


@pytest.mark.parametrize(
    ("outcome", "event_type"),
    [
        (PaymentStatus.SUCCEEDED, "payment.succeeded"),
        (PaymentStatus.FAILED, "payment.failed"),
    ],
)
async def test_processes_pending_payment_and_sends_webhook(
    outcome: PaymentStatus, event_type: str
) -> None:
    store = InMemoryStore()
    store.seed_payment(make_payment(payment_id=PAYMENT_ID))
    gateway = FakeGateway(outcome)
    notifier = FakeNotifier()

    result = await _use_case(store, gateway, notifier).execute(_event())

    assert result.status is outcome
    assert result.processed_now is True
    assert result.notified is True
    assert gateway.calls == [PAYMENT_ID]
    saved = store.payments[PAYMENT_ID]
    assert saved.status is outcome
    assert saved.processed_at == FIXED_NOW + timedelta(seconds=3)
    assert saved.notified_at == FIXED_NOW + timedelta(seconds=4)
    assert len(notifier.calls) == 1
    call = notifier.calls[0]
    assert call["url"] == "https://example.com/webhook"
    assert call["event_id"] == EVENT_ID
    assert call["attempt"] == 1
    payload = call["payload"]
    assert payload.event_id == EVENT_ID
    assert payload.event_type == event_type
    assert payload.payment_id == PAYMENT_ID
    assert payload.status is outcome
    assert payload.amount == saved.amount
    assert payload.currency == saved.currency
    assert payload.description == saved.description
    assert payload.metadata == saved.metadata
    assert payload.created_at == saved.created_at
    assert payload.processed_at == saved.processed_at


async def test_missing_payment_raises_not_found_and_skips_gateway() -> None:
    store = InMemoryStore()
    gateway = FakeGateway()
    notifier = FakeNotifier()

    with pytest.raises(PaymentNotFoundError):
        await _use_case(store, gateway, notifier).execute(_event(uuid4()))

    assert gateway.calls == []
    assert notifier.calls == []


async def test_duplicate_delivery_after_notification_is_ignored() -> None:
    store = InMemoryStore()
    terminal_at = FIXED_NOW + timedelta(seconds=1)
    notified_at = FIXED_NOW + timedelta(seconds=2)
    store.seed_payment(
        make_payment(
            payment_id=PAYMENT_ID,
            status=PaymentStatus.SUCCEEDED,
            processed_at=terminal_at,
            notified_at=notified_at,
        )
    )
    gateway = FakeGateway()
    notifier = FakeNotifier()

    result = await _use_case(store, gateway, notifier).execute(_event())

    assert result.notified is False
    assert result.processed_now is False
    assert gateway.calls == []
    assert notifier.calls == []
    saved = store.payments[PAYMENT_ID]
    assert saved.status is PaymentStatus.SUCCEEDED
    assert saved.notified_at == notified_at


async def test_retry_after_webhook_failure_resends_only_webhook() -> None:
    store = InMemoryStore()
    store.seed_payment(make_payment(payment_id=PAYMENT_ID))
    gateway = FakeGateway(PaymentStatus.SUCCEEDED)
    notifier = FakeNotifier(failures=1)
    use_case = _use_case(store, gateway, notifier)

    with pytest.raises(RuntimeError, match="webhook is unavailable"):
        await use_case.execute(_event(), attempt=1)

    after_failure = store.payments[PAYMENT_ID]
    assert after_failure.status is PaymentStatus.SUCCEEDED
    assert after_failure.processed_at is not None
    assert after_failure.notified_at is None
    assert len(gateway.calls) == 1

    result = await use_case.execute(_event(), attempt=2)

    assert result.notified is True
    assert result.processed_now is False
    assert len(gateway.calls) == 1, "gateway emulation must not be repeated"
    assert len(notifier.calls) == 2
    assert [call["attempt"] for call in notifier.calls] == [1, 2]
    assert notifier.calls[0]["payload"] == notifier.calls[1]["payload"]
    saved = store.payments[PAYMENT_ID]
    assert saved.status is PaymentStatus.SUCCEEDED
    assert saved.notified_at is not None


async def test_gateway_infrastructure_error_is_retryable() -> None:
    store = InMemoryStore()
    store.seed_payment(make_payment(payment_id=PAYMENT_ID))
    gateway = FakeGateway(
        PaymentStatus.SUCCEEDED, errors=[RuntimeError("gateway down")]
    )
    notifier = FakeNotifier()
    use_case = _use_case(store, gateway, notifier)

    with pytest.raises(RuntimeError, match="gateway down"):
        await use_case.execute(_event())

    assert store.payments[PAYMENT_ID].status is PaymentStatus.PENDING
    assert notifier.calls == []

    result = await use_case.execute(_event())

    assert result.status is PaymentStatus.SUCCEEDED
    assert len(gateway.calls) == 2
    assert len(notifier.calls) == 1


async def test_terminal_unnotified_payment_only_sends_webhook() -> None:
    store = InMemoryStore()
    processed_at = FIXED_NOW - timedelta(seconds=10)
    store.seed_payment(
        make_payment(
            payment_id=PAYMENT_ID,
            status=PaymentStatus.FAILED,
            processed_at=processed_at,
        )
    )
    gateway = FakeGateway()
    notifier = FakeNotifier()

    result = await _use_case(store, gateway, notifier).execute(_event(), attempt=3)

    assert result.notified is True
    assert gateway.calls == []
    assert len(notifier.calls) == 1
    assert notifier.calls[0]["attempt"] == 3
    payload = notifier.calls[0]["payload"]
    assert payload.event_type == "payment.failed"
    assert payload.processed_at == processed_at
    assert store.payments[PAYMENT_ID].notified_at is not None


async def test_clock_values_are_timezone_aware() -> None:
    store = InMemoryStore()
    store.seed_payment(make_payment(payment_id=PAYMENT_ID))
    await _use_case(store, FakeGateway(), FakeNotifier()).execute(_event())
    processed_at = store.payments[PAYMENT_ID].processed_at
    assert processed_at is not None
    assert processed_at.tzinfo is not None
    assert processed_at.utcoffset() == timedelta(0)
    assert datetime.now(UTC).tzinfo is not None
