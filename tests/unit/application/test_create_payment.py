from __future__ import annotations

from decimal import Decimal
from uuid import UUID

import pytest
from common_model.enums import Currency, PaymentStatus
from payments.application.commands import CreatePaymentCommand
from payments.application.errors import IdempotencyConflictError, PaymentNotFoundError
from payments.application.use_cases.create_payment import CreatePaymentUseCase
from payments.application.use_cases.get_payment import GetPaymentUseCase

from tests.fakes import (
    FIXED_NOW,
    InMemoryStore,
    InMemoryUnitOfWorkFactory,
    RacingUnitOfWorkFactory,
    make_payment,
)

PAYMENT_ID = UUID("11111111-1111-1111-1111-111111111111")
EVENT_ID = UUID("22222222-2222-2222-2222-222222222222")


def _command(**overrides: object) -> CreatePaymentCommand:
    values: dict[str, object] = {
        "idempotency_key": "  idem-1  ",
        "amount": Decimal("100"),
        "currency": Currency.RUB,
        "description": "Order",
        "metadata": {"b": 2, "a": 1},
        "webhook_url": "https://example.com/webhook",
    }
    values.update(overrides)
    return CreatePaymentCommand(**values)  # type: ignore[arg-type]


def _use_case(factory: InMemoryUnitOfWorkFactory) -> CreatePaymentUseCase:
    ids = iter([PAYMENT_ID, EVENT_ID])
    return CreatePaymentUseCase(
        factory, clock=lambda: FIXED_NOW, id_factory=lambda: next(ids)
    )


async def test_creates_pending_payment_and_outbox_event_atomically() -> None:
    store = InMemoryStore()
    factory = InMemoryUnitOfWorkFactory(store)
    use_case = _use_case(factory)

    payment = await use_case.execute(_command())

    assert payment.id == PAYMENT_ID
    assert payment.status is PaymentStatus.PENDING
    assert payment.amount == Decimal("100.00")
    assert payment.idempotency_key == "idem-1"
    assert payment.created_at == FIXED_NOW
    assert store.commits == 1
    assert list(store.payments) == [PAYMENT_ID]
    assert list(store.outbox) == [EVENT_ID]
    outbox = store.outbox[EVENT_ID]
    assert outbox.payment_id == PAYMENT_ID
    assert outbox.event_type == "payment.created"
    assert outbox.payload == {
        "event_id": str(EVENT_ID),
        "event_type": "payment.created",
        "payment_id": str(PAYMENT_ID),
        "occurred_at": "2026-01-02T03:04:05Z",
    }
    assert outbox.published_at is None


async def test_same_key_and_equivalent_body_returns_existing_without_new_outbox() -> (
    None
):
    store = InMemoryStore()
    factory = InMemoryUnitOfWorkFactory(store)
    use_case = _use_case(factory)
    first = await use_case.execute(_command())

    second = await use_case.execute(
        _command(
            idempotency_key="idem-1",
            amount=Decimal("100.00"),
            metadata={"a": 1, "b": 2},
        )
    )

    assert second.id == first.id
    assert store.commits == 1
    assert len(store.payments) == 1
    assert len(store.outbox) == 1


async def test_same_key_with_different_body_raises_conflict() -> None:
    store = InMemoryStore()
    use_case = _use_case(InMemoryUnitOfWorkFactory(store))
    await use_case.execute(_command())

    with pytest.raises(IdempotencyConflictError) as exc_info:
        await use_case.execute(_command(amount=Decimal("100.01")))

    assert exc_info.value.idempotency_key == "idem-1"
    assert len(store.payments) == 1
    assert len(store.outbox) == 1


async def test_concurrent_same_key_same_body_returns_winner() -> None:
    store = InMemoryStore()
    command = _command()
    winner = make_payment(
        payment_id=PAYMENT_ID,
        idempotency_key="idem-1",
        request_hash=command.request_hash,
    )
    factory = RacingUnitOfWorkFactory(store, winner)
    use_case = _use_case(factory)  # type: ignore[arg-type]

    result = await use_case.execute(command)

    assert result.id == winner.id
    assert len(store.payments) == 1
    assert len(store.outbox) == 0
    assert factory.opened == 2


async def test_concurrent_same_key_different_body_raises_conflict() -> None:
    store = InMemoryStore()
    command = _command()
    winner = make_payment(
        payment_id=PAYMENT_ID,
        idempotency_key="idem-1",
        request_hash="different-hash",
    )
    use_case = _use_case(RacingUnitOfWorkFactory(store, winner))  # type: ignore[arg-type]

    with pytest.raises(IdempotencyConflictError):
        await use_case.execute(command)


async def test_get_payment_returns_entity_or_raises_not_found() -> None:
    store = InMemoryStore()
    payment = store.seed_payment(make_payment(payment_id=PAYMENT_ID))
    use_case = GetPaymentUseCase(InMemoryUnitOfWorkFactory(store))

    assert (await use_case.execute(PAYMENT_ID)).id == payment.id

    with pytest.raises(PaymentNotFoundError) as exc_info:
        await use_case.execute(UUID("33333333-3333-3333-3333-333333333333"))
    assert exc_info.value.payment_id == UUID("33333333-3333-3333-3333-333333333333")
