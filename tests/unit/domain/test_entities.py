from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from uuid import uuid4

import pytest
from common_model.enums import Currency, PaymentStatus
from payments.domain.entities import Payment
from payments.domain.errors import InvalidPaymentError, InvalidStatusTransitionError

CREATED_AT = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)


def _new_payment(**overrides: object) -> Payment:
    values: dict[str, object] = {
        "id": uuid4(),
        "idempotency_key": "  order-1  ",
        "request_hash": "a" * 64,
        "amount": Decimal("100"),
        "currency": Currency.RUB,
        "description": "Test order",
        "metadata": {"order": 1},
        "webhook_url": "https://example.com/webhook",
        "created_at": CREATED_AT,
    }
    values.update(overrides)
    return Payment.create(**values)  # type: ignore[arg-type]


def test_new_payment_is_pending_and_normalized() -> None:
    payment = _new_payment()

    assert payment.status is PaymentStatus.PENDING
    assert payment.amount == Decimal("100.00")
    assert payment.idempotency_key == "order-1"
    assert payment.processed_at is None
    assert payment.notified_at is None
    assert payment.is_terminal is False


@pytest.mark.parametrize("outcome", [PaymentStatus.SUCCEEDED, PaymentStatus.FAILED])
def test_pending_payment_completes_to_terminal_status(
    outcome: PaymentStatus,
) -> None:
    payment = _new_payment()
    processed_at = datetime(2026, 1, 1, 12, 1, tzinfo=UTC)

    payment.complete(outcome, processed_at)

    assert payment.status is outcome
    assert payment.processed_at == processed_at
    assert payment.is_terminal is True


def test_terminal_payment_cannot_transition_again() -> None:
    payment = _new_payment()
    payment.complete(PaymentStatus.SUCCEEDED, CREATED_AT)

    with pytest.raises(InvalidStatusTransitionError):
        payment.complete(PaymentStatus.FAILED, CREATED_AT)


def test_payment_cannot_complete_to_non_terminal_status() -> None:
    payment = _new_payment()

    with pytest.raises(InvalidStatusTransitionError):
        payment.complete(PaymentStatus.PENDING, CREATED_AT)


def test_pending_payment_cannot_be_marked_notified() -> None:
    payment = _new_payment()

    with pytest.raises(InvalidStatusTransitionError):
        payment.mark_notified(CREATED_AT)


def test_terminal_payment_can_be_marked_notified_only_once() -> None:
    payment = _new_payment()
    payment.complete(PaymentStatus.SUCCEEDED, CREATED_AT)
    notified_at = datetime(2026, 1, 1, 12, 2, tzinfo=UTC)

    payment.mark_notified(notified_at)

    assert payment.notified_at == notified_at
    with pytest.raises(InvalidStatusTransitionError):
        payment.mark_notified(notified_at)


@pytest.mark.parametrize(
    "overrides",
    [
        {"amount": Decimal("0")},
        {"amount": Decimal("-1")},
        {"idempotency_key": "   "},
        {"idempotency_key": "x" * 256},
        {"description": "x" * 1025},
        {"webhook_url": ""},
    ],
)
def test_payment_invariants(overrides: dict[str, object]) -> None:
    with pytest.raises(InvalidPaymentError):
        _new_payment(**overrides)
