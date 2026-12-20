from __future__ import annotations

import hashlib
import json
from decimal import Decimal

import pytest
from common_model.enums import Currency
from payments.application.commands import (
    CreatePaymentCommand,
    compute_request_hash,
    normalize_amount,
)


def _command(**overrides: object) -> CreatePaymentCommand:
    values: dict[str, object] = {
        "idempotency_key": "key-1",
        "amount": Decimal("100.00"),
        "currency": Currency.RUB,
        "description": "Order",
        "metadata": {"a": 1, "b": [1, 2]},
        "webhook_url": "https://example.com/webhook",
    }
    values.update(overrides)
    return CreatePaymentCommand(**values)  # type: ignore[arg-type]


def test_request_hash_is_stable_for_equivalent_payloads() -> None:
    assert (
        _command(amount=Decimal("100")).request_hash
        == _command(amount=Decimal("100.00")).request_hash
    )
    assert (
        _command(metadata={"b": [1, 2], "a": 1}).request_hash
        == _command(metadata={"a": 1, "b": [1, 2]}).request_hash
    )
    assert (
        _command(description="").request_hash == _command(description="").request_hash
    )


def test_request_hash_matches_documented_canonical_form() -> None:
    command = _command(amount=Decimal("100"))
    canonical = {
        "amount": "100.00",
        "currency": "RUB",
        "description": "Order",
        "metadata": {"a": 1, "b": [1, 2]},
        "webhook_url": "https://example.com/webhook",
    }
    expected = hashlib.sha256(
        json.dumps(
            canonical,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
        ).encode("utf-8")
    ).hexdigest()

    assert compute_request_hash(command) == expected


def test_request_hash_changes_with_any_field() -> None:
    base = _command().request_hash
    variants = [
        _command(amount=Decimal("100.01")),
        _command(currency=Currency.USD),
        _command(description="Another order"),
        _command(metadata={"a": 2, "b": [1, 2]}),
        _command(webhook_url="https://example.com/other"),
    ]
    assert all(variant.request_hash != base for variant in variants)


def test_normalize_amount() -> None:
    assert normalize_amount(Decimal("100")) == Decimal("100.00")
    assert normalize_amount(Decimal("10.5")) == Decimal("10.50")


def test_request_hash_rejects_non_json_metadata() -> None:
    with pytest.raises(ValueError):
        compute_request_hash(_command(metadata={"bad": float("nan")}))
