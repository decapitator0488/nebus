from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any

from common_model.enums import Currency

_CENT = Decimal("0.01")


def normalize_amount(amount: Decimal) -> Decimal:
    return amount.quantize(_CENT)


def compute_request_hash(command: CreatePaymentCommand) -> str:
    """Hashes the canonical request so equivalent payloads match.

    The amount is normalized to two decimal places, metadata keys are sorted
    recursively and the resulting JSON is encoded as UTF-8 without extra
    whitespace.
    """

    canonical = {
        "amount": format(normalize_amount(command.amount), "f"),
        "currency": Currency(command.currency).value,
        "description": command.description,
        "metadata": command.metadata,
        "webhook_url": command.webhook_url,
    }
    encoded = json.dumps(
        canonical,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


@dataclass(frozen=True, slots=True)
class CreatePaymentCommand:
    """Validated input of the create-payment use case."""

    idempotency_key: str
    amount: Decimal
    currency: Currency
    webhook_url: str
    description: str = ""
    metadata: dict[str, Any] = field(default_factory=dict)

    @property
    def request_hash(self) -> str:
        return compute_request_hash(self)
