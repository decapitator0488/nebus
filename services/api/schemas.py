from __future__ import annotations

import json
import math
from datetime import datetime
from decimal import Decimal
from typing import Annotated, Any
from uuid import UUID

from common_model.enums import Currency, PaymentStatus
from payments.application.commands import CreatePaymentCommand
from payments.domain.entities import Payment
from pydantic import BaseModel, ConfigDict, Field, HttpUrl, JsonValue, field_validator

Amount = Annotated[
    Decimal,
    Field(
        gt=0,
        max_digits=18,
        decimal_places=2,
        description="Positive amount with up to 2 decimal places.",
    ),
]
Metadata = dict[str, JsonValue]
METADATA_MAX_BYTES = 16 * 1024


def _ensure_finite_numbers(value: Any) -> None:
    if isinstance(value, float) and not math.isfinite(value):
        raise ValueError("metadata must not contain NaN or Infinity")
    if isinstance(value, dict):
        for item in value.values():
            _ensure_finite_numbers(item)
    elif isinstance(value, list):
        for item in value:
            _ensure_finite_numbers(item)


class PaymentCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    amount: Amount
    currency: Currency
    description: Annotated[str, Field(max_length=1024)] = ""
    metadata: Annotated[Metadata, Field(default_factory=dict)]
    webhook_url: Annotated[
        HttpUrl,
        Field(description="HTTP(S) URL that receives the payment result."),
    ]

    @field_validator("metadata")
    @classmethod
    def _validate_metadata(cls, value: Metadata) -> Metadata:
        _ensure_finite_numbers(value)
        size = len(
            json.dumps(
                value,
                ensure_ascii=False,
                separators=(",", ":"),
                allow_nan=False,
            ).encode("utf-8")
        )
        if size > METADATA_MAX_BYTES:
            raise ValueError(f"metadata must not exceed {METADATA_MAX_BYTES} bytes")
        return value

    def to_command(self, *, idempotency_key: str) -> CreatePaymentCommand:
        return CreatePaymentCommand(
            idempotency_key=idempotency_key,
            amount=self.amount,
            currency=self.currency,
            description=self.description,
            metadata=dict(self.metadata),
            webhook_url=str(self.webhook_url),
        )


class PaymentAcceptedResponse(BaseModel):
    payment_id: UUID
    status: PaymentStatus
    created_at: datetime

    @classmethod
    def from_payment(cls, payment: Payment) -> PaymentAcceptedResponse:
        return cls(
            payment_id=payment.id,
            status=payment.status,
            created_at=payment.created_at,
        )


class PaymentResponse(BaseModel):
    payment_id: UUID
    amount: Decimal
    currency: Currency
    description: str
    metadata: Metadata
    status: PaymentStatus
    webhook_url: HttpUrl
    created_at: datetime
    processed_at: datetime | None

    @classmethod
    def from_payment(cls, payment: Payment) -> PaymentResponse:
        return cls(
            payment_id=payment.id,
            amount=payment.amount,
            currency=payment.currency,
            description=payment.description,
            metadata=payment.metadata,
            status=payment.status,
            webhook_url=HttpUrl(payment.webhook_url),
            created_at=payment.created_at,
            processed_at=payment.processed_at,
        )
