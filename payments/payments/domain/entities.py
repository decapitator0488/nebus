from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Any
from uuid import UUID

from common_model.enums import Currency, PaymentStatus

from payments.domain.errors import InvalidPaymentError, InvalidStatusTransitionError

_CENT = Decimal("0.01")
_TERMINAL_STATUSES = frozenset({PaymentStatus.SUCCEEDED, PaymentStatus.FAILED})


@dataclass(slots=True)
class Payment:
    """Payment aggregate.

    A payment starts ``pending`` and can transition exactly once to a terminal
    status (``succeeded`` or ``failed``). The webhook notification marker can
    only be set for a terminal payment and only once.
    """

    id: UUID
    idempotency_key: str
    request_hash: str
    amount: Decimal
    currency: Currency
    description: str
    metadata: dict[str, Any]
    status: PaymentStatus
    webhook_url: str
    created_at: datetime
    processed_at: datetime | None = None
    notified_at: datetime | None = None

    @classmethod
    def create(
        cls,
        *,
        id: UUID,
        idempotency_key: str,
        request_hash: str,
        amount: Decimal,
        currency: Currency,
        description: str,
        metadata: dict[str, Any],
        webhook_url: str,
        created_at: datetime,
    ) -> Payment:
        normalized_key = idempotency_key.strip()
        if not 1 <= len(normalized_key) <= 255:
            raise InvalidPaymentError(
                "idempotency key must contain between 1 and 255 characters"
            )
        if amount <= 0:
            raise InvalidPaymentError("payment amount must be positive")
        if len(description) > 1024:
            raise InvalidPaymentError("description must not exceed 1024 characters")
        if not webhook_url:
            raise InvalidPaymentError("webhook_url must not be empty")
        return cls(
            id=id,
            idempotency_key=normalized_key,
            request_hash=request_hash,
            amount=amount.quantize(_CENT),
            currency=currency,
            description=description,
            metadata=dict(metadata),
            status=PaymentStatus.PENDING,
            webhook_url=webhook_url,
            created_at=created_at,
        )

    @property
    def is_terminal(self) -> bool:
        return self.status in _TERMINAL_STATUSES

    def complete(self, outcome: PaymentStatus, processed_at: datetime) -> None:
        """Moves a pending payment to a terminal status."""

        if outcome not in _TERMINAL_STATUSES:
            raise InvalidStatusTransitionError(
                f"outcome must be succeeded or failed, got {outcome!r}"
            )
        if self.status is not PaymentStatus.PENDING:
            raise InvalidStatusTransitionError(
                f"cannot transition payment from {self.status.value} to {outcome.value}"
            )
        self.status = outcome
        self.processed_at = processed_at

    def mark_notified(self, notified_at: datetime) -> None:
        """Records successful webhook delivery for a terminal payment."""

        if not self.is_terminal:
            raise InvalidStatusTransitionError(
                "cannot mark a pending payment as notified"
            )
        if self.notified_at is not None:
            raise InvalidStatusTransitionError("payment is already marked as notified")
        self.notified_at = notified_at
