from __future__ import annotations

from uuid import UUID


class ApplicationError(Exception):
    """Base class for application errors."""


class IdempotencyConflictError(ApplicationError):
    """The idempotency key was reused with a different request payload."""

    def __init__(self, idempotency_key: str) -> None:
        super().__init__(
            f"Idempotency-Key {idempotency_key!r} was used with another payload"
        )
        self.idempotency_key = idempotency_key


class IdempotencyKeyAlreadyExistsError(ApplicationError):
    """A concurrent request inserted the same idempotency key first."""

    def __init__(self, idempotency_key: str = "") -> None:
        detail = f" {idempotency_key!r}" if idempotency_key else ""
        super().__init__(f"Idempotency-Key{detail} already exists")
        self.idempotency_key = idempotency_key


class PaymentNotFoundError(ApplicationError):
    """The requested payment does not exist."""

    def __init__(self, payment_id: UUID) -> None:
        super().__init__(f"Payment {payment_id} was not found")
        self.payment_id = payment_id


class PaymentStillPendingError(ApplicationError):
    """A concurrent processor updated the payment but it is still pending."""

    def __init__(self, payment_id: UUID) -> None:
        super().__init__(f"Payment {payment_id} is still pending after processing")
        self.payment_id = payment_id


class InvalidOutboxPayloadError(ApplicationError):
    """An outbox row cannot be interpreted as a known integration event."""

    def __init__(self, outbox_id: UUID, reason: str) -> None:
        super().__init__(f"Outbox event {outbox_id} is invalid: {reason}")
        self.outbox_id = outbox_id
