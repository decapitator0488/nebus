from collections.abc import Mapping
from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, ValidationError

PAYMENT_CREATED_EVENT: Literal["payment.created"] = "payment.created"


class InvalidEventPayloadError(ValueError):
    """A persisted or received payload does not match the event contract."""


class PaymentCreatedEvent(BaseModel):
    """Event stored in the outbox and published to ``payments.new``."""

    model_config = ConfigDict(extra="ignore")

    event_id: UUID
    event_type: Literal["payment.created"] = PAYMENT_CREATED_EVENT
    payment_id: UUID
    occurred_at: datetime


def parse_payment_created_event(payload: Mapping[str, Any]) -> PaymentCreatedEvent:
    """Validates an untrusted mapping against ``PaymentCreatedEvent``.

    Keeps Pydantic specifics inside the contract package so application code
    only depends on the event contract and a contract-level error.
    """

    try:
        return PaymentCreatedEvent.model_validate(dict(payload))
    except ValidationError as exc:
        raise InvalidEventPayloadError(str(exc)) from exc
