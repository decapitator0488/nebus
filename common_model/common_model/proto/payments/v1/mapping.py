"""Conversion between the Pydantic event contract and its protobuf wire form."""

from __future__ import annotations

from datetime import UTC, datetime

from common_model.events import PaymentCreatedEvent
from common_model.proto.payments.v1 import payments_pb2


def _as_utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def payment_created_event_to_proto(
    event: PaymentCreatedEvent,
) -> payments_pb2.PaymentCreatedEvent:
    """Converts a Pydantic event into its protobuf representation."""

    message = payments_pb2.PaymentCreatedEvent(
        event_id=str(event.event_id),
        payment_id=str(event.payment_id),
    )
    message.occurred_at.FromDatetime(_as_utc(event.occurred_at))
    return message


def payment_created_event_from_proto(
    proto: payments_pb2.PaymentCreatedEvent,
) -> PaymentCreatedEvent:
    """Converts a protobuf message back into the Pydantic event contract."""

    return PaymentCreatedEvent.model_validate(
        {
            "event_id": proto.event_id,
            "payment_id": proto.payment_id,
            "occurred_at": proto.occurred_at.ToDatetime(tzinfo=UTC),
        }
    )


__all__ = [
    "payment_created_event_from_proto",
    "payment_created_event_to_proto",
]
