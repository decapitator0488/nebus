from __future__ import annotations

from datetime import UTC, datetime, timedelta, timezone
from types import SimpleNamespace
from uuid import UUID

import pytest
from common_model.events import PaymentCreatedEvent
from common_model.proto.payments.v1 import payments_pb2
from common_model.proto.payments.v1.mapping import (
    payment_created_event_from_proto,
    payment_created_event_to_proto,
)
from common_tools.rabbit import (
    PROTOBUF_CONTENT_TYPE,
    MessageDecodeError,
    ProtobufCodec,
)
from pydantic import ValidationError

EVENT_ID = UUID("11111111-1111-1111-1111-111111111111")
PAYMENT_ID = UUID("22222222-2222-2222-2222-222222222222")
OCCURRED_AT = datetime(2026, 12, 21, 10, 20, 30, 123456, tzinfo=UTC)


def _event() -> PaymentCreatedEvent:
    return PaymentCreatedEvent(
        event_id=EVENT_ID,
        payment_id=PAYMENT_ID,
        occurred_at=OCCURRED_AT,
    )


def _codec() -> ProtobufCodec:
    return ProtobufCodec(
        payments_pb2.PaymentCreatedEvent,
        to_proto=payment_created_event_to_proto,
        from_proto=payment_created_event_from_proto,
    )


def _message(body: object, content_type: object) -> SimpleNamespace:
    return SimpleNamespace(body=body, content_type=content_type)


def test_mapping_round_trip() -> None:
    event = _event()

    proto = payment_created_event_to_proto(event)

    assert isinstance(proto, payments_pb2.PaymentCreatedEvent)
    assert proto.event_id == str(EVENT_ID)
    assert proto.payment_id == str(PAYMENT_ID)
    assert proto.occurred_at.ToDatetime(tzinfo=UTC) == OCCURRED_AT
    assert payment_created_event_from_proto(proto) == event


def test_mapping_converts_non_utc_timezone_to_utc() -> None:
    event = PaymentCreatedEvent(
        event_id=EVENT_ID,
        payment_id=PAYMENT_ID,
        occurred_at=OCCURRED_AT.astimezone(timezone(timedelta(hours=3))),
    )

    proto = payment_created_event_to_proto(event)

    assert proto.occurred_at.ToDatetime(tzinfo=UTC) == OCCURRED_AT


def test_codec_round_trip_returns_pydantic_model() -> None:
    codec = _codec()
    event = _event()

    body, content_type = asyncio_run(codec.encode(event))
    decoded = asyncio_run(codec.decode(_message(body, content_type)))

    assert content_type == PROTOBUF_CONTENT_TYPE
    assert isinstance(body, bytes)
    assert isinstance(decoded, PaymentCreatedEvent)
    assert decoded == event


def test_codec_bytes_passthrough_on_encode() -> None:
    codec = _codec()

    assert asyncio_run(codec.encode(b"\x08\x01raw")) == (b"\x08\x01raw", None)


def test_codec_rejects_non_model_payload_on_encode() -> None:
    codec = _codec()

    with pytest.raises(TypeError):
        asyncio_run(codec.encode({"event_id": str(EVENT_ID)}))


@pytest.mark.parametrize(
    "content_type",
    [None, "application/json", "text/plain", "application/x-protobuf; charset=utf-8"],
)
def test_codec_rejects_wrong_content_type(content_type: str | None) -> None:
    codec = _codec()

    with pytest.raises(MessageDecodeError, match="content-type"):
        asyncio_run(codec.decode(_message(b"{}", content_type)))


@pytest.mark.parametrize("body", [b"\xff\xff\xff", b"not-a-protobuf", b"\x0a\xff"])
def test_codec_rejects_malformed_bytes(body: bytes) -> None:
    codec = _codec()

    with pytest.raises(MessageDecodeError, match="Malformed protobuf"):
        asyncio_run(codec.decode(_message(body, PROTOBUF_CONTENT_TYPE)))


def test_codec_rejects_non_bytes_body() -> None:
    codec = _codec()

    with pytest.raises(MessageDecodeError):
        asyncio_run(codec.decode(_message('{"event_id": "x"}', PROTOBUF_CONTENT_TYPE)))


def test_codec_propagates_pydantic_validation_for_wire_valid_defaults() -> None:
    codec = _codec()

    with pytest.raises(ValidationError):
        asyncio_run(codec.decode(_message(b"", PROTOBUF_CONTENT_TYPE)))


def asyncio_run(coro: object) -> object:
    import asyncio

    return asyncio.run(coro)  # type: ignore[arg-type]
