from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import pytest
from common_tools.rabbit import (
    LAST_ERROR_HEADER,
    PROTOBUF_CONTENT_TYPE,
    RETRY_COUNT_HEADER,
    MessageDecodeError,
    QueueRoute,
    RabbitTopology,
    RetryMiddleware,
)
from faststream import ContextRepo
from faststream.exceptions import RejectMessage
from payments.infrastructure.messaging.topology import PAYMENTS_TOPOLOGY
from pydantic import BaseModel, ValidationError

TOPOLOGY = PAYMENTS_TOPOLOGY


@dataclass
class FakeRawMessage:
    exchange: str
    routing_key: str


class FakeMessage:
    def __init__(
        self,
        *,
        body: bytes = b"\x0a\x03abc",
        headers: dict[str, Any] | None = None,
        exchange: str = "payments",
        routing_key: str = "payments.new",
        message_id: str = "message-1",
        correlation_id: str = "correlation-1",
        content_type: str | None = PROTOBUF_CONTENT_TYPE,
    ) -> None:
        self.body = body
        self.headers = headers or {}
        self.raw_message = FakeRawMessage(exchange=exchange, routing_key=routing_key)
        self.message_id = message_id
        self.correlation_id = correlation_id
        self.content_type = content_type


class FakePublisher:
    def __init__(self, *, error: Exception | None = None) -> None:
        self.calls: list[dict[str, Any]] = []
        self._error = error

    async def __call__(self, **kwargs: Any) -> None:
        self.calls.append(kwargs)
        if self._error is not None:
            raise self._error


class HandlerError(RuntimeError):
    pass


def _middleware(message: FakeMessage, publisher: FakePublisher) -> RetryMiddleware:
    return RetryMiddleware(
        message,
        context=ContextRepo(),
        topology=TOPOLOGY,
        publish_raw=publisher,
    )


async def _failing(_: Any) -> Any:
    raise HandlerError("webhook is down")


async def test_successful_handler_is_returned_untouched() -> None:
    publisher = FakePublisher()
    middleware = _middleware(FakeMessage(), publisher)

    async def call_next(_: Any) -> str:
        return "ok"

    assert await middleware.consume_scope(call_next, FakeMessage()) == "ok"
    assert publisher.calls == []


async def test_first_failure_schedules_retry_with_original_protobuf_bytes() -> None:
    publisher = FakePublisher()
    body = b"\x0a\x24event-id-protobuf-wire-bytes"
    message = FakeMessage(
        body=body,
        headers={
            "x-custom": "keep-me",
            "x-death": [{"queue": "old"}],
            "x-first-death-queue": "old",
        },
    )
    middleware = _middleware(message, publisher)

    assert await middleware.consume_scope(_failing, message) is None

    assert len(publisher.calls) == 1
    call = publisher.calls[0]
    assert call["exchange"] == "payments.retry"
    assert call["routing_key"] == "payments.new.retry.1"
    assert call["body"] == body
    assert call["message_id"] == "message-1"
    assert call["correlation_id"] == "correlation-1"
    assert call["content_type"] == PROTOBUF_CONTENT_TYPE
    headers = call["headers"]
    assert headers[RETRY_COUNT_HEADER] == 1
    assert headers["x-custom"] == "keep-me"
    assert HandlerError.__name__ in headers[LAST_ERROR_HEADER]
    assert "webhook is down" in headers[LAST_ERROR_HEADER]
    assert "x-death" not in headers
    assert "x-first-death-queue" not in headers


async def test_second_failure_goes_to_retry_queue_2() -> None:
    publisher = FakePublisher()
    message = FakeMessage(headers={RETRY_COUNT_HEADER: 1})
    middleware = _middleware(message, publisher)

    await middleware.consume_scope(_failing, message)

    assert len(publisher.calls) == 1
    assert publisher.calls[0]["routing_key"] == "payments.new.retry.2"
    assert publisher.calls[0]["headers"][RETRY_COUNT_HEADER] == 2


async def test_last_failure_is_rejected_to_dlq() -> None:
    publisher = FakePublisher()
    message = FakeMessage(headers={RETRY_COUNT_HEADER: 2})
    middleware = _middleware(message, publisher)

    with pytest.raises(RejectMessage):
        await middleware.consume_scope(_failing, message)

    assert publisher.calls == []


async def test_retry_count_header_accepts_string_value() -> None:
    publisher = FakePublisher()
    message = FakeMessage(headers={RETRY_COUNT_HEADER: "1"})
    middleware = _middleware(message, publisher)

    await middleware.consume_scope(_failing, message)

    assert publisher.calls[0]["routing_key"] == "payments.new.retry.2"


async def test_handler_reject_message_is_not_retried() -> None:
    publisher = FakePublisher()
    message = FakeMessage()
    middleware = _middleware(message, publisher)

    async def call_next(_: Any) -> Any:
        raise RejectMessage()

    with pytest.raises(RejectMessage):
        await middleware.consume_scope(call_next, message)
    assert publisher.calls == []


async def test_validation_error_is_rejected_without_retry() -> None:
    publisher = FakePublisher()
    message = FakeMessage()
    middleware = _middleware(message, publisher)

    class Payload(BaseModel):
        amount: int

    try:
        Payload(amount="not-a-number")  # type: ignore[arg-type]
    except ValidationError as exc:
        validation_error = exc

    async def call_next(_: Any) -> Any:
        raise validation_error

    with pytest.raises(RejectMessage):
        await middleware.consume_scope(call_next, message)
    assert publisher.calls == []


async def test_decode_error_is_rejected_without_retry() -> None:
    publisher = FakePublisher()
    message = FakeMessage()
    middleware = _middleware(message, publisher)

    async def call_next(_: Any) -> Any:
        raise MessageDecodeError("bad content-type")

    with pytest.raises(RejectMessage):
        await middleware.consume_scope(call_next, message)
    assert publisher.calls == []


async def test_unknown_route_error_is_propagated() -> None:
    publisher = FakePublisher()
    message = FakeMessage(exchange="other", routing_key="other.queue")
    middleware = _middleware(message, publisher)

    with pytest.raises(HandlerError):
        await middleware.consume_scope(_failing, message)
    assert publisher.calls == []


async def test_route_without_retry_policy_propagates_error() -> None:
    topology = RabbitTopology(
        routes=(QueueRoute(name="orders.plain", exchange="orders"),)
    )
    publisher = FakePublisher()
    message = FakeMessage(exchange="orders", routing_key="orders.plain")
    middleware = RetryMiddleware(
        message, context=ContextRepo(), topology=topology, publish_raw=publisher
    )

    with pytest.raises(HandlerError):
        await middleware.consume_scope(_failing, message)
    assert publisher.calls == []


async def test_failed_retry_publish_propagates_original_error() -> None:
    publisher = FakePublisher(error=RuntimeError("broker unavailable"))
    message = FakeMessage()
    middleware = _middleware(message, publisher)

    with pytest.raises(HandlerError):
        await middleware.consume_scope(_failing, message)
    assert len(publisher.calls) == 1
