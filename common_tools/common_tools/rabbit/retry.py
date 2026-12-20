from __future__ import annotations

import json
import logging
from collections.abc import Awaitable, Callable, Mapping
from typing import Any, Protocol

from faststream import BaseMiddleware, StreamMessage
from faststream.exceptions import AckMessage, NackMessage, RejectMessage
from pydantic import ValidationError

from common_tools.rabbit.codec import MessageDecodeError
from common_tools.rabbit.topology import RabbitTopology

logger = logging.getLogger(__name__)

RETRY_COUNT_HEADER = "x-retry-count"
LAST_ERROR_HEADER = "x-last-error"
_MAX_ERROR_HEADER_LENGTH = 512
_INTERNAL_HEADER_PREFIXES = (
    "x-death",
    "x-first-death-",
    "x-last-death-",
)


class RawPublisher(Protocol):
    """Publishes a raw message body to an exchange with publisher confirms."""

    async def __call__(
        self,
        *,
        exchange: str,
        routing_key: str,
        body: bytes,
        headers: Mapping[str, Any] | None = None,
        message_id: str | None = None,
        correlation_id: str | None = None,
        content_type: str = "application/json",
    ) -> None: ...


class RetryMiddleware(BaseMiddleware):
    """Schedules retries through RabbitMQ TTL queues.

    When a handler raises, the original message is republished to the route's
    retry queue for the next attempt (``<queue>.retry.<n>``) with the original
    wire bytes and content-type. The queue TTL dead-letters the message back
    to the main queue after the configured delay. Once attempts are exhausted
    the original message is rejected without requeue and goes to the DLQ
    through the queue's DLX. Poison messages (``MessageDecodeError`` and
    Pydantic ``ValidationError``) are rejected immediately without retries.
    """

    def __init__(
        self,
        msg: Any,
        /,
        *,
        context: Any,
        topology: RabbitTopology,
        publish_raw: RawPublisher,
    ) -> None:
        super().__init__(msg, context=context)
        self._topology = topology
        self._publish_raw = publish_raw

    async def consume_scope(
        self,
        call_next: Callable[[StreamMessage[Any]], Awaitable[Any]],
        msg: StreamMessage[Any],
    ) -> Any:
        try:
            return await call_next(msg)
        except (RejectMessage, AckMessage, NackMessage):
            raise
        except (ValidationError, MessageDecodeError) as exc:
            logger.error(
                "message is not decodable or failed validation; rejecting to DLQ",
                extra={
                    "message_id": msg.message_id,
                    "error": f"{type(exc).__name__}: {exc}"[:_MAX_ERROR_HEADER_LENGTH],
                },
            )
            raise RejectMessage() from exc
        except Exception as exc:
            await self._handle_failure(msg, exc)
            # The retry was scheduled and confirmed: ack the original message.
            return None

    async def _handle_failure(self, msg: StreamMessage[Any], exc: Exception) -> None:
        raw_message = msg.raw_message
        exchange = getattr(raw_message, "exchange", "") or ""
        routing_key = getattr(raw_message, "routing_key", "") or ""
        route = self._topology.find_route_for_delivery(exchange, routing_key)
        log_context = {
            "message_id": msg.message_id,
            "exchange": exchange,
            "routing_key": routing_key,
            "route": route.name if route is not None else None,
        }

        if route is None or route.retry is None:
            logger.exception(
                "consumer error without retry policy; rejecting message",
                exc_info=exc,
                extra=log_context,
            )
            raise exc

        error_summary = f"{type(exc).__name__}: {exc}"
        retry_count = get_retry_count(msg.headers)
        if retry_count >= route.retry.max_retries:
            logger.error(
                "message rejected after %d attempt(s); sending to DLQ",
                route.retry.max_attempts,
                exc_info=exc,
                extra={
                    **log_context,
                    "attempts": route.retry.max_attempts,
                    "error": error_summary,
                },
            )
            raise RejectMessage() from exc

        attempt = retry_count + 1
        delay = route.retry.delays[retry_count]
        retry_exchange = route.retry_exchange_name
        retry_queue = route.retry_queue_name(attempt)
        try:
            await self._publish_raw(
                exchange=retry_exchange,
                routing_key=retry_queue,
                body=_raw_body(msg),
                headers=_build_retry_headers(msg.headers, attempt, exc),
                message_id=msg.message_id,
                correlation_id=msg.correlation_id,
                content_type=msg.content_type or "application/json",
            )
        except Exception:
            logger.critical(
                "failed to schedule retry; rejecting message",
                exc_info=True,
                extra={**log_context, "attempt": attempt},
            )
            raise exc from None

        logger.warning(
            "handler failed; retry %d/%d scheduled in %.2fs",
            attempt,
            route.retry.max_retries,
            delay.total_seconds(),
            extra={
                **log_context,
                "attempt": attempt,
                "max_retries": route.retry.max_retries,
                "delay_seconds": delay.total_seconds(),
                "retry_queue": retry_queue,
                "error": error_summary,
            },
        )


def get_retry_count(headers: Mapping[str, Any]) -> int:
    """Returns the number of retries already scheduled for a message."""

    value = headers.get(RETRY_COUNT_HEADER, 0)
    try:
        return max(0, int(value))
    except (TypeError, ValueError):
        return 0


def strip_dead_letter_headers(
    headers: Mapping[str, Any],
) -> dict[str, Any]:
    """Removes RabbitMQ dead-lettering headers (``x-death`` and friends)."""

    return {
        key: value
        for key, value in headers.items()
        if not key.startswith(_INTERNAL_HEADER_PREFIXES)
    }


def _build_retry_headers(
    headers: Mapping[str, Any], attempt: int, exc: Exception
) -> dict[str, Any]:
    result = strip_dead_letter_headers(headers)
    result[RETRY_COUNT_HEADER] = attempt
    result[LAST_ERROR_HEADER] = f"{type(exc).__name__}: {exc}"[
        :_MAX_ERROR_HEADER_LENGTH
    ]
    return result


def _raw_body(msg: StreamMessage[Any]) -> bytes:
    body = msg.body
    if isinstance(body, bytes):
        return body
    if isinstance(body, (bytearray, memoryview)):
        return bytes(body)
    if isinstance(body, str):
        return body.encode("utf-8")
    return json.dumps(body, ensure_ascii=False, default=str).encode("utf-8")
