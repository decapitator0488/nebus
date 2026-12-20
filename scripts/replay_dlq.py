"""Moves messages from ``payments.new.dlq`` back to ``payments.new``.

Replayed messages keep their original raw body and content-type (including
protobuf) and get a fresh retry budget: broker dead-letter headers and
``x-retry-count`` / ``x-last-error`` are removed. Payments whose status is
already terminal are not processed again by the consumer; only an undelivered
webhook is retried.

Usage:
    python -m scripts.replay_dlq [--limit N]
"""

from __future__ import annotations

import argparse
import asyncio
import logging

import aio_pika
from aio_pika import DeliveryMode, Message
from common_tools.config import RabbitMQSettings
from common_tools.logging import setup_logging
from common_tools.rabbit import (
    LAST_ERROR_HEADER,
    RETRY_COUNT_HEADER,
    strip_dead_letter_headers,
)
from payments.infrastructure.messaging.topology import (
    PAYMENTS_EXCHANGE,
    PAYMENTS_NEW_ROUTE,
    PAYMENTS_NEW_ROUTING_KEY,
    PAYMENTS_TOPOLOGY,
)

logger = logging.getLogger("scripts.replay_dlq")


async def replay_dlq(limit: int | None = None) -> int:
    settings = RabbitMQSettings()
    route = PAYMENTS_TOPOLOGY.get_route(PAYMENTS_NEW_ROUTE)
    connection = await aio_pika.connect_robust(settings.url)
    moved = 0
    try:
        channel = await connection.channel(publisher_confirms=True)
        dlq = await channel.get_queue(route.dlq_queue_name, ensure=False)
        exchange = await channel.get_exchange(PAYMENTS_EXCHANGE, ensure=False)

        while limit is None or moved < limit:
            message = await dlq.get(fail=False)
            if message is None:
                break

            headers = strip_dead_letter_headers(message.headers or {})
            headers.pop(RETRY_COUNT_HEADER, None)
            headers.pop(LAST_ERROR_HEADER, None)

            await exchange.publish(
                Message(
                    body=message.body,
                    headers=headers,
                    content_type=message.content_type,
                    content_encoding=message.content_encoding,
                    message_id=message.message_id,
                    correlation_id=message.correlation_id,
                    type=message.type,
                    app_id=message.app_id,
                    delivery_mode=DeliveryMode.PERSISTENT,
                ),
                routing_key=PAYMENTS_NEW_ROUTING_KEY,
                mandatory=True,
            )
            await message.ack()
            moved += 1
            logger.info(
                "message replayed from DLQ",
                extra={
                    "message_id": message.message_id,
                    "content_type": message.content_type,
                },
            )
    finally:
        await connection.close()
    return moved


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="maximum number of messages to replay (default: all)",
    )
    args = parser.parse_args()
    setup_logging(service_name="replay-dlq")
    if args.limit is not None and args.limit < 1:
        parser.error("--limit must be a positive integer")
    moved = asyncio.run(replay_dlq(args.limit))
    logger.info("replay finished", extra={"moved": moved})


if __name__ == "__main__":
    main()
