from __future__ import annotations

import asyncio
import contextlib
import logging
import signal
from datetime import UTC, datetime, timedelta

from common_tools.db import Database
from common_tools.logging import setup_logging
from common_tools.rabbit import RabbitMQClient
from payments.application.use_cases.relay_outbox import RelayOutboxUseCase
from payments.infrastructure.messaging.publisher import (
    PAYMENT_CREATED_CODEC,
    RabbitEventPublisher,
)
from payments.infrastructure.messaging.topology import (
    PAYMENTS_NEW_ROUTE,
    PAYMENTS_TOPOLOGY,
)
from payments.infrastructure.persistence.uow import make_uow_factory

from services.relay.config import RelaySettings

logger = logging.getLogger("services.relay")


async def _wait(stop: asyncio.Event, delay: float) -> None:
    with contextlib.suppress(TimeoutError):
        await asyncio.wait_for(stop.wait(), timeout=delay)


async def run_relay(settings: RelaySettings, stop: asyncio.Event) -> None:
    database = Database(settings.database)
    client = RabbitMQClient(
        settings.rabbitmq,
        PAYMENTS_TOPOLOGY,
        app_id=settings.app_name,
        codec=PAYMENT_CREATED_CODEC,
    )
    publisher = RabbitEventPublisher(client, route_name=PAYMENTS_NEW_ROUTE)
    relay = RelayOutboxUseCase(
        make_uow_factory(database.session_factory),
        publisher,
        batch_size=settings.outbox_batch_size,
    )
    try:
        await database.ping()
        await client.start()
        logger.info(
            "outbox relay started",
            extra={
                "route": PAYMENTS_NEW_ROUTE,
                "batch_size": settings.outbox_batch_size,
                "poll_interval_seconds": settings.outbox_poll_interval_seconds,
                "retention_hours": settings.outbox_retention_hours,
            },
        )
        last_cleanup: float | None = None
        loop = asyncio.get_running_loop()
        while not stop.is_set():
            if settings.outbox_retention_hours > 0:
                now = loop.time()
                if (
                    last_cleanup is None
                    or now - last_cleanup >= settings.outbox_cleanup_interval_seconds
                ):
                    last_cleanup = now
                    cutoff = datetime.now(UTC) - timedelta(
                        hours=settings.outbox_retention_hours
                    )
                    try:
                        deleted = await relay.delete_published_before(cutoff)
                        if deleted:
                            logger.info(
                                "old published outbox events deleted",
                                extra={
                                    "deleted": deleted,
                                    "cutoff": cutoff.isoformat(),
                                },
                            )
                    except asyncio.CancelledError:
                        raise
                    except Exception:
                        logger.exception("outbox cleanup failed")

            try:
                published = await relay.run_once()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("outbox batch failed; backing off")
                await _wait(stop, settings.outbox_error_backoff_seconds)
                continue

            if published:
                logger.info("outbox batch published", extra={"published": published})
            if published < settings.outbox_batch_size:
                await _wait(stop, settings.outbox_poll_interval_seconds)
    finally:
        await client.stop()
        await database.dispose()
        logger.info("outbox relay stopped")


async def main() -> None:
    settings = RelaySettings()
    setup_logging(settings.log_level, service_name=settings.app_name)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    await run_relay(settings, stop)


if __name__ == "__main__":
    asyncio.run(main())
