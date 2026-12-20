from __future__ import annotations

import asyncio
import logging
import signal

from common_model.events import PaymentCreatedEvent
from common_tools.db import Database
from common_tools.logging import setup_logging
from common_tools.rabbit import RabbitMQClient, get_retry_count
from faststream.rabbit import RabbitMessage
from payments.application.use_cases.process_payment import ProcessPaymentUseCase
from payments.infrastructure.gateway.emulated import EmulatedPaymentGateway
from payments.infrastructure.messaging.publisher import PAYMENT_CREATED_CODEC
from payments.infrastructure.messaging.topology import (
    PAYMENTS_NEW_ROUTE,
    PAYMENTS_TOPOLOGY,
)
from payments.infrastructure.persistence.uow import make_uow_factory
from payments.infrastructure.webhook.httpx_notifier import HttpxWebhookNotifier

from services.consumer.config import ConsumerSettings
from services.consumer.handler import PaymentEventHandler

logger = logging.getLogger("services.consumer")


async def run_consumer(settings: ConsumerSettings, stop: asyncio.Event) -> None:
    database = Database(settings.database)
    notifier = HttpxWebhookNotifier(settings.webhook_timeout_seconds)
    gateway = EmulatedPaymentGateway(
        min_delay_seconds=settings.gateway_min_delay_seconds,
        max_delay_seconds=settings.gateway_max_delay_seconds,
        success_rate=settings.gateway_success_rate,
    )
    process_payment = ProcessPaymentUseCase(
        make_uow_factory(database.session_factory),
        gateway,
        notifier,
    )
    handler = PaymentEventHandler(process_payment)
    client = RabbitMQClient(
        settings.rabbitmq,
        PAYMENTS_TOPOLOGY,
        app_id=settings.app_name,
        codec=PAYMENT_CREATED_CODEC,
    )

    @client.subscriber(PAYMENTS_NEW_ROUTE)
    async def handle_payment(event: PaymentCreatedEvent, msg: RabbitMessage) -> None:
        await handler.handle(event, attempt=get_retry_count(msg.headers) + 1)

    try:
        await database.ping()
        await client.start()
        logger.info(
            "consumer started",
            extra={
                "route": PAYMENTS_NEW_ROUTE,
                "success_rate": settings.gateway_success_rate,
                "gateway_delay_seconds": [
                    settings.gateway_min_delay_seconds,
                    settings.gateway_max_delay_seconds,
                ],
            },
        )
        await stop.wait()
    finally:
        await client.stop()
        await notifier.aclose()
        await database.dispose()
        logger.info("consumer stopped")


async def main() -> None:
    settings = ConsumerSettings()
    setup_logging(settings.log_level, service_name=settings.app_name)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    await run_consumer(settings, stop)


if __name__ == "__main__":
    asyncio.run(main())
