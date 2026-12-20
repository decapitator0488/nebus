from __future__ import annotations

import logging
from collections.abc import Mapping
from functools import partial
from typing import TYPE_CHECKING, Any

from aiormq.abc import DeliveredMessage
from faststream import AckPolicy, FastStream
from faststream.rabbit import Channel, RabbitBroker, RabbitExchange
from faststream.rabbit.subscriber import RabbitSubscriber
from pamqp import commands as pamqp_commands
from pydantic import BaseModel

from common_tools.config import RabbitMQSettings
from common_tools.rabbit.exceptions import PublishError
from common_tools.rabbit.retry import RetryMiddleware
from common_tools.rabbit.topology import RabbitTopology

if TYPE_CHECKING:
    from faststream._internal.parser import CodecProto

logger = logging.getLogger(__name__)


class RabbitMQClient:
    """Reusable RabbitMQ client built on FastStream.

    The client owns the broker configuration, declares the topology before
    consuming starts, publishes messages with publisher confirms and attaches
    :class:`RetryMiddleware` so failed handlers are retried via TTL queues.
    An optional FastStream codec (for example ``ProtobufCodec``) is passed to
    the broker; without it the default JSON serialization is used.
    """

    def __init__(
        self,
        settings: RabbitMQSettings,
        topology: RabbitTopology,
        *,
        app_id: str = "common-tools",
        codec: CodecProto | None = None,
    ) -> None:
        self._settings = settings
        self._topology = topology
        self._codec = codec
        self._started = False
        # A standard stdlib logger lets the host application's logging setup
        # (e.g. JSON formatting) handle all FastStream log records.
        self._logger = logging.getLogger(f"common_tools.rabbit.{app_id}")
        self._broker = RabbitBroker(
            settings.url,
            timeout=settings.connect_timeout_seconds,
            reconnect_interval=settings.reconnect_interval_seconds,
            default_channel=Channel(
                prefetch_count=settings.prefetch_count,
                publisher_confirms=True,
            ),
            ack_policy=AckPolicy.REJECT_ON_ERROR,
            app_id=app_id,
            logger=self._logger,
            codec=codec,
            middlewares=[
                partial(
                    RetryMiddleware,
                    topology=topology,
                    publish_raw=self.publish_raw,
                )
            ],
        )
        self._app = FastStream(self._broker, logger=self._logger)

    @property
    def broker(self) -> RabbitBroker:
        """Underlying FastStream broker (for tests and advanced integrations)."""

        return self._broker

    @property
    def topology(self) -> RabbitTopology:
        return self._topology

    @property
    def codec(self) -> CodecProto | None:
        return self._codec

    def subscriber(self, route_name: str) -> RabbitSubscriber:
        """Returns a FastStream subscriber decorator for a topology route."""

        route = self._topology.get_route(route_name)
        return self._broker.subscriber(
            self._topology.main_queue(route.name),
            self._topology.main_exchange(route.exchange),
            ack_policy=AckPolicy.REJECT_ON_ERROR,
        )

    async def start(self) -> None:
        """Connects to RabbitMQ, declares the topology and starts consuming."""

        if self._started:
            return
        try:
            # Connect and declare the full topology (including DLQ and retry
            # queues) before subscribers start consuming, so no message can
            # arrive before its retry/DLQ queues exist.
            await self._broker.connect()
            await self._topology.declare(self._broker)
            # Mark as started before subscribers begin consuming: a handler
            # may fail immediately and publish to a retry queue.
            self._started = True
            await self._app.start()
        except Exception:
            self._started = False
            try:
                await self._app.stop()
            except Exception:
                logger.exception(
                    "error while stopping RabbitMQ client after failed start"
                )
            raise

    async def stop(self) -> None:
        """Gracefully stops consuming and closes the connection."""

        if not self._started:
            return
        self._started = False
        await self._app.stop()

    async def publish(
        self,
        route_name: str,
        payload: BaseModel | Mapping[str, Any] | bytes,
        *,
        headers: Mapping[str, Any] | None = None,
        message_id: str | None = None,
        correlation_id: str | None = None,
        message_type: str | None = None,
    ) -> None:
        """Publishes a message to a route with persistent delivery and confirm."""

        self._ensure_started()
        route = self._topology.get_route(route_name)
        exchange = self._topology.main_exchange(route.exchange)
        if isinstance(payload, BaseModel) and self._codec is None:
            # Preserve the original JSON behaviour when no custom codec is set.
            body: Any = payload.model_dump(mode="json")
        else:
            body = payload
        await self._publish_confirmed(
            body,
            exchange=exchange,
            exchange_name=route.exchange,
            routing_key=route.effective_routing_key,
            headers=headers,
            message_id=message_id,
            correlation_id=correlation_id,
            content_type=None,
            message_type=message_type,
        )

    async def publish_raw(
        self,
        *,
        exchange: str,
        routing_key: str,
        body: bytes,
        headers: Mapping[str, Any] | None = None,
        message_id: str | None = None,
        correlation_id: str | None = None,
        content_type: str = "application/json",
    ) -> None:
        """Publishes raw bytes to an arbitrary topology exchange."""

        self._ensure_started()
        exchange_object: RabbitExchange | str = (
            self._topology.find_exchange(exchange) or exchange
        )
        await self._publish_confirmed(
            body,
            exchange=exchange_object,
            exchange_name=exchange,
            routing_key=routing_key,
            headers=headers,
            message_id=message_id,
            correlation_id=correlation_id,
            content_type=content_type,
            message_type=None,
        )

    def _ensure_started(self) -> None:
        if not self._started:
            raise PublishError(
                "RabbitMQClient is not started; call start() before publishing"
            )

    async def _publish_confirmed(
        self,
        body: Any,
        *,
        exchange: RabbitExchange | str,
        exchange_name: str,
        routing_key: str,
        headers: Mapping[str, Any] | None,
        message_id: str | None,
        correlation_id: str | None,
        content_type: str | None,
        message_type: str | None,
    ) -> None:
        try:
            result = await self._broker.publish(
                body,
                exchange=exchange,
                routing_key=routing_key,
                mandatory=True,
                persist=True,
                timeout=self._settings.publish_timeout_seconds,
                headers=dict(headers) if headers else None,
                message_id=message_id,
                correlation_id=correlation_id,
                content_type=content_type,
                message_type=message_type,
            )
        except Exception as exc:
            raise PublishError(
                f"Failed to publish to {exchange_name}/{routing_key}: {exc}",
                exchange=exchange_name,
                routing_key=routing_key,
            ) from exc

        if isinstance(result, pamqp_commands.Basic.Ack):
            return
        if isinstance(result, DeliveredMessage):
            raise PublishError(
                "Message is unroutable "
                f"({exchange_name}/{routing_key}): no matching queue",
                exchange=exchange_name,
                routing_key=routing_key,
            )
        raise PublishError(
            f"Publish was not acknowledged: {type(result).__name__} "
            f"({exchange_name}/{routing_key})",
            exchange=exchange_name,
            routing_key=routing_key,
        )
