from __future__ import annotations

from common_model.events import PaymentCreatedEvent
from common_model.proto.payments.v1 import payments_pb2
from common_model.proto.payments.v1.mapping import (
    payment_created_event_from_proto,
    payment_created_event_to_proto,
)
from common_tools.rabbit import ProtobufCodec, RabbitMQClient

from payments.infrastructure.messaging.topology import PAYMENTS_NEW_ROUTE

PAYMENT_CREATED_CODEC = ProtobufCodec(
    payments_pb2.PaymentCreatedEvent,
    to_proto=payment_created_event_to_proto,
    from_proto=payment_created_event_from_proto,
)


class RabbitEventPublisher:
    """EventPublisher port backed by ``RabbitMQClient`` and protobuf codec."""

    def __init__(
        self,
        client: RabbitMQClient,
        *,
        route_name: str = PAYMENTS_NEW_ROUTE,
    ) -> None:
        # Fail fast on a misconfigured route instead of at first publish.
        client.topology.get_route(route_name)
        self._client = client
        self._route_name = route_name

    async def publish(
        self,
        event: PaymentCreatedEvent,
        *,
        message_id: str | None = None,
    ) -> None:
        await self._client.publish(
            self._route_name,
            event,
            message_id=message_id or str(event.event_id),
            message_type=event.event_type,
        )


__all__ = [
    "PAYMENT_CREATED_CODEC",
    "RabbitEventPublisher",
]
