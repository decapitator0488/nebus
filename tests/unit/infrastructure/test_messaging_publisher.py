from __future__ import annotations

from datetime import UTC, datetime
from typing import Any
from uuid import UUID

import pytest
from common_model.events import PaymentCreatedEvent
from common_tools.config import RabbitMQSettings
from common_tools.rabbit import RabbitMQClient, TopologyError
from payments.infrastructure.messaging.publisher import (
    PAYMENT_CREATED_CODEC,
    RabbitEventPublisher,
)
from payments.infrastructure.messaging.topology import (
    PAYMENTS_NEW_ROUTE,
    PAYMENTS_TOPOLOGY,
)

EVENT_ID = UUID("11111111-1111-1111-1111-111111111111")
PAYMENT_ID = UUID("22222222-2222-2222-2222-222222222222")
EVENT = PaymentCreatedEvent(
    event_id=EVENT_ID,
    payment_id=PAYMENT_ID,
    occurred_at=datetime(2026, 1, 1, tzinfo=UTC),
)


class FakeClient:
    def __init__(self, topology: Any) -> None:
        self.topology = topology
        self.calls: list[dict[str, Any]] = []

    async def publish(
        self,
        route_name: str,
        payload: Any,
        **kwargs: Any,
    ) -> None:
        self.calls.append({"route_name": route_name, "payload": payload, **kwargs})


async def test_publisher_sends_pydantic_event_through_codec_client() -> None:
    client = FakeClient(PAYMENTS_TOPOLOGY)
    publisher = RabbitEventPublisher(client)  # type: ignore[arg-type]

    await publisher.publish(EVENT)

    assert client.calls == [
        {
            "route_name": PAYMENTS_NEW_ROUTE,
            "payload": EVENT,
            "message_id": str(EVENT_ID),
            "message_type": "payment.created",
        }
    ]


async def test_publisher_accepts_explicit_message_id() -> None:
    client = FakeClient(PAYMENTS_TOPOLOGY)
    publisher = RabbitEventPublisher(client)  # type: ignore[arg-type]

    await publisher.publish(EVENT, message_id="custom-id")

    assert client.calls[0]["message_id"] == "custom-id"


def test_publisher_rejects_unknown_route() -> None:
    client = FakeClient(PAYMENTS_TOPOLOGY)
    with pytest.raises(TopologyError):
        RabbitEventPublisher(client, route_name="payments.unknown")  # type: ignore[arg-type]


def test_rabbitmq_client_passes_codec_to_faststream_broker() -> None:
    settings = RabbitMQSettings()
    client = RabbitMQClient(
        settings,
        PAYMENTS_TOPOLOGY,
        app_id="test-consumer",
        codec=PAYMENT_CREATED_CODEC,
    )
    assert client.codec is PAYMENT_CREATED_CODEC
    assert client.broker.config.broker_codec is PAYMENT_CREATED_CODEC

    json_client = RabbitMQClient(settings, PAYMENTS_TOPOLOGY, app_id="test-json")
    assert json_client.codec is None
    assert json_client.broker.config.broker_codec is None
