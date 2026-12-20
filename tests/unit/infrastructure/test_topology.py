from __future__ import annotations

from datetime import timedelta

import pytest
from common_tools.rabbit import QueueRoute, RabbitTopology, RetryPolicy, TopologyError
from faststream.rabbit.schemas.constants import ExchangeType
from payments.infrastructure.messaging.topology import (
    PAYMENTS_EXCHANGE,
    PAYMENTS_NEW_ROUTE,
    PAYMENTS_NEW_ROUTING_KEY,
    PAYMENTS_TOPOLOGY,
)


def test_exponential_retry_policy_builds_delays() -> None:
    policy = RetryPolicy.exponential(max_attempts=3, base_delay_seconds=1.0, factor=2.0)

    assert policy.max_attempts == 3
    assert policy.max_retries == 2
    assert policy.delays == (timedelta(seconds=1), timedelta(seconds=2))


def test_single_attempt_policy_has_no_delays() -> None:
    policy = RetryPolicy.exponential(max_attempts=1)

    assert policy.max_retries == 0
    assert policy.delays == ()


@pytest.mark.parametrize(
    ("max_attempts", "delays"),
    [
        (0, ()),
        (3, (timedelta(seconds=1),)),
        (2, (timedelta(seconds=1), timedelta(seconds=2))),
        (2, (timedelta(seconds=0),)),
    ],
)
def test_retry_policy_validation(
    max_attempts: int, delays: tuple[timedelta, ...]
) -> None:
    with pytest.raises(ValueError):
        RetryPolicy(max_attempts=max_attempts, delays=delays)


def test_exponential_policy_validation() -> None:
    with pytest.raises(ValueError):
        RetryPolicy.exponential(max_attempts=3, base_delay_seconds=0)
    with pytest.raises(ValueError):
        RetryPolicy.exponential(max_attempts=3, factor=0.5)


def test_queue_route_derived_names() -> None:
    route = QueueRoute(
        name="payments.new",
        exchange="payments",
        retry=RetryPolicy.exponential(max_attempts=3),
    )

    assert route.effective_routing_key == "payments.new"
    assert route.dlx_exchange_name == "payments.dlx"
    assert route.dlq_queue_name == "payments.new.dlq"
    assert route.dlq_routing_key == "payments.new.dlq"
    assert route.retry_exchange_name == "payments.retry"
    assert route.retry_queue_name(1) == "payments.new.retry.1"
    assert route.retry_queue_name(2) == "payments.new.retry.2"

    with pytest.raises(TopologyError):
        route.retry_queue_name(3)


def test_route_validation() -> None:
    with pytest.raises(ValueError):
        QueueRoute(name="", exchange="payments")
    with pytest.raises(ValueError):
        QueueRoute(
            name="payments.new",
            exchange="payments",
            retry=RetryPolicy.exponential(),
            dlq=False,
        )
    with pytest.raises(TopologyError):
        QueueRoute(name="payments.new", exchange="payments").retry_queue_name(1)


def test_payments_topology_matches_contract() -> None:
    assert PAYMENTS_NEW_ROUTE == "payments.new"
    assert PAYMENTS_EXCHANGE == "payments"
    assert PAYMENTS_NEW_ROUTING_KEY == "payments.new"

    for exchange_name in ("payments", "payments.dlx", "payments.retry"):
        exchange = PAYMENTS_TOPOLOGY.find_exchange(exchange_name)
        assert exchange is not None
        assert exchange.name == exchange_name
        assert exchange.type is ExchangeType.DIRECT
        assert exchange.durable is True

    main_queue = PAYMENTS_TOPOLOGY.main_queue("payments.new")
    assert main_queue.durable is True
    assert main_queue.routing_key == "payments.new"
    assert main_queue.arguments is not None
    assert main_queue.arguments["x-dead-letter-exchange"] == "payments.dlx"
    assert main_queue.arguments["x-dead-letter-routing-key"] == "payments.new.dlq"

    dlq = PAYMENTS_TOPOLOGY.dlq_queue("payments.new")
    assert dlq.name == "payments.new.dlq"
    assert dlq.durable is True
    assert dlq.routing_key == "payments.new.dlq"

    retry_1 = PAYMENTS_TOPOLOGY.retry_queue("payments.new", 1)
    retry_2 = PAYMENTS_TOPOLOGY.retry_queue("payments.new", 2)
    assert retry_1.name == "payments.new.retry.1"
    assert retry_2.name == "payments.new.retry.2"
    assert retry_1.durable is True
    assert retry_2.durable is True
    assert retry_1.routing_key == "payments.new.retry.1"
    assert retry_2.routing_key == "payments.new.retry.2"
    assert retry_1.arguments is not None
    assert retry_2.arguments is not None
    assert retry_1.arguments["x-message-ttl"] == 1000
    assert retry_2.arguments["x-message-ttl"] == 2000
    for queue in (retry_1, retry_2):
        assert queue.arguments is not None
        assert queue.arguments["x-dead-letter-exchange"] == "payments"
        assert queue.arguments["x-dead-letter-routing-key"] == "payments.new"


def test_topology_resolves_route_for_delivery() -> None:
    route = PAYMENTS_TOPOLOGY.find_route_for_delivery("payments", "payments.new")
    assert route is not None
    assert route.name == "payments.new"
    assert PAYMENTS_TOPOLOGY.find_route_for_delivery("other", "payments.new") is None
    assert PAYMENTS_TOPOLOGY.find_route_for_delivery("", "payments.new") == route


def test_topology_rejects_duplicates_and_unknown_routes() -> None:
    route = QueueRoute(name="orders.new", exchange="orders")
    with pytest.raises(TopologyError):
        RabbitTopology(routes=(route, route))
    with pytest.raises(TopologyError):
        RabbitTopology(
            routes=(
                route,
                QueueRoute(
                    name="orders.other", exchange="orders", routing_key="orders.new"
                ),
            )
        )
    with pytest.raises(TopologyError):
        RabbitTopology(routes=())
    with pytest.raises(TopologyError):
        RabbitTopology(routes=(route,)).get_route("missing")
