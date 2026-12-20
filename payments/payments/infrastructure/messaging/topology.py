"""Payments messaging topology.

Declarative description of the RabbitMQ route used by the payments context:

* exchange ``payments`` (direct, durable) -> queue ``payments.new``
  (durable, DLX ``payments.dlx`` / routing key ``payments.new.dlq``);
* DLX ``payments.dlx`` (direct, durable) -> queue ``payments.new.dlq``;
* retry exchange ``payments.retry`` (direct, durable) with queues
  ``payments.new.retry.1`` (TTL 1000 ms) and ``payments.new.retry.2``
  (TTL 2000 ms), both dead-lettering back to ``payments`` / ``payments.new``.
"""

from __future__ import annotations

from common_tools.rabbit import QueueRoute, RabbitTopology, RetryPolicy

PAYMENTS_EXCHANGE = "payments"
PAYMENTS_NEW_ROUTE = "payments.new"
PAYMENTS_NEW_ROUTING_KEY = "payments.new"

# 3 attempts total: the initial delivery plus retries after 1s and 2s.
PAYMENTS_RETRY_POLICY = RetryPolicy.exponential(
    max_attempts=3,
    base_delay_seconds=1.0,
    factor=2.0,
)

PAYMENTS_TOPOLOGY = RabbitTopology(
    routes=(
        QueueRoute(
            name=PAYMENTS_NEW_ROUTE,
            exchange=PAYMENTS_EXCHANGE,
            routing_key=PAYMENTS_NEW_ROUTING_KEY,
            retry=PAYMENTS_RETRY_POLICY,
        ),
    )
)

__all__ = [
    "PAYMENTS_EXCHANGE",
    "PAYMENTS_NEW_ROUTE",
    "PAYMENTS_NEW_ROUTING_KEY",
    "PAYMENTS_RETRY_POLICY",
    "PAYMENTS_TOPOLOGY",
]
