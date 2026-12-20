from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import timedelta

from faststream.rabbit import RabbitBroker, RabbitExchange, RabbitQueue
from faststream.rabbit.schemas.constants import ExchangeType
from faststream.rabbit.schemas.queue import ClassicQueueArgs

from common_tools.rabbit.exceptions import TopologyError

DLX_EXCHANGE_SUFFIX = "dlx"
RETRY_EXCHANGE_SUFFIX = "retry"
DLQ_QUEUE_SUFFIX = "dlq"
RETRY_QUEUE_INFIX = "retry"


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    """Retry policy for a queue route.

    ``max_attempts`` counts the initial delivery plus all retries. ``delays``
    contains one delay per retry (``len(delays) == max_attempts - 1``).
    """

    max_attempts: int = 3
    delays: tuple[timedelta, ...] = (timedelta(seconds=1), timedelta(seconds=2))

    def __post_init__(self) -> None:
        if self.max_attempts < 1:
            raise ValueError("max_attempts must be at least 1")
        if len(self.delays) != self.max_attempts - 1:
            raise ValueError("delays must contain exactly max_attempts - 1 entries")
        if any(delay <= timedelta(0) for delay in self.delays):
            raise ValueError("all retry delays must be positive")

    @classmethod
    def exponential(
        cls,
        *,
        max_attempts: int = 3,
        base_delay_seconds: float = 1.0,
        factor: float = 2.0,
    ) -> RetryPolicy:
        """Builds an exponential backoff policy: base, base*factor, ..."""

        if max_attempts < 1:
            raise ValueError("max_attempts must be at least 1")
        if base_delay_seconds <= 0:
            raise ValueError("base_delay_seconds must be positive")
        if factor < 1:
            raise ValueError("factor must be >= 1")
        delays = tuple(
            timedelta(seconds=base_delay_seconds * (factor**index))
            for index in range(max_attempts - 1)
        )
        return cls(max_attempts=max_attempts, delays=delays)

    @property
    def max_retries(self) -> int:
        return len(self.delays)


@dataclass(frozen=True, slots=True)
class QueueRoute:
    """Declarative description of one queue bound to a direct exchange."""

    name: str
    exchange: str
    routing_key: str | None = None
    retry: RetryPolicy | None = None
    dlq: bool = True

    def __post_init__(self) -> None:
        if not self.name or not self.exchange:
            raise ValueError("route name and exchange must be non-empty")
        if self.retry is not None and not self.dlq:
            raise ValueError("a retry policy requires dlq=True")

    @property
    def effective_routing_key(self) -> str:
        return self.routing_key or self.name

    @property
    def dlx_exchange_name(self) -> str:
        return f"{self.exchange}.{DLX_EXCHANGE_SUFFIX}"

    @property
    def dlq_queue_name(self) -> str:
        return f"{self.name}.{DLQ_QUEUE_SUFFIX}"

    @property
    def dlq_routing_key(self) -> str:
        return f"{self.name}.{DLQ_QUEUE_SUFFIX}"

    @property
    def retry_exchange_name(self) -> str:
        return f"{self.exchange}.{RETRY_EXCHANGE_SUFFIX}"

    def retry_queue_name(self, attempt: int) -> str:
        """Name of the retry queue for a 1-based retry ``attempt``."""

        if self.retry is None:
            raise TopologyError(f"route {self.name!r} has no retry policy")
        if not 1 <= attempt <= self.retry.max_retries:
            raise TopologyError(
                f"retry attempt {attempt} is out of range for route {self.name!r}"
            )
        return f"{self.name}.{RETRY_QUEUE_INFIX}.{attempt}"


class RabbitTopology:
    """Builds RabbitMQ objects for a set of routes and declares them.

    For every route the topology contains:

    * main direct exchange and durable queue bound with the route routing key;
    * dead-letter exchange ``<exchange>.dlx`` and queue ``<queue>.dlq``;
    * when retry is enabled: direct exchange ``<exchange>.retry`` and one
      queue ``<queue>.retry.<n>`` per retry with ``x-message-ttl`` equal to the
      delay; expired messages are dead-lettered back to the main exchange.
    """

    def __init__(self, routes: Iterable[QueueRoute]) -> None:
        routes_tuple = tuple(routes)
        if not routes_tuple:
            raise TopologyError("at least one route is required")

        names = [route.name for route in routes_tuple]
        if len(set(names)) != len(names):
            raise TopologyError("route names must be unique")

        delivery_keys = [
            (route.exchange, route.effective_routing_key) for route in routes_tuple
        ]
        if len(set(delivery_keys)) != len(delivery_keys):
            raise TopologyError("routes must have unique (exchange, routing_key) pairs")

        self._routes = routes_tuple
        self._routes_by_name = {route.name: route for route in routes_tuple}
        self._routes_by_delivery = {
            (route.exchange, route.effective_routing_key): route
            for route in routes_tuple
        }

        self._exchanges: dict[str, RabbitExchange] = {}
        self._main_exchanges: dict[str, RabbitExchange] = {}
        self._dlx_exchanges: dict[str, RabbitExchange] = {}
        self._retry_exchanges: dict[str, RabbitExchange] = {}
        self._main_queues: dict[str, RabbitQueue] = {}
        self._dlq_queues: dict[str, RabbitQueue] = {}
        self._retry_queues: dict[tuple[str, int], RabbitQueue] = {}
        self._bindings: list[tuple[RabbitQueue, RabbitExchange, str]] = []

        self._build()

    @property
    def routes(self) -> tuple[QueueRoute, ...]:
        return self._routes

    def get_route(self, name: str) -> QueueRoute:
        try:
            return self._routes_by_name[name]
        except KeyError as exc:
            raise TopologyError(f"unknown route {name!r}") from exc

    def find_route_for_delivery(
        self, exchange: str | None, routing_key: str
    ) -> QueueRoute | None:
        """Resolves the route for a consumed message by exchange/routing key."""

        route = self._routes_by_delivery.get((exchange or "", routing_key))
        if route is not None:
            return route
        if not exchange:
            return self._routes_by_name.get(routing_key)
        return None

    def main_exchange(self, exchange_name: str) -> RabbitExchange:
        try:
            return self._main_exchanges[exchange_name]
        except KeyError as exc:
            raise TopologyError(f"unknown exchange {exchange_name!r}") from exc

    def main_queue(self, route_name: str) -> RabbitQueue:
        self.get_route(route_name)
        return self._main_queues[route_name]

    def dlq_queue(self, route_name: str) -> RabbitQueue:
        self.get_route(route_name)
        try:
            return self._dlq_queues[route_name]
        except KeyError as exc:
            raise TopologyError(f"route {route_name!r} does not declare a DLQ") from exc

    def retry_queue(self, route_name: str, attempt: int) -> RabbitQueue:
        route = self.get_route(route_name)
        route.retry_queue_name(attempt)  # validates attempt range
        return self._retry_queues[(route_name, attempt)]

    def find_exchange(self, name: str) -> RabbitExchange | None:
        return self._exchanges.get(name)

    def _add_exchange(
        self, registry: dict[str, RabbitExchange], name: str
    ) -> RabbitExchange:
        exchange = self._exchanges.get(name)
        if exchange is None:
            exchange = RabbitExchange(name, type=ExchangeType.DIRECT, durable=True)
            self._exchanges[name] = exchange
            registry[name] = exchange
        return exchange

    def _build(self) -> None:
        for route in self._routes:
            main_exchange = self._exchanges.get(route.exchange)
            if main_exchange is None:
                main_exchange = RabbitExchange(
                    route.exchange, type=ExchangeType.DIRECT, durable=True
                )
                self._exchanges[route.exchange] = main_exchange
            self._main_exchanges[route.exchange] = main_exchange

            main_arguments: ClassicQueueArgs | None = None
            if route.dlq:
                dlx_exchange = self._add_exchange(
                    self._dlx_exchanges, route.dlx_exchange_name
                )
                main_arguments = {
                    "x-dead-letter-exchange": route.dlx_exchange_name,
                    "x-dead-letter-routing-key": route.dlq_routing_key,
                }
                dlq_queue = RabbitQueue(
                    route.dlq_queue_name,
                    durable=True,
                    routing_key=route.dlq_routing_key,
                )
                self._dlq_queues[route.name] = dlq_queue
                self._bindings.append((dlq_queue, dlx_exchange, route.dlq_routing_key))

            main_queue = RabbitQueue(
                route.name,
                durable=True,
                routing_key=route.effective_routing_key,
                arguments=main_arguments,
            )
            self._main_queues[route.name] = main_queue
            self._bindings.append(
                (main_queue, main_exchange, route.effective_routing_key)
            )

            if route.retry is not None:
                retry_exchange = self._add_exchange(
                    self._retry_exchanges, route.retry_exchange_name
                )
                for attempt, delay in enumerate(route.retry.delays, start=1):
                    retry_queue_name = route.retry_queue_name(attempt)
                    ttl_ms = max(1, int(delay.total_seconds() * 1000))
                    retry_queue = RabbitQueue(
                        retry_queue_name,
                        durable=True,
                        routing_key=retry_queue_name,
                        arguments={
                            "x-message-ttl": ttl_ms,
                            "x-dead-letter-exchange": route.exchange,
                            "x-dead-letter-routing-key": (route.effective_routing_key),
                        },
                    )
                    self._retry_queues[(route.name, attempt)] = retry_queue
                    self._bindings.append(
                        (retry_queue, retry_exchange, retry_queue_name)
                    )

    async def declare(self, broker: RabbitBroker) -> None:
        """Idempotently declares all exchanges, queues and bindings."""

        declared_exchanges = {
            name: await broker.declare_exchange(exchange)
            for name, exchange in self._exchanges.items()
        }
        declared_queues = {}
        for queue, exchange, routing_key in self._bindings:
            declared_queue = declared_queues.get(queue.name)
            if declared_queue is None:
                declared_queue = await broker.declare_queue(queue)
                declared_queues[queue.name] = declared_queue
            await declared_queue.bind(
                declared_exchanges[exchange.name], routing_key=routing_key
            )
