class CommonToolsError(Exception):
    """Base class for infrastructure errors raised by common_tools."""


class TopologyError(CommonToolsError):
    """Raised when a RabbitMQ topology or route is misconfigured."""


class PublishError(CommonToolsError):
    """Raised when RabbitMQ did not confirm a published message."""

    def __init__(
        self,
        message: str,
        *,
        exchange: str | None = None,
        routing_key: str | None = None,
    ) -> None:
        super().__init__(message)
        self.exchange = exchange
        self.routing_key = routing_key
