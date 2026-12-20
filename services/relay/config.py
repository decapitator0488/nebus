from common_tools.config import DatabaseSettings, RabbitMQSettings, ServiceSettings
from pydantic import Field


class RelaySettings(ServiceSettings):
    app_name: str = "payments-relay"
    database: DatabaseSettings = Field(default_factory=DatabaseSettings)
    rabbitmq: RabbitMQSettings = Field(default_factory=RabbitMQSettings)
    outbox_batch_size: int = Field(default=50, gt=0)
    outbox_poll_interval_seconds: float = Field(default=0.5, gt=0)
    outbox_error_backoff_seconds: float = Field(default=2.0, gt=0)
    # Published outbox rows older than this are deleted; 0 disables cleanup.
    outbox_retention_hours: float = Field(default=168.0, ge=0)
    outbox_cleanup_interval_seconds: float = Field(default=3600.0, gt=0)
