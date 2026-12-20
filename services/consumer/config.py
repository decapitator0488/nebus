from __future__ import annotations

from common_tools.config import DatabaseSettings, RabbitMQSettings, ServiceSettings
from pydantic import Field, model_validator


class ConsumerSettings(ServiceSettings):
    app_name: str = "payments-consumer"
    database: DatabaseSettings = Field(default_factory=DatabaseSettings)
    rabbitmq: RabbitMQSettings = Field(default_factory=RabbitMQSettings)
    webhook_timeout_seconds: float = Field(default=5.0, gt=0)
    gateway_min_delay_seconds: float = Field(default=2.0, ge=0)
    gateway_max_delay_seconds: float = Field(default=5.0, ge=0)
    gateway_success_rate: float = Field(default=0.9, ge=0, le=1)

    @model_validator(mode="after")
    def _validate_delay_range(self) -> ConsumerSettings:
        if self.gateway_min_delay_seconds > self.gateway_max_delay_seconds:
            raise ValueError(
                "gateway_min_delay_seconds must not exceed gateway_max_delay_seconds"
            )
        return self
