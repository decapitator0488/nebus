from pydantic_settings import BaseSettings, SettingsConfigDict


class _BaseEnvSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )


class ServiceSettings(_BaseEnvSettings):
    """Common settings every service can inherit from."""

    app_name: str = "service"
    environment: str = "local"
    log_level: str = "INFO"


class DatabaseSettings(_BaseEnvSettings):
    """PostgreSQL connection settings (``DATABASE_*`` environment variables)."""

    model_config = SettingsConfigDict(
        env_prefix="DATABASE_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    url: str = "postgresql+asyncpg://payments:payments@localhost:5432/payments"
    pool_size: int = 10
    max_overflow: int = 20
    pool_timeout_seconds: float = 30.0
    echo: bool = False


class RabbitMQSettings(_BaseEnvSettings):
    """RabbitMQ connection settings (``RABBITMQ_*`` environment variables)."""

    model_config = SettingsConfigDict(
        env_prefix="RABBITMQ_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    url: str = "amqp://payments:payments@localhost:5672/"
    prefetch_count: int = 1
    publish_timeout_seconds: float = 10.0
    connect_timeout_seconds: float = 10.0
    reconnect_interval_seconds: float = 5.0
