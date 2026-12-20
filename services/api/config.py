from common_tools.config import DatabaseSettings, ServiceSettings
from pydantic import Field, SecretStr


class ApiSettings(ServiceSettings):
    app_name: str = "payments-api"
    api_key: SecretStr
    api_host: str = "0.0.0.0"
    api_port: int = Field(default=8000, gt=0, le=65535)
    database: DatabaseSettings = Field(default_factory=DatabaseSettings)


def load_api_settings() -> ApiSettings:
    """Loads API settings from environment variables and ``.env``.

    ``api_key`` is a required Pydantic Settings field populated inside
    ``BaseSettings.__init__``; static type checkers cannot see that source, so
    the Pyright/Pylance diagnostic is suppressed only for this call.
    """

    return ApiSettings()  # pyright: ignore[reportCallIssue]
