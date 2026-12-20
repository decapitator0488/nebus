from __future__ import annotations

import json
import logging
import sys
from contextvars import ContextVar
from datetime import UTC, datetime
from typing import Any, TextIO

request_id_var: ContextVar[str | None] = ContextVar("request_id", default=None)
payment_id_var: ContextVar[str | None] = ContextVar("payment_id", default=None)
event_id_var: ContextVar[str | None] = ContextVar("event_id", default=None)

_CONTEXT_VARS: tuple[tuple[str, ContextVar[str | None]], ...] = (
    ("request_id", request_id_var),
    ("payment_id", payment_id_var),
    ("event_id", event_id_var),
)
_PROTECTED_FIELDS = frozenset(
    {
        "timestamp",
        "level",
        "service",
        "logger",
        "message",
        "exception",
        "stack",
        "color_message",
    }
)
_RESERVED_RECORD_FIELDS = frozenset(
    logging.LogRecord("", 0, "", 0, "", (), None).__dict__.keys()
) | {"asctime", "message", "taskName"}


class JsonFormatter(logging.Formatter):
    """Formats log records as single-line JSON objects."""

    def __init__(self, service_name: str) -> None:
        super().__init__()
        self._service_name = service_name

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": datetime.fromtimestamp(record.created, tz=UTC).isoformat(
                timespec="milliseconds"
            ),
            "level": record.levelname,
            "service": self._service_name,
            "logger": record.name,
            "message": record.getMessage(),
        }
        for name, var in _CONTEXT_VARS:
            value = var.get()
            if value:
                payload[name] = value
        for key, value in record.__dict__.items():
            if (
                key in _RESERVED_RECORD_FIELDS
                or key in _PROTECTED_FIELDS
                or key.startswith("_")
            ):
                continue
            payload[key] = value
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        if record.stack_info:
            payload["stack"] = self.formatStack(record.stack_info)
        return json.dumps(payload, ensure_ascii=False, default=str)


def setup_logging(
    level: str = "INFO",
    *,
    service_name: str = "service",
    stream: TextIO | None = None,
) -> None:
    """Configures root logging with JSON output.

    Third-party loggers (uvicorn, faststream, aio_pika) are redirected to the
    root handler so every line has the same structured format.
    """

    handler = logging.StreamHandler(stream or sys.stdout)
    handler.setFormatter(JsonFormatter(service_name))

    root = logging.getLogger()
    root.handlers.clear()
    root.addHandler(handler)
    root.setLevel(level.upper())

    for logger_name in ("uvicorn", "uvicorn.error", "uvicorn.access", "faststream"):
        third_party = logging.getLogger(logger_name)
        third_party.handlers.clear()
        third_party.propagate = True
        third_party.setLevel(level.upper())

    for noisy_logger in ("aiormq", "aio_pika", "httpx", "httpcore"):
        logging.getLogger(noisy_logger).setLevel(logging.WARNING)
