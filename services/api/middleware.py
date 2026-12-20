from __future__ import annotations

import logging
import secrets
import time
from uuid import uuid4

from common_tools.logging import request_id_var
from pydantic import SecretStr
from starlette.datastructures import MutableHeaders
from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Message, Receive, Scope, Send

logger = logging.getLogger(__name__)

_REQUEST_ID_HEADER = b"x-request-id"
_API_KEY_HEADER = b"x-api-key"
_MAX_REQUEST_ID_LENGTH = 128
_PROTECTED_PREFIX = "/api/v1"


class ApiKeyMiddleware:
    """Rejects unauthenticated requests to the whole ``/api/v1/*`` namespace.

    Router-level ``verify_api_key`` remains as the OpenAPI-visible guard for
    known endpoints; this middleware also covers unknown paths and unsupported
    methods under the API prefix.
    """

    def __init__(self, app: ASGIApp, *, api_key: SecretStr) -> None:
        self.app = app
        self._expected = api_key.get_secret_value().encode("utf-8")

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "http" and self._is_protected(scope.get("path", "")):
            provided = self._api_key(scope)
            if provided is None or not secrets.compare_digest(
                provided.encode("utf-8"), self._expected
            ):
                response = JSONResponse(
                    status_code=401,
                    content={"detail": "Invalid or missing API key"},
                    headers={"WWW-Authenticate": "ApiKey"},
                )
                await response(scope, receive, send)
                return
        await self.app(scope, receive, send)

    @staticmethod
    def _is_protected(path: str) -> bool:
        return path == _PROTECTED_PREFIX or path.startswith(f"{_PROTECTED_PREFIX}/")

    @staticmethod
    def _api_key(scope: Scope) -> str | None:
        for name, value in scope.get("headers", []):
            if name == _API_KEY_HEADER:
                return value.decode("latin-1")
        return None


class RequestContextMiddleware:
    """Binds a request id to logs and emits a structured access log line."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        request_id = self._incoming_request_id(scope) or uuid4().hex
        token = request_id_var.set(request_id)
        start = time.perf_counter()
        status_code = 500

        async def send_wrapper(message: Message) -> None:
            nonlocal status_code
            if message["type"] == "http.response.start":
                status_code = message["status"]
                headers = MutableHeaders(scope=message)
                headers["X-Request-ID"] = request_id
            await send(message)

        try:
            await self.app(scope, receive, send_wrapper)
        finally:
            duration_ms = round((time.perf_counter() - start) * 1000, 2)
            path = scope.get("path", "")
            log = (
                logger.debug if path == "/health" and status_code < 400 else logger.info
            )
            log(
                "http request completed",
                extra={
                    "method": scope.get("method"),
                    "path": path,
                    "status_code": status_code,
                    "duration_ms": duration_ms,
                },
            )
            request_id_var.reset(token)

    @staticmethod
    def _incoming_request_id(scope: Scope) -> str | None:
        for name, value in scope.get("headers", []):
            if name == _REQUEST_ID_HEADER:
                candidate = value.decode("latin-1").strip()
                return candidate[:_MAX_REQUEST_ID_LENGTH] or None
        return None
