from __future__ import annotations

from collections.abc import Mapping
from typing import Any

import httpx


class WebhookDeliveryError(RuntimeError):
    """Raised when a webhook could not be delivered (network error or non-2xx)."""

    def __init__(self, message: str, *, status_code: int | None = None) -> None:
        super().__init__(message)
        self.status_code = status_code


class WebhookSender:
    """Async JSON webhook sender with a bounded timeout."""

    def __init__(
        self,
        timeout_seconds: float = 5.0,
        *,
        transport: httpx.AsyncBaseTransport | None = None,
        user_agent: str = "nebus-webhook/1.0",
    ) -> None:
        self._client = httpx.AsyncClient(
            timeout=httpx.Timeout(timeout_seconds),
            follow_redirects=False,
            transport=transport,
            headers={"User-Agent": user_agent},
        )

    async def send(
        self,
        url: str,
        payload: Mapping[str, Any],
        *,
        headers: Mapping[str, str] | None = None,
    ) -> None:
        try:
            response = await self._client.post(url, json=dict(payload), headers=headers)
        except httpx.HTTPError as exc:
            raise WebhookDeliveryError(
                f"Webhook request failed: {type(exc).__name__}: {exc}"
            ) from exc
        if not response.is_success:
            raise WebhookDeliveryError(
                f"Webhook responded with HTTP {response.status_code}",
                status_code=response.status_code,
            )

    async def aclose(self) -> None:
        await self._client.aclose()

    async def __aenter__(self) -> WebhookSender:
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self.aclose()
