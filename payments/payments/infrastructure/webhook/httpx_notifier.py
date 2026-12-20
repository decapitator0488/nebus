from __future__ import annotations

from uuid import UUID

from common_model.webhooks import WebhookPayload
from common_tools.http import WebhookSender

EVENT_ID_HEADER = "X-Webhook-Event-Id"
ATTEMPT_HEADER = "X-Webhook-Attempt"


class HttpxWebhookNotifier:
    """Sends JSON webhooks through httpx with a bounded timeout and no redirects."""

    def __init__(
        self,
        timeout_seconds: float = 5.0,
        *,
        sender: WebhookSender | None = None,
    ) -> None:
        self._owns_sender = sender is None
        self._sender = sender or WebhookSender(timeout_seconds=timeout_seconds)

    async def notify(
        self,
        url: str,
        payload: WebhookPayload,
        *,
        event_id: UUID,
        attempt: int,
    ) -> None:
        await self._sender.send(
            url,
            payload.model_dump(mode="json"),
            headers={
                EVENT_ID_HEADER: str(event_id),
                ATTEMPT_HEADER: str(attempt),
            },
        )

    async def aclose(self) -> None:
        if self._owns_sender:
            await self._sender.aclose()
