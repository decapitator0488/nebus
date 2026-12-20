from __future__ import annotations

import json
from datetime import UTC, datetime
from decimal import Decimal
from uuid import UUID

import httpx
import pytest
from common_model.enums import Currency, PaymentStatus
from common_model.webhooks import WebhookPayload
from common_tools.http import WebhookDeliveryError, WebhookSender
from payments.infrastructure.webhook.httpx_notifier import HttpxWebhookNotifier

EVENT_ID = UUID("11111111-1111-1111-1111-111111111111")
PAYMENT_ID = UUID("22222222-2222-2222-2222-222222222222")
NOW = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)

PAYLOAD = WebhookPayload(
    event_id=EVENT_ID,
    event_type="payment.succeeded",
    payment_id=PAYMENT_ID,
    status=PaymentStatus.SUCCEEDED,
    amount=Decimal("100.50"),
    currency=Currency.RUB,
    description="Order",
    metadata={"order": 1},
    created_at=NOW,
    processed_at=NOW,
)


async def test_webhook_sender_posts_json_with_headers() -> None:
    captured: dict[str, object] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["method"] = request.method
        captured["url"] = str(request.url)
        captured["headers"] = dict(request.headers)
        captured["body"] = json.loads(request.content)
        return httpx.Response(200, json={"received": True})

    async with WebhookSender(
        timeout_seconds=1.0, transport=httpx.MockTransport(handler)
    ) as sender:
        await sender.send(
            "https://client.example/webhook",
            {"payment_id": "p-1", "status": "succeeded"},
            headers={"X-Webhook-Attempt": "1"},
        )

    assert captured["method"] == "POST"
    assert captured["url"] == "https://client.example/webhook"
    assert captured["body"] == {"payment_id": "p-1", "status": "succeeded"}
    headers = captured["headers"]
    assert isinstance(headers, dict)
    assert headers["x-webhook-attempt"] == "1"
    assert headers["content-type"] == "application/json"


async def test_webhook_sender_raises_on_non_2xx() -> None:
    transport = httpx.MockTransport(lambda request: httpx.Response(503))
    async with WebhookSender(timeout_seconds=1.0, transport=transport) as sender:
        with pytest.raises(WebhookDeliveryError) as exc_info:
            await sender.send("https://client.example/webhook", {"a": 1})
    assert exc_info.value.status_code == 503


async def test_webhook_sender_wraps_network_errors() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection refused", request=request)

    async with WebhookSender(
        timeout_seconds=1.0, transport=httpx.MockTransport(handler)
    ) as sender:
        with pytest.raises(WebhookDeliveryError) as exc_info:
            await sender.send("https://client.example/webhook", {"a": 1})
    assert exc_info.value.status_code is None
    assert "ConnectError" in str(exc_info.value)


async def test_webhook_sender_does_not_follow_redirects() -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(302, headers={"Location": "https://other.example/hook"})

    async with WebhookSender(
        timeout_seconds=1.0, transport=httpx.MockTransport(handler)
    ) as sender:
        with pytest.raises(WebhookDeliveryError) as exc_info:
            await sender.send("https://client.example/webhook", {"a": 1})

    assert exc_info.value.status_code == 302
    assert len(requests) == 1


async def test_webhook_sender_uses_configured_timeout() -> None:
    sender = WebhookSender(
        timeout_seconds=5.0,
        transport=httpx.MockTransport(lambda request: httpx.Response(204)),
    )
    try:
        assert sender._client.timeout.read == 5.0
    finally:
        await sender.aclose()


async def test_httpx_notifier_sends_webhook_payload_and_headers() -> None:
    captured: dict[str, object] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["url"] = str(request.url)
        captured["headers"] = dict(request.headers)
        captured["body"] = json.loads(request.content)
        return httpx.Response(200)

    sender = WebhookSender(timeout_seconds=5.0, transport=httpx.MockTransport(handler))
    notifier = HttpxWebhookNotifier(sender=sender)
    await notifier.notify(
        "https://client.example/webhook",
        PAYLOAD,
        event_id=EVENT_ID,
        attempt=2,
    )

    headers = captured["headers"]
    assert isinstance(headers, dict)
    assert headers["x-webhook-event-id"] == str(EVENT_ID)
    assert headers["x-webhook-attempt"] == "2"
    assert headers["content-type"] == "application/json"
    body = captured["body"]
    assert isinstance(body, dict)
    assert body["event_id"] == str(EVENT_ID)
    assert body["event_type"] == "payment.succeeded"
    assert body["payment_id"] == str(PAYMENT_ID)
    assert body["status"] == "succeeded"
    assert body["amount"] == "100.50"
    assert body["currency"] == "RUB"
    assert body["description"] == "Order"
    assert body["metadata"] == {"order": 1}
    assert body["created_at"] == NOW.isoformat().replace("+00:00", "Z")
    assert body["processed_at"] == NOW.isoformat().replace("+00:00", "Z")


async def test_httpx_notifier_propagates_delivery_error() -> None:
    sender = WebhookSender(
        timeout_seconds=5.0,
        transport=httpx.MockTransport(lambda request: httpx.Response(500)),
    )
    notifier = HttpxWebhookNotifier(sender=sender)

    with pytest.raises(WebhookDeliveryError) as exc_info:
        await notifier.notify(
            "https://client.example/fail",
            PAYLOAD,
            event_id=EVENT_ID,
            attempt=1,
        )
    assert exc_info.value.status_code == 500
