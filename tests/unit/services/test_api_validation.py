from __future__ import annotations

from collections.abc import AsyncIterator

import httpx
import pytest
import pytest_asyncio
from common_tools.config import DatabaseSettings
from pydantic import SecretStr

from services.api.config import ApiSettings
from services.api.main import create_app

HEADERS = {
    "X-API-Key": "test-api-key",
    "Idempotency-Key": "validation-test",
}


def _app() -> object:
    settings = ApiSettings(
        api_key=SecretStr("test-api-key"),
        database=DatabaseSettings(
            url="postgresql+asyncpg://unused:unused@localhost:1/unused"
        ),
    )
    return create_app(settings)


@pytest_asyncio.fixture
async def client() -> AsyncIterator[httpx.AsyncClient]:
    transport = httpx.ASGITransport(app=_app())  # type: ignore[arg-type]
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        yield client


async def test_nan_metadata_returns_serializable_422_without_input_echo(
    client: httpx.AsyncClient,
) -> None:
    body = (
        '{"amount":"1.00","currency":"RUB","metadata":{"x":NaN},'
        '"webhook_url":"https://example.com/hook"}'
    )
    response = await client.post(
        "/api/v1/payments",
        content=body.encode("utf-8"),
        headers={**HEADERS, "Content-Type": "application/json"},
    )

    assert response.status_code == 422
    detail = response.json()["detail"]
    assert detail[0]["loc"] == ["body", "metadata"]
    assert "NaN" in detail[0]["msg"]
    assert set(detail[0]) == {"type", "loc", "msg"}


async def test_oversized_metadata_returns_422(client: httpx.AsyncClient) -> None:
    body = (
        '{"amount":"1.00","currency":"RUB","metadata":{"blob":"'
        + "x" * 20000
        + '"},"webhook_url":"https://example.com/hook"}'
    )
    response = await client.post(
        "/api/v1/payments",
        content=body.encode("utf-8"),
        headers={**HEADERS, "Content-Type": "application/json"},
    )

    assert response.status_code == 422
    detail = response.json()["detail"]
    assert detail[0]["loc"] == ["body", "metadata"]
    assert "16384" in detail[0]["msg"]
    assert set(detail[0]) == {"type", "loc", "msg"}


async def test_metadata_must_be_a_json_object(client: httpx.AsyncClient) -> None:
    response = await client.post(
        "/api/v1/payments",
        json={
            "amount": "1.00",
            "currency": "RUB",
            "metadata": ["not", "an", "object"],
            "webhook_url": "https://example.com/hook",
        },
        headers=HEADERS,
    )

    assert response.status_code == 422
    assert response.json()["detail"][0]["loc"] == ["body", "metadata"]


async def test_missing_api_key_is_rejected(client: httpx.AsyncClient) -> None:
    response = await client.post(
        "/api/v1/payments",
        json={
            "amount": "1.00",
            "currency": "RUB",
            "webhook_url": "https://example.com/hook",
        },
        headers={"Idempotency-Key": "no-key"},
    )

    assert response.status_code == 401
    assert response.json() == {"detail": "Invalid or missing API key"}


async def test_wrong_api_key_is_rejected(client: httpx.AsyncClient) -> None:
    response = await client.post(
        "/api/v1/payments",
        json={
            "amount": "1.00",
            "currency": "RUB",
            "webhook_url": "https://example.com/hook",
        },
        headers={**HEADERS, "X-API-Key": "wrong-key"},
    )

    assert response.status_code == 401


@pytest.mark.parametrize("key", ["", "   "])
async def test_blank_idempotency_key_returns_422(
    client: httpx.AsyncClient, key: str
) -> None:
    response = await client.post(
        "/api/v1/payments",
        json={
            "amount": "1.00",
            "currency": "RUB",
            "webhook_url": "https://example.com/hook",
        },
        headers={**HEADERS, "Idempotency-Key": key},
    )

    assert response.status_code == 422
    detail = response.json()["detail"]
    assert detail[0]["loc"] == ["header", "Idempotency-Key"]
    assert set(detail[0]) == {"type", "loc", "msg"}


async def test_missing_idempotency_key_returns_422(client: httpx.AsyncClient) -> None:
    response = await client.post(
        "/api/v1/payments",
        json={
            "amount": "1.00",
            "currency": "RUB",
            "webhook_url": "https://example.com/hook",
        },
        headers={"X-API-Key": "test-api-key"},
    )

    assert response.status_code == 422
    detail = response.json()["detail"]
    assert detail[0]["loc"] == ["header", "Idempotency-Key"]
    assert set(detail[0]) == {"type", "loc", "msg"}


async def test_invalid_payment_uuid_returns_422(client: httpx.AsyncClient) -> None:
    response = await client.get(
        "/api/v1/payments/not-a-uuid",
        headers={"X-API-Key": "test-api-key"},
    )

    assert response.status_code == 422
    detail = response.json()["detail"]
    assert detail[0]["loc"] == ["path", "payment_id"]
    assert set(detail[0]) == {"type", "loc", "msg"}


@pytest.mark.parametrize(
    "payload",
    [
        {"amount": "0", "currency": "RUB", "webhook_url": "https://e.com/h"},
        {"amount": "-10", "currency": "RUB", "webhook_url": "https://e.com/h"},
        {"amount": "10.999", "currency": "RUB", "webhook_url": "https://e.com/h"},
        {"amount": "1.00", "currency": "GBP", "webhook_url": "https://e.com/h"},
        {"amount": "1.00", "currency": "RUB", "webhook_url": "ftp://e.com/h"},
        {
            "amount": "1.00",
            "currency": "RUB",
            "webhook_url": "https://e.com/h",
            "extra": "forbidden",
        },
    ],
)
async def test_invalid_payment_requests_return_422(
    client: httpx.AsyncClient, payload: dict[str, object]
) -> None:
    response = await client.post("/api/v1/payments", json=payload, headers=HEADERS)

    assert response.status_code == 422
    for error in response.json()["detail"]:
        assert set(error) == {"type", "loc", "msg"}
