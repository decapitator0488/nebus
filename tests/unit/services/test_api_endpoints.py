from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import UUID

import httpx
import pytest
from common_model.enums import Currency, PaymentStatus
from common_tools.config import DatabaseSettings
from payments.application.commands import CreatePaymentCommand
from payments.application.errors import IdempotencyConflictError, PaymentNotFoundError
from payments.domain.entities import Payment
from pydantic import SecretStr

from services.api.config import ApiSettings, load_api_settings
from services.api.main import create_app
from tests.fakes import make_payment

PAYMENT_ID = UUID("11111111-1111-1111-1111-111111111111")
CREATED_AT = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
PROCESSED_AT = CREATED_AT + timedelta(seconds=4)
API_KEY = "test-api-key"


class FakeCreatePaymentUseCase:
    def __init__(
        self,
        payment: Payment | None = None,
        error: Exception | None = None,
    ) -> None:
        self.payment = payment
        self.error = error
        self.commands: list[CreatePaymentCommand] = []

    async def execute(self, command: CreatePaymentCommand) -> Payment:
        self.commands.append(command)
        if self.error is not None:
            raise self.error
        assert self.payment is not None
        return self.payment


class FakeGetPaymentUseCase:
    def __init__(
        self,
        payment: Payment | None = None,
        error: Exception | None = None,
    ) -> None:
        self.payment = payment
        self.error = error
        self.ids: list[UUID] = []

    async def execute(self, payment_id: UUID) -> Payment:
        self.ids.append(payment_id)
        if self.error is not None:
            raise self.error
        assert self.payment is not None
        return self.payment


def _settings() -> ApiSettings:
    return ApiSettings(
        api_key=SecretStr(API_KEY),
        database=DatabaseSettings(
            url="postgresql+asyncpg://unused:unused@localhost:1/unused"
        ),
    )


def _app(
    *,
    create_use_case: FakeCreatePaymentUseCase | None = None,
    get_use_case: FakeGetPaymentUseCase | None = None,
) -> Any:
    app = create_app(_settings())
    if create_use_case is not None:
        app.state.create_payment_use_case = create_use_case
    if get_use_case is not None:
        app.state.get_payment_use_case = get_use_case
    return app


def _client(app: Any) -> httpx.AsyncClient:
    transport = httpx.ASGITransport(app=app)
    return httpx.AsyncClient(transport=transport, base_url="http://test")


def _valid_body(**overrides: object) -> dict[str, object]:
    body: dict[str, object] = {
        "amount": "100.50",
        "currency": "RUB",
        "description": "Order",
        "metadata": {"order": 1},
        "webhook_url": "https://example.com/hook",
    }
    body.update(overrides)
    return body


async def test_create_payment_returns_202_location_and_builds_command() -> None:
    payment = make_payment(payment_id=PAYMENT_ID, created_at=CREATED_AT)
    use_case = FakeCreatePaymentUseCase(payment)
    async with _client(_app(create_use_case=use_case)) as client:
        response = await client.post(
            "/api/v1/payments",
            json=_valid_body(),
            headers={
                "X-API-Key": API_KEY,
                "Idempotency-Key": "  idem-1  ",
                "X-Request-ID": "req-123",
            },
        )

    assert response.status_code == 202
    assert response.headers["location"] == f"/api/v1/payments/{PAYMENT_ID}"
    assert response.headers["x-request-id"] == "req-123"
    assert response.json() == {
        "payment_id": str(PAYMENT_ID),
        "status": "pending",
        "created_at": "2026-01-02T03:04:05Z",
    }
    assert len(use_case.commands) == 1
    command = use_case.commands[0]
    assert command.idempotency_key == "idem-1"
    assert command.amount == Decimal("100.50")
    assert command.currency is Currency.RUB
    assert command.description == "Order"
    assert command.metadata == {"order": 1}
    assert command.webhook_url == "https://example.com/hook"


async def test_create_payment_defaults_description_and_metadata() -> None:
    payment = make_payment(payment_id=PAYMENT_ID, created_at=CREATED_AT)
    use_case = FakeCreatePaymentUseCase(payment)
    body = _valid_body()
    body.pop("description")
    body.pop("metadata")
    async with _client(_app(create_use_case=use_case)) as client:
        response = await client.post(
            "/api/v1/payments",
            json=body,
            headers={"X-API-Key": API_KEY, "Idempotency-Key": "idem-1"},
        )

    assert response.status_code == 202
    assert use_case.commands[0].description == ""
    assert use_case.commands[0].metadata == {}


async def test_idempotency_conflict_is_mapped_to_409() -> None:
    use_case = FakeCreatePaymentUseCase(error=IdempotencyConflictError("idem-1"))
    async with _client(_app(create_use_case=use_case)) as client:
        response = await client.post(
            "/api/v1/payments",
            json=_valid_body(),
            headers={"X-API-Key": API_KEY, "Idempotency-Key": "idem-1"},
        )

    assert response.status_code == 409
    assert "detail" in response.json()


async def test_get_payment_returns_full_payment_with_amount_as_string() -> None:
    payment = make_payment(
        payment_id=PAYMENT_ID,
        amount=Decimal("100.50"),
        created_at=CREATED_AT,
        status=PaymentStatus.SUCCEEDED,
        processed_at=PROCESSED_AT,
        notified_at=PROCESSED_AT,
    )
    use_case = FakeGetPaymentUseCase(payment)
    async with _client(_app(get_use_case=use_case)) as client:
        response = await client.get(
            f"/api/v1/payments/{PAYMENT_ID}",
            headers={"X-API-Key": API_KEY},
        )

    assert response.status_code == 200
    body = response.json()
    assert body == {
        "payment_id": str(PAYMENT_ID),
        "amount": "100.50",
        "currency": "RUB",
        "description": "Order",
        "metadata": {},
        "status": "succeeded",
        "webhook_url": "https://example.com/webhook",
        "created_at": "2026-01-02T03:04:05Z",
        "processed_at": "2026-01-02T03:04:09Z",
    }
    assert isinstance(body["amount"], str)
    assert use_case.ids == [PAYMENT_ID]


async def test_get_unknown_payment_is_mapped_to_404() -> None:
    use_case = FakeGetPaymentUseCase(error=PaymentNotFoundError(PAYMENT_ID))
    async with _client(_app(get_use_case=use_case)) as client:
        response = await client.get(
            f"/api/v1/payments/{PAYMENT_ID}",
            headers={"X-API-Key": API_KEY},
        )

    assert response.status_code == 404
    assert response.json() == {"detail": "Payment not found"}


async def test_get_payment_requires_api_key() -> None:
    use_case = FakeGetPaymentUseCase()
    async with _client(_app(get_use_case=use_case)) as client:
        response = await client.get(f"/api/v1/payments/{PAYMENT_ID}")

    assert response.status_code == 401
    assert use_case.ids == []


async def test_unknown_api_path_is_protected_by_api_key_middleware() -> None:
    async with _client(_app()) as client:
        without_key = await client.get(
            "/api/v1/unknown", headers={"X-Request-ID": "auth-check"}
        )
        with_key = await client.get("/api/v1/unknown", headers={"X-API-Key": API_KEY})

    assert without_key.status_code == 401
    assert without_key.json() == {"detail": "Invalid or missing API key"}
    assert without_key.headers["x-request-id"] == "auth-check"
    assert with_key.status_code == 404


async def test_health_checks_database_and_is_open() -> None:
    app = _app()
    pings: list[bool] = []

    async def healthy_ping() -> None:
        pings.append(True)

    app.state.ping_database = healthy_ping
    async with _client(app) as client:
        response = await client.get("/health")

    assert response.status_code == 200
    assert response.json() == {"status": "ok"}
    assert pings == [True]


async def test_health_returns_503_when_database_is_unavailable() -> None:
    app = _app()

    async def failing_ping() -> None:
        raise ConnectionError("database is down")

    app.state.ping_database = failing_ping
    async with _client(app) as client:
        response = await client.get("/health")

    assert response.status_code == 503


async def test_docs_and_openapi_are_open() -> None:
    async with _client(_app()) as client:
        assert (await client.get("/openapi.json")).status_code == 200
        assert (await client.get("/docs")).status_code == 200


async def test_request_id_is_generated_when_missing() -> None:
    async with _client(_app()) as client:
        response = await client.get(f"/api/v1/payments/{PAYMENT_ID}")

    assert response.status_code == 401
    assert response.headers["x-request-id"]


def test_load_api_settings_reads_api_key_from_environment(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("API_KEY", "settings-from-env")

    settings = load_api_settings()

    assert settings.api_key.get_secret_value() == "settings-from-env"


async def test_request_id_is_returned_on_validation_errors() -> None:
    async with _client(_app()) as client:
        response = await client.post(
            "/api/v1/payments",
            json={"amount": "bad"},
            headers={
                "X-API-Key": API_KEY,
                "Idempotency-Key": "idem-1",
                "X-Request-ID": "client-request-id",
            },
        )

    assert response.status_code == 422
    assert response.headers["x-request-id"] == "client-request-id"
