from __future__ import annotations

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

import uvicorn
from common_tools.db import Database
from common_tools.logging import setup_logging
from fastapi import FastAPI
from payments.application.use_cases.create_payment import CreatePaymentUseCase
from payments.application.use_cases.get_payment import GetPaymentUseCase
from payments.infrastructure.persistence.uow import make_uow_factory

from services.api.config import ApiSettings, load_api_settings
from services.api.errors import register_exception_handlers
from services.api.middleware import ApiKeyMiddleware, RequestContextMiddleware
from services.api.routers import health, payments


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None]:
    database: Database = app.state.database
    try:
        yield
    finally:
        await database.dispose()


def create_app(settings: ApiSettings | None = None) -> FastAPI:
    """Composition root: builds adapters and use cases for the HTTP API."""

    resolved_settings = settings or load_api_settings()
    app = FastAPI(
        title="Payments API",
        version="1.0.0",
        description=(
            "Asynchronous payment processing service: accepts payments, "
            "publishes events through the transactional outbox and notifies "
            "clients via webhooks."
        ),
        lifespan=lifespan,
    )

    database = Database(resolved_settings.database)
    uow_factory = make_uow_factory(database.session_factory)
    app.state.settings = resolved_settings
    app.state.database = database
    app.state.ping_database = database.ping
    app.state.create_payment_use_case = CreatePaymentUseCase(uow_factory)
    app.state.get_payment_use_case = GetPaymentUseCase(uow_factory)

    register_exception_handlers(app)
    # Added last = outermost: request-id/access-log wrap auth rejections too.
    app.add_middleware(ApiKeyMiddleware, api_key=resolved_settings.api_key)
    app.add_middleware(RequestContextMiddleware)
    app.include_router(health.router)
    app.include_router(payments.router)
    return app


def main() -> None:
    settings = load_api_settings()
    setup_logging(settings.log_level, service_name=settings.app_name)
    uvicorn.run(
        "services.api.main:create_app",
        factory=True,
        host=settings.api_host,
        port=settings.api_port,
        log_config=None,
        access_log=False,
    )


if __name__ == "__main__":
    main()
