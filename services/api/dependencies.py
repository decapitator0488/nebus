from __future__ import annotations

import secrets
from typing import Annotated

from fastapi import Header, HTTPException, Request, status
from payments.application.use_cases.create_payment import CreatePaymentUseCase
from payments.application.use_cases.get_payment import GetPaymentUseCase


async def verify_api_key(
    request: Request,
    x_api_key: Annotated[str | None, Header(alias="X-API-Key")] = None,
) -> None:
    settings = request.app.state.settings
    expected = settings.api_key.get_secret_value()
    if not x_api_key or not secrets.compare_digest(
        x_api_key.encode("utf-8"), expected.encode("utf-8")
    ):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or missing API key",
            headers={"WWW-Authenticate": "ApiKey"},
        )


def get_create_payment_use_case(request: Request) -> CreatePaymentUseCase:
    return request.app.state.create_payment_use_case


def get_get_payment_use_case(request: Request) -> GetPaymentUseCase:
    return request.app.state.get_payment_use_case
