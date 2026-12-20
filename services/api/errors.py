from __future__ import annotations

from typing import cast

from fastapi import FastAPI, Request, status
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from payments.application.errors import IdempotencyConflictError, PaymentNotFoundError


async def request_validation_exception_handler(
    request: Request, exc: Exception
) -> JSONResponse:
    """Returns compact validation errors without echoing the raw input.

    Pydantic includes the offending value in ``input``; echoing it can break
    JSON serialization (for example NaN/Infinity parsed from the request body).
    The handler is registered for ``RequestValidationError``; the broad
    annotation matches Starlette's ``ExceptionHandler`` protocol.
    """

    del request
    validation_error = cast(RequestValidationError, exc)
    errors = [
        {
            "type": error.get("type"),
            "loc": list(error.get("loc", ())),
            "msg": error.get("msg"),
        }
        for error in validation_error.errors()
    ]
    return JSONResponse(
        status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
        content={"detail": errors},
    )


async def idempotency_conflict_handler(
    request: Request, exc: Exception
) -> JSONResponse:
    del request, exc
    return JSONResponse(
        status_code=status.HTTP_409_CONFLICT,
        content={
            "detail": (
                "Idempotency-Key was already used with a different request payload"
            )
        },
    )


async def payment_not_found_handler(request: Request, exc: Exception) -> JSONResponse:
    del request, exc
    return JSONResponse(
        status_code=status.HTTP_404_NOT_FOUND,
        content={"detail": "Payment not found"},
    )


def register_exception_handlers(app: FastAPI) -> None:
    app.add_exception_handler(
        RequestValidationError, request_validation_exception_handler
    )
    app.add_exception_handler(IdempotencyConflictError, idempotency_conflict_handler)
    app.add_exception_handler(PaymentNotFoundError, payment_not_found_handler)
