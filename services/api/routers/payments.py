from __future__ import annotations

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Header, HTTPException, Response, status
from payments.application.use_cases.create_payment import CreatePaymentUseCase
from payments.application.use_cases.get_payment import GetPaymentUseCase

from services.api.dependencies import (
    get_create_payment_use_case,
    get_get_payment_use_case,
    verify_api_key,
)
from services.api.schemas import (
    PaymentAcceptedResponse,
    PaymentCreateRequest,
    PaymentResponse,
)

router = APIRouter(
    prefix="/api/v1",
    tags=["payments"],
    dependencies=[Depends(verify_api_key)],
)

IdempotencyKey = Annotated[
    str,
    Header(
        alias="Idempotency-Key",
        description="Unique client key protecting against duplicate payments.",
    ),
]


def _normalize_idempotency_key(raw_value: str) -> str:
    normalized = raw_value.strip()
    if not 1 <= len(normalized) <= 255:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=[
                {
                    "type": "value_error",
                    "loc": ["header", "Idempotency-Key"],
                    "msg": (
                        "Idempotency-Key must contain between 1 and 255 "
                        "characters after trimming"
                    ),
                }
            ],
        )
    return normalized


@router.post(
    "/payments",
    status_code=status.HTTP_202_ACCEPTED,
    response_model=PaymentAcceptedResponse,
    summary="Create a payment",
    responses={
        401: {"description": "Missing or invalid API key"},
        409: {"description": "Idempotency-Key was reused with a different payload"},
    },
)
async def create_payment_endpoint(
    payload: PaymentCreateRequest,
    response: Response,
    idempotency_key: IdempotencyKey,
    use_case: Annotated[CreatePaymentUseCase, Depends(get_create_payment_use_case)],
) -> PaymentAcceptedResponse:
    normalized_key = _normalize_idempotency_key(idempotency_key)
    command = payload.to_command(idempotency_key=normalized_key)
    payment = await use_case.execute(command)
    response.headers["Location"] = f"/api/v1/payments/{payment.id}"
    return PaymentAcceptedResponse.from_payment(payment)


@router.get(
    "/payments/{payment_id}",
    response_model=PaymentResponse,
    summary="Get payment details",
    responses={
        401: {"description": "Missing or invalid API key"},
        404: {"description": "Payment not found"},
        422: {"description": "Invalid payment id"},
    },
)
async def get_payment_endpoint(
    payment_id: UUID,
    use_case: Annotated[GetPaymentUseCase, Depends(get_get_payment_use_case)],
) -> PaymentResponse:
    payment = await use_case.execute(payment_id)
    return PaymentResponse.from_payment(payment)
