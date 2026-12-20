from datetime import datetime
from decimal import Decimal
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict

from common_model.enums import Currency, PaymentStatus


class WebhookPayload(BaseModel):
    """JSON body of the webhook notification sent to the client."""

    model_config = ConfigDict(extra="forbid")

    event_id: UUID
    event_type: Literal["payment.succeeded", "payment.failed"]
    payment_id: UUID
    status: PaymentStatus
    amount: Decimal
    currency: Currency
    description: str
    metadata: dict[str, Any]
    created_at: datetime
    processed_at: datetime | None
