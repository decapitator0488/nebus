from __future__ import annotations

import logging

from common_model.events import PaymentCreatedEvent
from common_tools.logging import event_id_var, payment_id_var
from faststream.exceptions import RejectMessage
from payments.application.errors import PaymentNotFoundError
from payments.application.use_cases.process_payment import (
    ProcessPaymentResult,
    ProcessPaymentUseCase,
)

logger = logging.getLogger(__name__)


class PaymentEventHandler:
    """Delivery adapter between RabbitMQ and ``ProcessPaymentUseCase``.

    Missing payments are non-retryable and are rejected straight to the DLQ.
    All other errors propagate to ``RetryMiddleware``.
    """

    def __init__(self, use_case: ProcessPaymentUseCase) -> None:
        self._use_case = use_case

    async def handle(
        self, event: PaymentCreatedEvent, *, attempt: int = 1
    ) -> ProcessPaymentResult:
        payment_token = payment_id_var.set(str(event.payment_id))
        event_token = event_id_var.set(str(event.event_id))
        try:
            try:
                return await self._use_case.execute(event, attempt=attempt)
            except PaymentNotFoundError as exc:
                logger.error(
                    "payment referenced by event does not exist; rejecting to DLQ",
                    extra={"payment_id": str(event.payment_id)},
                )
                raise RejectMessage() from exc
        finally:
            event_id_var.reset(event_token)
            payment_id_var.reset(payment_token)
