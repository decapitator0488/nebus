from __future__ import annotations

from datetime import UTC, datetime
from uuid import UUID

import pytest
from common_model.enums import PaymentStatus
from common_model.events import PaymentCreatedEvent
from common_tools.logging import event_id_var, payment_id_var
from faststream.exceptions import RejectMessage
from payments.application.errors import PaymentNotFoundError
from payments.application.use_cases.process_payment import ProcessPaymentResult

from services.consumer.handler import PaymentEventHandler

PAYMENT_ID = UUID("11111111-1111-1111-1111-111111111111")
EVENT_ID = UUID("22222222-2222-2222-2222-222222222222")
EVENT = PaymentCreatedEvent(
    event_id=EVENT_ID,
    payment_id=PAYMENT_ID,
    occurred_at=datetime(2026, 1, 1, tzinfo=UTC),
)


class FakeProcessUseCase:
    def __init__(self, *, error: Exception | None = None) -> None:
        self.error = error
        self.calls: list[tuple[PaymentCreatedEvent, int]] = []

    async def execute(
        self, event: PaymentCreatedEvent, *, attempt: int = 1
    ) -> ProcessPaymentResult:
        self.calls.append((event, attempt))
        if self.error is not None:
            raise self.error
        return ProcessPaymentResult(
            payment_id=event.payment_id,
            status=PaymentStatus.SUCCEEDED,
            processed_now=True,
            notified=True,
        )


async def test_handler_delegates_to_use_case_and_cleans_log_context() -> None:
    use_case = FakeProcessUseCase()
    handler = PaymentEventHandler(use_case)  # type: ignore[arg-type]

    result = await handler.handle(EVENT, attempt=2)

    assert result.notified is True
    assert use_case.calls == [(EVENT, 2)]
    assert payment_id_var.get() is None
    assert event_id_var.get() is None


async def test_missing_payment_is_converted_to_reject_message() -> None:
    use_case = FakeProcessUseCase(error=PaymentNotFoundError(PAYMENT_ID))
    handler = PaymentEventHandler(use_case)  # type: ignore[arg-type]

    with pytest.raises(RejectMessage):
        await handler.handle(EVENT)
    assert payment_id_var.get() is None
    assert event_id_var.get() is None


async def test_infrastructure_errors_propagate_for_retry() -> None:
    use_case = FakeProcessUseCase(error=RuntimeError("webhook failed"))
    handler = PaymentEventHandler(use_case)  # type: ignore[arg-type]

    with pytest.raises(RuntimeError, match="webhook failed"):
        await handler.handle(EVENT)
