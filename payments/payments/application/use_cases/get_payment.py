from __future__ import annotations

from uuid import UUID

from payments.application.errors import PaymentNotFoundError
from payments.application.ports import UnitOfWorkFactory
from payments.domain.entities import Payment


class GetPaymentUseCase:
    """Returns a payment by id or raises ``PaymentNotFoundError``."""

    def __init__(self, uow_factory: UnitOfWorkFactory) -> None:
        self._uow_factory = uow_factory

    async def execute(self, payment_id: UUID) -> Payment:
        async with self._uow_factory() as uow:
            payment = await uow.payments.get(payment_id)
        if payment is None:
            raise PaymentNotFoundError(payment_id)
        return payment
