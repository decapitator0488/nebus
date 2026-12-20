from __future__ import annotations

from copy import deepcopy

from common_model.enums import Currency, PaymentStatus

from payments.application.ports import OutboxEvent
from payments.domain.entities import Payment
from payments.infrastructure.persistence.models import OutboxModel, PaymentModel


def payment_to_domain(model: PaymentModel) -> Payment:
    return Payment(
        id=model.id,
        idempotency_key=model.idempotency_key,
        request_hash=model.request_hash,
        amount=model.amount,
        currency=Currency(model.currency),
        description=model.description,
        metadata=deepcopy(model.metadata_),
        status=PaymentStatus(model.status),
        webhook_url=model.webhook_url,
        created_at=model.created_at,
        processed_at=model.processed_at,
        notified_at=model.notified_at,
    )


def payment_to_model(payment: Payment) -> PaymentModel:
    return PaymentModel(
        id=payment.id,
        idempotency_key=payment.idempotency_key,
        request_hash=payment.request_hash,
        amount=payment.amount,
        currency=payment.currency.value,
        description=payment.description,
        metadata_=deepcopy(payment.metadata),
        status=payment.status.value,
        webhook_url=payment.webhook_url,
        created_at=payment.created_at,
        processed_at=payment.processed_at,
        notified_at=payment.notified_at,
    )


def outbox_to_domain(model: OutboxModel) -> OutboxEvent:
    return OutboxEvent(
        id=model.id,
        payment_id=model.payment_id,
        event_type=model.event_type,
        payload=deepcopy(model.payload),
        created_at=model.created_at,
        published_at=model.published_at,
    )
