from __future__ import annotations

import asyncio
import random

from common_model.enums import PaymentStatus

from payments.domain.entities import Payment


class EmulatedPaymentGateway:
    """Emulates an external payment gateway.

    Sleeps for a random delay in the configured range and returns
    ``succeeded`` with the configured probability, otherwise ``failed``.
    A ``failed`` result is a business outcome, not an infrastructure error.
    """

    def __init__(
        self,
        *,
        min_delay_seconds: float = 2.0,
        max_delay_seconds: float = 5.0,
        success_rate: float = 0.9,
        rng: random.Random | None = None,
    ) -> None:
        if min_delay_seconds < 0 or max_delay_seconds < min_delay_seconds:
            raise ValueError("invalid emulated gateway delay range")
        if not 0.0 <= success_rate <= 1.0:
            raise ValueError("success_rate must be between 0 and 1")
        self._min_delay_seconds = min_delay_seconds
        self._max_delay_seconds = max_delay_seconds
        self._success_rate = success_rate
        self._rng = rng or random.Random()

    async def process(self, payment: Payment) -> PaymentStatus:
        del payment
        delay = self._rng.uniform(self._min_delay_seconds, self._max_delay_seconds)
        if delay > 0:
            await asyncio.sleep(delay)
        if self._rng.random() < self._success_rate:
            return PaymentStatus.SUCCEEDED
        return PaymentStatus.FAILED
