from __future__ import annotations

import asyncio
import random

import pytest
from common_model.enums import PaymentStatus
from payments.infrastructure.gateway.emulated import EmulatedPaymentGateway


class FixedRng(random.Random):
    def __init__(self, *, delay: float, roll: float) -> None:
        super().__init__(0)
        self._delay = delay
        self._roll = roll
        self.uniform_calls: list[tuple[float, float]] = []
        self.random_calls = 0

    def uniform(self, a: float, b: float) -> float:
        self.uniform_calls.append((a, b))
        return self._delay

    def random(self) -> float:  # type: ignore[override]
        self.random_calls += 1
        return self._roll


@pytest.mark.parametrize(
    ("roll", "expected"),
    [
        (0.0, PaymentStatus.SUCCEEDED),
        (0.89, PaymentStatus.SUCCEEDED),
        (0.9, PaymentStatus.FAILED),
        (0.99, PaymentStatus.FAILED),
    ],
)
async def test_gateway_outcome_follows_success_rate(
    roll: float, expected: PaymentStatus
) -> None:
    rng = FixedRng(delay=0.0, roll=roll)
    gateway = EmulatedPaymentGateway(
        min_delay_seconds=2.0,
        max_delay_seconds=5.0,
        success_rate=0.9,
        rng=rng,
    )

    result = await gateway.process(payment=None)  # type: ignore[arg-type]

    assert result is expected
    assert rng.uniform_calls == [(2.0, 5.0)]
    assert rng.random_calls == 1


async def test_gateway_sleeps_configured_delay(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    slept: list[float] = []

    async def fake_sleep(seconds: float) -> None:
        slept.append(seconds)

    monkeypatch.setattr(asyncio, "sleep", fake_sleep)
    rng = FixedRng(delay=3.25, roll=0.1)
    gateway = EmulatedPaymentGateway(
        min_delay_seconds=2.0,
        max_delay_seconds=5.0,
        success_rate=0.9,
        rng=rng,
    )

    result = await gateway.process(payment=None)  # type: ignore[arg-type]

    assert slept == [3.25]
    assert result is PaymentStatus.SUCCEEDED


def test_gateway_validates_settings() -> None:
    with pytest.raises(ValueError):
        EmulatedPaymentGateway(min_delay_seconds=5, max_delay_seconds=2)
    with pytest.raises(ValueError):
        EmulatedPaymentGateway(min_delay_seconds=-1, max_delay_seconds=2)
    with pytest.raises(ValueError):
        EmulatedPaymentGateway(success_rate=1.5)


async def test_gateway_full_success_and_full_failure() -> None:
    always_ok = EmulatedPaymentGateway(
        min_delay_seconds=0,
        max_delay_seconds=0,
        success_rate=1.0,
        rng=FixedRng(delay=0.0, roll=0.999),
    )
    always_fail = EmulatedPaymentGateway(
        min_delay_seconds=0,
        max_delay_seconds=0,
        success_rate=0.0,
        rng=FixedRng(delay=0.0, roll=0.0),
    )
    assert await always_ok.process(None) is PaymentStatus.SUCCEEDED  # type: ignore[arg-type]
    assert await always_fail.process(None) is PaymentStatus.FAILED  # type: ignore[arg-type]
