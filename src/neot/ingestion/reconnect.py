"""Deterministic, injectable reconnect primitives."""

from __future__ import annotations

import asyncio
import random
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

AsyncSleep = Callable[[float], Awaitable[None]]
RandomUnit = Callable[[], float]
StopPredicate = Callable[[], bool]
ReconnectOperation = Callable[[], Awaitable[None]]
FailureObserver = Callable[[Exception, int, float], None]


@dataclass(frozen=True, slots=True)
class BackoffPolicy:
    """Bounded exponential backoff with injectable symmetric jitter."""

    initial_seconds: float = 1.0
    maximum_seconds: float = 60.0
    multiplier: float = 2.0
    jitter_fraction: float = 0.2

    def __post_init__(self) -> None:
        if self.initial_seconds < 0:
            raise ValueError("initial_seconds cannot be negative")
        if self.maximum_seconds < self.initial_seconds:
            raise ValueError("maximum_seconds cannot be below initial_seconds")
        if self.multiplier < 1:
            raise ValueError("multiplier must be at least one")
        if not 0 <= self.jitter_fraction <= 1:
            raise ValueError("jitter_fraction must be within [0, 1]")

    def delay(self, attempt: int, *, random_unit: float) -> float:
        if attempt < 0:
            raise ValueError("attempt cannot be negative")
        if not 0 <= random_unit <= 1:
            raise ValueError("random_unit must be within [0, 1]")
        base = min(self.maximum_seconds, self.initial_seconds * self.multiplier**attempt)
        factor = 1 + self.jitter_fraction * (2 * random_unit - 1)
        return min(self.maximum_seconds, max(0.0, base * factor))


async def run_with_reconnect(
    operation: ReconnectOperation,
    *,
    stop_requested: StopPredicate,
    policy: BackoffPolicy | None = None,
    sleep: AsyncSleep = asyncio.sleep,
    random_value: RandomUnit = random.random,
    on_failure: FailureObserver | None = None,
) -> None:
    """Retry ``operation`` until stopped; cancellation always propagates."""

    backoff = policy or BackoffPolicy()
    attempt = 0
    while not stop_requested():
        try:
            await operation()
            if stop_requested():
                return
            error: Exception = ConnectionError("connection closed without shutdown")
        except asyncio.CancelledError:
            raise
        except Exception as caught:
            error = caught
        delay = backoff.delay(attempt, random_unit=random_value())
        attempt += 1
        if on_failure is not None:
            on_failure(error, attempt, delay)
        if stop_requested():
            return
        await sleep(delay)


__all__ = ["AsyncSleep", "BackoffPolicy", "run_with_reconnect"]
