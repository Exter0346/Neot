from __future__ import annotations

import asyncio

import pytest

from neot.ingestion.reconnect import BackoffPolicy, run_with_reconnect


def test_backoff_is_bounded_and_validated() -> None:
    policy = BackoffPolicy(1.0, 5.0, 2.0, 0.25)
    assert policy.delay(0, random_unit=0.0) == pytest.approx(0.75)
    assert policy.delay(2, random_unit=0.5) == pytest.approx(4.0)
    assert policy.delay(99, random_unit=1.0) == pytest.approx(5.0)
    with pytest.raises(ValueError):
        policy.delay(-1, random_unit=0.5)
    with pytest.raises(ValueError):
        BackoffPolicy(multiplier=0.5)


@pytest.mark.asyncio
async def test_reconnect_retries_with_injected_sleep_and_observer() -> None:
    attempts = 0
    delays: list[float] = []
    failures: list[tuple[int, float]] = []
    stopped = False

    async def operation() -> None:
        nonlocal attempts, stopped
        attempts += 1
        if attempts < 3:
            raise ConnectionError("temporary")
        stopped = True

    async def sleep(delay: float) -> None:
        delays.append(delay)

    await run_with_reconnect(
        operation,
        stop_requested=lambda: stopped,
        policy=BackoffPolicy(1.0, 10.0, 2.0, 0.0),
        sleep=sleep,
        random_value=lambda: 0.5,
        on_failure=lambda _error, attempt, delay: failures.append((attempt, delay)),
    )
    assert attempts == 3
    assert delays == [1.0, 2.0]
    assert failures == [(1, 1.0), (2, 2.0)]


@pytest.mark.asyncio
async def test_reconnect_never_swallows_cancellation() -> None:
    async def operation() -> None:
        raise asyncio.CancelledError

    with pytest.raises(asyncio.CancelledError):
        await run_with_reconnect(operation, stop_requested=lambda: False)
