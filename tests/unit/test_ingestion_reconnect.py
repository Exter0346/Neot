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


def test_backoff_stays_at_its_maximum_after_any_number_of_failures() -> None:
    policy = BackoffPolicy(jitter_fraction=0.0)
    assert [policy.delay(attempt, random_unit=0.5) for attempt in (1023, 1024, 10**6)] == [60.0] * 3
    assert BackoffPolicy(0.0, 60.0).delay(1024, random_unit=0.5) == 0.0


@pytest.mark.asyncio
async def test_a_long_outage_does_not_end_the_reconnect_loop() -> None:
    now_ns, failures = 0, 0

    async def operation() -> None:
        raise OSError("unreachable")

    async def sleep(delay: float) -> None:
        nonlocal now_ns
        now_ns += int(delay * 1_000_000_000)

    def count(_error: Exception, attempt: int, _delay: float) -> None:
        nonlocal failures
        failures = attempt

    await run_with_reconnect(
        operation,
        stop_requested=lambda: failures == 1_100,
        policy=BackoffPolicy(jitter_fraction=0.0),
        sleep=sleep,
        on_failure=count,
        monotonic_ns=lambda: now_ns,
    )
    assert failures == 1_100 and now_ns > 17 * 3_600 * 1_000_000_000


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


@pytest.mark.asyncio
async def test_backoff_restarts_only_after_a_healthy_connection() -> None:
    second = 1_000_000_000
    # Seconds each connection stays up; the reset threshold is 60 seconds.
    lifetimes = iter([0, 5, 59, 60, 0, 86_400, 0])
    now_ns = 0
    delays: list[float] = []
    attempts: list[int] = []

    async def operation() -> None:
        nonlocal now_ns
        now_ns += next(lifetimes) * second
        raise ConnectionError("dropped")

    async def sleep(delay: float) -> None:
        nonlocal now_ns
        now_ns += int(delay * second)  # waiting is not connection time
        delays.append(delay)

    await run_with_reconnect(
        operation,
        stop_requested=lambda: len(delays) == 7,
        policy=BackoffPolicy(1.0, 60.0, 2.0, 0.0, reset_after_seconds=60.0),
        sleep=sleep,
        on_failure=lambda _error, attempt, _delay: attempts.append(attempt),
        monotonic_ns=lambda: now_ns,
    )
    assert delays == [1.0, 2.0, 4.0, 1.0, 2.0, 1.0, 2.0]
    assert attempts == [1, 2, 3, 1, 2, 1, 2]


@pytest.mark.parametrize("seconds", [0.0, -1.0, float("nan")])
def test_reset_threshold_must_be_positive(seconds: float) -> None:
    with pytest.raises(ValueError, match="reset_after_seconds"):
        BackoffPolicy(reset_after_seconds=seconds)
