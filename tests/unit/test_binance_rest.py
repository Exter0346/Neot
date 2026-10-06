from __future__ import annotations

import asyncio
from collections.abc import Mapping

import pytest

from neot.data.contracts import CausalEvent, Channel
from neot.features.availability import OpenInterestWindow
from neot.ingestion.reconnect import BackoffPolicy
from neot.ingestion.rest import (
    BinanceRestClient,
    BinanceRestError,
    OpenInterestPoller,
)


class FakeTransport:
    def __init__(self, responses: list[object]) -> None:
        self.responses = responses
        self.calls: list[tuple[str, Mapping[str, str], float]] = []

    async def get_json(
        self,
        url: str,
        params: Mapping[str, str],
        *,
        timeout_seconds: float,
    ) -> object:
        self.calls.append((url, params, timeout_seconds))
        response = self.responses.pop(0)
        if isinstance(response, Exception):
            raise response
        return response


class Sink:
    def __init__(self) -> None:
        self.events: list[CausalEvent] = []

    async def emit(self, event: CausalEvent) -> None:
        self.events.append(event)


@pytest.mark.asyncio
async def test_rest_is_public_only_and_retry_is_injectable() -> None:
    transport = FakeTransport([OSError("retry"), {"serverTime": 10}])
    delays: list[float] = []

    async def sleep(delay: float) -> None:
        delays.append(delay)

    client = BinanceRestClient(
        transport=transport,
        attempts=2,
        backoff=BackoffPolicy(0.5, 1.0, 2.0, 0.0),
        sleep=sleep,
    )
    assert await client.get_json("/fapi/v1/time") == {"serverTime": 10}
    assert delays == [0.5]
    assert len(transport.calls) == 2
    with pytest.raises(BinanceRestError, match="private or unsupported"):
        await client.get_json("/fapi/v1/order")
    with pytest.raises(BinanceRestError, match="authentication parameter"):
        await client.get_json("/fapi/v1/time", {"signature": "secret"})
    with pytest.raises(BinanceRestError, match="HTTPS"):
        BinanceRestClient(transport=transport, base_url="http://localhost")


@pytest.mark.asyncio
async def test_open_interest_polling_emits_canonical_event_not_silent_zero() -> None:
    transport = FakeTransport([{"symbol": "BTCUSDT", "openInterest": "123.5", "time": 1000}])
    sink = Sink()
    client = BinanceRestClient(transport=transport)
    poller = OpenInterestPoller(
        client,
        sink,
        clock_ns=lambda: 1_100_000_000,
        monotonic_ns=lambda: 5_000_000_000,
    )
    event = await poller.poll_once("btcusdt")
    assert event.channel is Channel.OPEN_INTEREST
    assert event.payload == {"open_interest": 123.5}
    assert event.channel_available and event.channel_ready
    assert sink.events == [event]

    bad = OpenInterestPoller(
        BinanceRestClient(transport=FakeTransport([{"symbol": "BTCUSDT"}])),
        Sink(),
    )
    with pytest.raises(BinanceRestError, match="openInterest must be numeric"):
        await bad.poll_once("BTCUSDT")


@pytest.mark.asyncio
async def test_open_interest_stale_transition_is_channel_local_and_once_only() -> None:
    times = iter([1_000_000_000, 40_000_000_000, 50_000_000_000, 60_000_000_000])
    receipts = iter([1_000_000_000, 60_000_000_000, 61_000_000_000])
    sink = Sink()
    poller = OpenInterestPoller(
        BinanceRestClient(
            transport=FakeTransport([{"symbol": "BTCUSDT", "openInterest": "1", "time": 1000}])
        ),
        sink,
        clock_ns=lambda: next(receipts),
        monotonic_ns=lambda: next(times),
        stale_after_seconds=30.0,
    )
    first = await poller.poll_once("BTCUSDT")
    stale = await poller.emit_stale_if_needed()
    assert len(stale) == 1
    assert stale[0].channel is Channel.OPEN_INTEREST
    assert not stale[0].channel_available
    assert stale[0].payload is None and stale[0].reset_required
    assert await poller.emit_stale_if_needed() == ()
    transport = poller.client.transport
    assert isinstance(transport, FakeTransport)
    transport.responses.append({"symbol": "BTCUSDT", "openInterest": "2", "time": 61000})
    recovered = await poller.poll_once("BTCUSDT")
    assert recovered.quality.snapshot_complete is True
    window = OpenInterestWindow()
    window.observe(first, 1.0)
    window.observe(stale[0], None)
    window.observe(recovered, 2.0)
    assert window.snapshot(as_of_ns=61_000_000_000, stale_after_ms=1).require() == 2.0


@pytest.mark.asyncio
async def test_rest_cancellation_propagates() -> None:
    class CancellingTransport(FakeTransport):
        async def get_json(
            self,
            url: str,
            params: Mapping[str, str],
            *,
            timeout_seconds: float,
        ) -> object:
            raise asyncio.CancelledError

    with pytest.raises(asyncio.CancelledError):
        await BinanceRestClient(transport=CancellingTransport([])).get_json("/fapi/v1/time")
