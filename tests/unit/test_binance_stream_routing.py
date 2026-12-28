"""Client behaviour over the split Binance routes, with fake connections only."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator

import pytest

from neot.data.contracts import CausalEvent, Channel
from neot.features.availability import AvailabilityTracker
from neot.ingestion.binance import BinanceWebSocketClient
from neot.ingestion.reconnect import BackoffPolicy

PUBLIC = "wss://fstream.binance.com/public/stream"
MARKET = "wss://fstream.binance.com/market/stream"
NOW_MS = 1_700_000_000_000


class Sink:
    def __init__(self) -> None:
        self.events: list[CausalEvent] = []

    async def emit(self, event: CausalEvent) -> None:
        self.events.append(event)


class ScriptedSocket:
    """Deliver the given frames, then drop the connection or stay open until closed."""

    def __init__(self, frames: list[str], *, drops: bool = False) -> None:
        self.frames = list(frames)
        self.drops = drops
        self.sent: list[str] = []
        self.idle = asyncio.Event()
        self.released = asyncio.Event()

    def __aiter__(self) -> AsyncIterator[str | bytes]:
        return self

    async def __anext__(self) -> str:
        if self.frames:
            return self.frames.pop(0)
        self.idle.set()
        if not self.drops:
            await self.released.wait()
        raise StopAsyncIteration

    async def send(self, payload: str) -> None:
        self.sent.append(payload)

    async def close(self) -> None:
        self.released.set()


class RoutingConnector:
    def __init__(self, sockets: dict[str, list[ScriptedSocket]]) -> None:
        self.sockets = {url: list(queue) for url, queue in sockets.items()}
        self.urls: list[str] = []

    async def __call__(self, url: str) -> ScriptedSocket:
        self.urls.append(url)
        return self.sockets[url].pop(0)


def frame(stream: str, **data: object) -> str:
    return json.dumps({"stream": stream, "data": {"s": "BTCUSDT", "st": 1, **data}})


def trade(trade_id: int, event_ms: int = NOW_MS) -> str:
    fields = {"a": trade_id, "p": "100.0", "q": "1", "T": event_ms, "m": False}
    return frame("btcusdt@aggTrade", e="aggTrade", E=event_ms, **fields)


def quote(update_id: int, event_ms: int = NOW_MS) -> str:
    fields = {"u": update_id, "b": "99.9", "B": "1", "a": "100.1", "A": "1", "T": event_ms}
    return frame("btcusdt@bookTicker", e="bookTicker", E=event_ms, **fields)


def depth(
    stream: str,
    ids: tuple[int, int, int],
    event_ms: int = NOW_MS,
    bids: tuple[tuple[str, str], ...] = (("99", "1"),),
) -> str:
    previous, first, final = ids
    fields = {"pu": previous, "U": first, "u": final, "T": event_ms, "b": bids, "a": [("101", "1")]}
    return frame(stream, e="depthUpdate", E=event_ms, **fields)


async def no_wait(_seconds: float) -> None:
    await asyncio.sleep(0)


async def run_until_idle(client: BinanceWebSocketClient, *sockets: ScriptedSocket) -> None:
    task = asyncio.create_task(client.run())
    try:
        async with asyncio.timeout(5):
            for socket in sockets:
                await socket.idle.wait()
            await client.stop()
            await task
    finally:
        task.cancel()


@pytest.mark.asyncio
async def test_each_stream_is_subscribed_on_its_documented_route() -> None:
    public = ScriptedSocket(['{"result":null,"id":1}', quote(1)])
    market = ScriptedSocket(['{"result":null,"id":1}', trade(1)])
    connector = RoutingConnector({PUBLIC: [public], MARKET: [market]})
    sink = Sink()
    client = BinanceWebSocketClient(
        streams=(
            "btcusdt@aggTrade",
            "btcusdt@bookTicker",
            "btcusdt@depth",
            "btcusdt@depth20@500ms",
            "btcusdt@markPrice@1s",
            "!markPrice@arr@1s",
            "btcusdt@ticker",
            "!ticker@arr",
            "!forceOrder@arr",
        ),
        sink=sink,
        connector=connector,
        clock_ns=lambda: NOW_MS * 1_000_000,
    )
    await run_until_idle(client, public, market)
    assert sorted(connector.urls) == [MARKET, PUBLIC]
    assert json.loads(public.sent[0])["params"] == [
        "btcusdt@bookTicker",
        "btcusdt@depth",
        "btcusdt@depth20@500ms",
    ]
    assert json.loads(market.sent[0])["params"] == [
        "btcusdt@aggTrade",
        "btcusdt@markPrice@1s",
        "!markPrice@arr@1s",
        "btcusdt@ticker",
        "!ticker@arr",
        "!forceOrder@arr",
    ]
    assert {event.channel for event in sink.events} == {Channel.BOOK_TICKER, Channel.TRADE}
    assert len({event.source_order for event in sink.events}) == 2
    assert client.malformed_count == client.reconnect_count == 0


@pytest.mark.asyncio
async def test_one_route_opens_one_connection_and_keeps_a_custom_host() -> None:
    socket = ScriptedSocket([])
    connector = RoutingConnector({"wss://example.test/public/stream": [socket]})
    client = BinanceWebSocketClient(
        streams=("btcusdt@bookTicker", "ethusdt@bookTicker"),
        sink=Sink(),
        connector=connector,
        url="wss://example.test/",
    )
    await run_until_idle(client, socket)
    assert connector.urls == ["wss://example.test/public/stream"]


@pytest.mark.asyncio
async def test_a_dropped_route_reconnects_without_interrupting_the_other() -> None:
    market_first = ScriptedSocket([trade(1)], drops=True)
    market_second = ScriptedSocket([trade(2, NOW_MS + 1)])
    public = ScriptedSocket([quote(1)])
    connector = RoutingConnector({PUBLIC: [public], MARKET: [market_first, market_second]})
    sink = Sink()
    client = BinanceWebSocketClient(
        streams=("btcusdt@aggTrade", "btcusdt@bookTicker"),
        sink=sink,
        connector=connector,
        clock_ns=lambda: NOW_MS * 1_000_000,
        sleep=no_wait,
        backoff=BackoffPolicy(0.0, 0.0),
    )
    await run_until_idle(client, public, market_second)
    assert client.reconnect_count == 1
    assert connector.urls.count(PUBLIC) == 1 and connector.urls.count(MARKET) == 2
    assert market_second.sent == market_first.sent
    trades = [event.source_sequence for event in sink.events if event.channel is Channel.TRADE]
    assert trades == [1, 2]


@pytest.mark.asyncio
async def test_stop_closes_a_connection_that_is_still_opening() -> None:
    opening, proceed = asyncio.Event(), asyncio.Event()
    socket = ScriptedSocket([])

    async def connector(_url: str) -> ScriptedSocket:
        opening.set()
        await proceed.wait()
        return socket

    client = BinanceWebSocketClient(streams=("btcusdt@aggTrade",), sink=Sink(), connector=connector)
    task = asyncio.create_task(client.run())
    async with asyncio.timeout(5):
        await opening.wait()
        await client.stop()
        proceed.set()
        await task
    assert socket.released.is_set() and socket.sent == []


@pytest.mark.asyncio
async def test_malformed_frames_do_not_drop_the_connection() -> None:
    bad = json.loads(trade(1))
    bad["data"]["q"] = 10**400
    market = ScriptedSocket([json.dumps(bad), "[" * 100_000, trade(2)])
    connector = RoutingConnector({MARKET: [market]})
    sink = Sink()
    client = BinanceWebSocketClient(
        streams=("btcusdt@aggTrade",),
        sink=sink,
        connector=connector,
        clock_ns=lambda: NOW_MS * 1_000_000,
    )
    await run_until_idle(client, market)
    assert (client.malformed_count, client.reconnect_count) == (2, 0)
    assert [event.source_sequence for event in sink.events] == [2]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "reply",
    [
        '{"code":2,"msg":"Invalid request: unknown stream"}',
        '{"error":{"code":2,"msg":"Invalid request: unknown stream"},"id":1}',
    ],
)
async def test_a_refused_subscription_is_reported_and_retried(reply: str) -> None:
    refused, accepted = ScriptedSocket([reply, trade(1)]), ScriptedSocket([trade(2)])
    sink = Sink()
    client = BinanceWebSocketClient(
        streams=("btcusdt@aggTrade",),
        sink=sink,
        connector=RoutingConnector({MARKET: [refused, accepted]}),
        clock_ns=lambda: NOW_MS * 1_000_000,
        sleep=no_wait,
        backoff=BackoffPolicy(0.0, 0.0),
    )
    await run_until_idle(client, accepted)
    assert refused.released.is_set()
    assert (client.subscription_error_count, client.reconnect_count) == (1, 1)
    assert "unknown stream" in client.last_subscription_error
    assert client.malformed_count == 0
    assert [event.source_sequence for event in sink.events] == [2]


class FailingSink(Sink):
    """Refuse the next *failures* events."""

    failures = 0

    async def emit(self, event: CausalEvent) -> None:
        if self.failures:
            self.failures -= 1
            raise OSError("sink is down")
        await super().emit(event)


@pytest.mark.asyncio
async def test_a_failing_sink_delays_stale_markers_but_never_ends_detection() -> None:
    second = 1_000_000_000
    now_ns = 0
    sink = FailingSink()
    market = ScriptedSocket([trade(1)])
    public = ScriptedSocket([quote(1)])
    client = BinanceWebSocketClient(
        streams=("btcusdt@aggTrade", "btcusdt@bookTicker"),
        sink=sink,
        connector=RoutingConnector({MARKET: [market], PUBLIC: [public]}),
        clock_ns=lambda: NOW_MS * 1_000_000 + now_ns,
        monotonic_ns=lambda: now_ns,
        sleep=no_wait,
        stale_after_seconds={Channel.TRADE: 5.0, Channel.BOOK_TICKER: 5.0},
    )
    task = asyncio.create_task(client.run())
    async with asyncio.timeout(5):
        await market.idle.wait()
        await public.idle.wait()
        sink.failures = 3
        now_ns = 10 * second
        while len(sink.events) < 4:
            await asyncio.sleep(0)
        await client.stop()
        await task
    assert client.sink_error_count == 3 and client.reconnect_count == 0
    markers = [event for event in sink.events if not event.channel_available]
    assert {event.channel for event in markers} == {Channel.TRADE, Channel.BOOK_TICKER}
    assert len(markers) == 2


@pytest.mark.asyncio
async def test_a_failing_sink_on_the_reader_path_is_counted_and_reconnects() -> None:
    sink = FailingSink()
    sink.failures = 1
    first, second = ScriptedSocket([trade(1)]), ScriptedSocket([trade(2)])
    client = BinanceWebSocketClient(
        streams=("btcusdt@aggTrade",),
        sink=sink,
        connector=RoutingConnector({MARKET: [first, second]}),
        clock_ns=lambda: NOW_MS * 1_000_000,
        sleep=no_wait,
        backoff=BackoffPolicy(0.0, 0.0),
    )
    await run_until_idle(client, second)
    assert (client.sink_error_count, client.reconnect_count) == (1, 1)
    assert [event.source_sequence for event in sink.events] == [2]


@pytest.mark.asyncio
async def test_an_unexpected_error_in_stale_detection_ends_the_client() -> None:
    market = ScriptedSocket([])

    async def broken_sleep(_seconds: float) -> None:
        raise RuntimeError("no timer")

    client = BinanceWebSocketClient(
        streams=("btcusdt@aggTrade",),
        sink=Sink(),
        connector=RoutingConnector({MARKET: [market]}),
        sleep=broken_sleep,
    )
    async with asyncio.timeout(5):
        with pytest.raises(RuntimeError, match="no timer"):
            await client.run()


@pytest.mark.asyncio
async def test_stop_interrupts_a_pending_reconnect_delay() -> None:
    waiting = asyncio.Event()

    async def sleep(seconds: float) -> None:
        if seconds == 60.0:
            waiting.set()
        await asyncio.Event().wait()  # never elapses

    async def connector(_url: str) -> ScriptedSocket:
        raise OSError("refused")

    client = BinanceWebSocketClient(
        streams=("btcusdt@aggTrade",),
        sink=Sink(),
        connector=connector,
        sleep=sleep,
        backoff=BackoffPolicy(60.0, 60.0, jitter_fraction=0.0),
    )
    task = asyncio.create_task(client.run())
    async with asyncio.timeout(5):
        await waiting.wait()
        await client.stop()
        await task
    assert client.reconnect_count == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("skew_ms", [-5_000, -1_000, 0, 5_000])
async def test_local_clock_skew_does_not_break_ingestion(skew_ms: int) -> None:
    public = ScriptedSocket(
        [
            depth("btcusdt@depth@500ms", (100, 120, 150)),
            depth("btcusdt@depth20@500ms", (100, 120, 150)),
            quote(150),
            depth("btcusdt@depth@500ms", (150, 170, 200), NOW_MS + 500),
            depth("btcusdt@depth20@500ms", (150, 170, 200), NOW_MS + 500),
        ]
    )
    market = ScriptedSocket([trade(1), trade(2, NOW_MS + 100)])
    now_ns = (NOW_MS + 600 + skew_ms) * 1_000_000
    monotonic_ns = 0
    sink = Sink()
    client = BinanceWebSocketClient(
        streams=(
            "btcusdt@aggTrade",
            "btcusdt@bookTicker",
            "btcusdt@depth@500ms",
            "btcusdt@depth20@500ms",
        ),
        sink=sink,
        connector=RoutingConnector({PUBLIC: [public], MARKET: [market]}),
        clock_ns=lambda: now_ns,
        monotonic_ns=lambda: monotonic_ns,
        stale_after_seconds={Channel.BOOK_SNAPSHOT: 1.0, Channel.TRADE: 1.0},
    )
    await run_until_idle(client, public, market)
    assert client.malformed_count == client.reconnect_count == 0

    resets = [event for event in sink.events if event.reset_required]
    assert len(resets) == 1
    assert resets[0].quality.notes == ("binance_depth_missing_snapshot",)
    received = [event.channel for event in sink.events if event.channel_available]
    assert received.count(Channel.BOOK_SNAPSHOT) == received.count(Channel.TRADE) == 2

    now_ns += 2_000_000_000
    monotonic_ns += 2_000_000_000
    stale = await client.check_stale_once()
    assert {event.channel for event in stale} == {Channel.BOOK_SNAPSHOT, Channel.TRADE}

    tracker = AvailabilityTracker()
    for event in sink.events:
        assert event.receive_time_ns is not None
        assert event.knowledge_time_ns == max(event.exchange_event_time_ns, event.receive_time_ns)
        delay_ms = max(0, event.receive_time_ns - event.exchange_event_time_ns) / 1_000_000
        assert event.channel_age_ms == (delay_ms if event.channel_available else None)
        tracker.observe(event)  # raises unless knowledge order is causal within the stream


@pytest.mark.asyncio
async def test_stale_scan_survives_a_local_clock_that_is_set_back() -> None:
    received_ns = NOW_MS * 1_000_000
    second = 1_000_000_000
    elapsed_ns, clock_shift_ns = 0, 0
    scans = asyncio.Event()

    async def sleep(_seconds: float) -> None:
        nonlocal elapsed_ns
        elapsed_ns += second
        if elapsed_ns >= 60 * second:
            scans.set()
        await asyncio.sleep(0)

    market = ScriptedSocket([trade(1)])
    sink = Sink()
    client = BinanceWebSocketClient(
        streams=("btcusdt@aggTrade",),
        sink=sink,
        connector=RoutingConnector({MARKET: [market]}),
        clock_ns=lambda: received_ns + clock_shift_ns + elapsed_ns,
        monotonic_ns=lambda: elapsed_ns,
        sleep=sleep,
        stale_after_seconds={Channel.TRADE: 5.0},
    )
    task = asyncio.create_task(client.run())
    async with asyncio.timeout(5):
        await market.idle.wait()
        clock_shift_ns = -15 * second
        await scans.wait()
        await client.stop()
        await task
    # The marker waits until the local clock passes the receive time of the last trade again.
    assert [event.channel_available for event in sink.events] == [True, False]
    assert sink.events[1].quality.notes == ("trade_stale",)
    assert sink.events[1].knowledge_time_ns >= sink.events[0].knowledge_time_ns
    assert client.rejected_marker_count > 0


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["malformed levels", "contract violation"])
async def test_a_rejected_first_depth_frame_does_not_suppress_the_reset_marker(
    failure: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    from neot.data.contracts import ContractError
    from neot.ingestion import binance

    build_marker = binance.stale_event_from
    failures = 1 if failure == "contract violation" else 0

    def fail_once(*args: object, **kwargs: object) -> CausalEvent:
        nonlocal failures
        if failures:
            failures -= 1
            raise ContractError("rejected marker")
        return build_marker(*args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(binance, "stale_event_from", fail_once)
    levels = (("bad", "1"),) if failure == "malformed levels" else (("99", "1"),)
    socket = ScriptedSocket(
        [
            depth("btcusdt@depth", (100, 120, 150), bids=levels),
            depth("btcusdt@depth", (150, 170, 200), NOW_MS + 250),
            depth("btcusdt@depth", (200, 220, 250), NOW_MS + 500),
        ]
    )
    sink = Sink()
    client = BinanceWebSocketClient(
        streams=("btcusdt@depth",),
        sink=sink,
        connector=RoutingConnector({PUBLIC: [socket]}),
        clock_ns=lambda: (NOW_MS + 600) * 1_000_000,
    )
    await run_until_idle(client, socket)
    assert client.malformed_count == 1 and client.reconnect_count == 0
    assert len(sink.events) == 1
    assert sink.events[0].reset_required and sink.events[0].gap_before
    assert sink.events[0].exchange_event_time_ns == (NOW_MS + 250) * 1_000_000


@pytest.mark.asyncio
async def test_a_daily_disconnect_reconnects_without_the_accumulated_delay() -> None:
    monotonic_ns = 0
    delays: list[float] = []

    class TimedSocket(ScriptedSocket):
        def __init__(self, lifetime_seconds: int, *, drops: bool = True) -> None:
            super().__init__([], drops=drops)
            self.lifetime_seconds = lifetime_seconds

        async def __anext__(self) -> str:
            nonlocal monotonic_ns
            monotonic_ns += self.lifetime_seconds * 1_000_000_000
            return await super().__anext__()

    async def sleep(seconds: float) -> None:
        if seconds != 1_000.0:
            delays.append(seconds)
        await asyncio.sleep(0)

    day = 24 * 3600
    last = TimedSocket(0, drops=False)
    sockets = [TimedSocket(seconds) for seconds in (0, 0, 0, day, day, 0)]
    client = BinanceWebSocketClient(
        streams=("btcusdt@aggTrade",),
        sink=Sink(),
        connector=RoutingConnector({MARKET: [*sockets, last]}),
        monotonic_ns=lambda: monotonic_ns,
        sleep=sleep,
        stale_scan_seconds=1_000.0,
        backoff=BackoffPolicy(1.0, 60.0, 2.0, 0.0),
    )
    await run_until_idle(client, last)
    assert delays == [1.0, 2.0, 4.0, 1.0, 1.0, 2.0]
    assert client.reconnect_count == 6
