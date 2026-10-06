from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from pathlib import Path

import pytest

from neot.data.contracts import SCHEMA_VERSION, CausalEvent, Channel
from neot.ingestion.binance import (
    BinanceEventAdapter,
    BinancePayloadError,
    BinanceWebSocketClient,
)

FIXTURES = Path(__file__).parents[1] / "fixtures" / "synthetic" / "binance"


def fixture(name: str) -> str:
    return (FIXTURES / f"{name}.json").read_text(encoding="utf-8")


class Sink:
    def __init__(self) -> None:
        self.events: list[CausalEvent] = []

    async def emit(self, event: CausalEvent) -> None:
        self.events.append(event)


class FakeWebSocket:
    def __init__(self, frames: list[str]) -> None:
        self.frames = iter(frames)
        self.sent: list[str] = []
        self.closed = False

    def __aiter__(self) -> AsyncIterator[str | bytes]:
        return self

    async def __anext__(self) -> str:
        try:
            return next(self.frames)
        except StopIteration as error:
            raise StopAsyncIteration from error

    async def send(self, payload: str) -> None:
        self.sent.append(payload)

    async def close(self) -> None:
        self.closed = True


class FakeConnector:
    def __init__(self, connection: FakeWebSocket) -> None:
        self.connection = connection
        self.urls: list[str] = []

    async def __call__(self, url: str) -> FakeWebSocket:
        self.urls.append(url)
        return self.connection


class BlockingWebSocket:
    def __init__(self) -> None:
        self.sent: list[str] = []
        self.closed = False
        self.started = asyncio.Event()
        self.release = asyncio.Event()

    def __aiter__(self) -> AsyncIterator[str | bytes]:
        return self

    async def __anext__(self) -> str:
        self.started.set()
        await self.release.wait()
        raise StopAsyncIteration

    async def send(self, payload: str) -> None:
        self.sent.append(payload)

    async def close(self) -> None:
        self.closed = True
        self.release.set()


def test_all_required_fake_frames_map_to_stage63_contract() -> None:
    adapter = BinanceEventAdapter()
    expected = {
        "ticker": (Channel.MARKET_STATE,),
        "mark": (Channel.MARK_PRICE, Channel.INDEX_PRICE, Channel.FUNDING),
        "book_ticker": (Channel.BOOK_TICKER,),
        "agg_trade": (Channel.TRADE,),
        "depth": (Channel.BOOK_SNAPSHOT,),
        "force_order": (Channel.LIQUIDATION,),
    }
    for name, channels in expected.items():
        events = adapter.parse(fixture(name), received_ns=1_100_000_000)
        assert tuple(event.channel for event in events) == channels
        assert all(event.schema_version == SCHEMA_VERSION for event in events)
        assert all(event.exchange == "binance" for event in events)
        assert all(event.canonical_symbol == "BTCUSDT" for event in events)
        assert all(event.channel_available for event in events)


def test_malformed_and_unknown_payloads_fail_closed() -> None:
    adapter = BinanceEventAdapter()
    with pytest.raises(BinancePayloadError, match="valid UTF-8 JSON"):
        adapter.parse("{", received_ns=1)
    with pytest.raises(BinancePayloadError, match="unsupported or missing"):
        adapter.parse('{"e":"mystery","s":"BTCUSDT"}', received_ns=1)
    crossed = json.dumps(
        {
            "e": "bookTicker",
            "E": 1,
            "s": "BTCUSDT",
            "b": "101",
            "B": "1",
            "a": "100",
            "A": "1",
        }
    )
    with pytest.raises(BinancePayloadError, match="bid below ask"):
        adapter.parse(crossed, received_ns=1)


def test_duplicate_and_late_frames_fail_closed() -> None:
    adapter = BinanceEventAdapter()
    raw = fixture("ticker")
    adapter.parse(raw, received_ns=1_100_000_000)
    with pytest.raises(BinancePayloadError, match="duplicate"):
        adapter.parse(raw, received_ns=1_100_000_001)
    late = raw.replace('"E":1000', '"E":999').replace('"c":"100.5"', '"c":"100.4"')
    with pytest.raises(BinancePayloadError, match="late event"):
        adapter.parse(late, received_ns=1_100_000_002)


def test_depth_requires_snapshot_and_stays_unavailable_after_gap() -> None:
    adapter = BinanceEventAdapter()
    delta = {
        "e": "depthUpdate",
        "E": 1001,
        "s": "BTCUSDT",
        "U": 101,
        "u": 101,
        "pu": 100,
        "b": [["99", "4"]],
        "a": [],
    }
    missing = adapter.parse(json.dumps(delta), received_ns=1_100_000_000)
    assert len(missing) == 1
    assert not missing[0].channel_available
    assert missing[0].reset_required
    assert any("missing_snapshot" in note for note in missing[0].quality.notes)
    assert adapter.parse(json.dumps(delta), received_ns=1_100_000_001) == ()

    # Explicit bootstrap: both channels belong to the same named wire stream.
    snapshot = adapter.parse(fixture("depth"), received_ns=1_100_000_002)
    delta = {"stream": snapshot[0].provenance.remote_path, "data": delta}
    assert snapshot[0].channel is Channel.BOOK_SNAPSHOT
    valid = adapter.parse(json.dumps(delta), received_ns=1_100_000_003)
    assert len(valid) == 1 and valid[0].channel is Channel.BOOK_DELTA

    gap = {"stream": delta["stream"], "data": dict(delta["data"], E=1002, U=103, u=103, pu=102)}
    failed = adapter.parse(json.dumps(gap), received_ns=1_100_000_004)
    assert len(failed) == 1 and failed[0].reset_required
    next_delta = {
        "stream": delta["stream"],
        "data": dict(delta["data"], E=1003, U=104, u=104, pu=103),
    }
    assert adapter.parse(json.dumps(next_delta), received_ns=1_100_000_005) == ()


@pytest.mark.asyncio
async def test_client_uses_fake_websocket_and_drops_malformed_frames() -> None:
    socket = FakeWebSocket(["not-json", fixture("ticker")])
    connector = FakeConnector(socket)
    sink = Sink()
    client = BinanceWebSocketClient(
        streams=("!ticker@arr",),
        sink=sink,
        connector=connector,
        clock_ns=lambda: 1_100_000_000,
    )
    with pytest.raises(ConnectionError, match="closed unexpectedly"):
        await client._consume_once()
    assert socket.closed
    assert json.loads(socket.sent[0]) == {
        "id": 1,
        "method": "SUBSCRIBE",
        "params": ["!ticker@arr"],
    }
    assert client.malformed_count == 1
    assert client.event_count == 1
    assert len(sink.events) == 1


@pytest.mark.asyncio
async def test_stale_marker_is_explicit_and_emitted_once() -> None:
    sink = Sink()
    client = BinanceWebSocketClient(
        streams=("!ticker@arr",),
        sink=sink,
        connector=FakeConnector(FakeWebSocket([])),
        clock_ns=lambda: 20_000_000_000,
        monotonic_ns=lambda: 20_000_000_000,
        stale_after_seconds={Channel.MARKET_STATE: 1.0},
    )
    event = client.adapter.parse(fixture("ticker"), received_ns=1_100_000_000)[0]
    client._staleness.observe(event, monotonic_ns=1_000_000_000)
    stale = await client.check_stale_once()
    assert len(stale) == 1
    assert stale[0].channel is Channel.MARKET_STATE
    assert not stale[0].channel_available
    assert stale[0].payload is None
    assert not stale[0].gap_before and not stale[0].reset_required
    assert await client.check_stale_once() == ()


@pytest.mark.asyncio
async def test_stop_gracefully_closes_active_connection() -> None:
    socket = BlockingWebSocket()
    sink = Sink()
    client = BinanceWebSocketClient(
        streams=("btcusdt@aggTrade",),
        sink=sink,
        connector=FakeConnector(socket),
        stale_scan_seconds=60.0,
    )
    task = asyncio.create_task(client.run())
    await socket.started.wait()
    await client.stop()
    await task
    assert socket.closed


def test_client_rejects_credentials_and_duplicate_streams() -> None:
    sink = Sink()
    with pytest.raises(ValueError, match="unauthenticated WSS"):
        BinanceWebSocketClient(
            streams=("!ticker@arr",),
            sink=sink,
            url="wss://user:secret@example.test/ws",
        )
    with pytest.raises(ValueError, match="unique"):
        BinanceWebSocketClient(
            streams=("btcusdt@aggtrade", "btcusdt@aggtrade"),
            sink=sink,
        )
    with pytest.raises(ValueError, match="named public"):
        BinanceWebSocketClient(streams=("private-listen-key",), sink=sink)
