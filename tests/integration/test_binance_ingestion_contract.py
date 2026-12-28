from __future__ import annotations

import json
from pathlib import Path

import pytest

from neot.data.causal_flow import aggregate_flow, reconstruct_flow
from neot.data.causal_l2 import reconstruct_l2
from neot.data.contracts import CausalEvent, Channel
from neot.features.availability import AvailabilityTracker
from neot.ingestion.binance import BinanceEventAdapter, BinancePayloadError
from neot.ingestion.rest import stale_event_from

FIXTURES = Path(__file__).parents[1] / "fixtures" / "synthetic" / "binance"
# Frames recorded from the public endpoints; only the all-market arrays are shortened.
CAPTURED = Path(__file__).parents[1] / "fixtures" / "captured" / "binance"


def fixture(name: str) -> str:
    return (FIXTURES / f"{name}.json").read_text(encoding="utf-8")


def test_live_events_round_trip_contract_and_feed_l2_reconstruction() -> None:
    adapter = BinanceEventAdapter()
    snapshot = adapter.parse(fixture("depth"), received_ns=1_100_000_000)[0]
    restored = CausalEvent.from_mapping(snapshot.to_dict())
    assert restored == snapshot
    observation = reconstruct_l2([restored])[0]
    assert observation.available and observation.ready
    assert observation.best_bid is not None and observation.best_ask is not None


def test_channel_availability_is_independent_between_liquidations_and_ticker() -> None:
    adapter = BinanceEventAdapter()
    tracker = AvailabilityTracker()
    ticker = adapter.parse(fixture("ticker"), received_ns=1_100_000_000)[0]
    liquidation = adapter.parse(fixture("force_order"), received_ns=1_100_000_001)[0]
    market = tracker.observe(ticker)
    liquidations_before = tracker.status(
        liquidation,
        as_of_ns=liquidation.knowledge_time_ns,
        stale_after_ms=10_000,
    )
    assert market.available
    assert not liquidations_before.available
    tracker.observe(liquidation)
    assert tracker.status(
        liquidation,
        as_of_ns=liquidation.knowledge_time_ns,
        stale_after_ms=10_000,
    ).available


def test_stale_marker_invalidates_the_same_stream_identity() -> None:
    adapter = BinanceEventAdapter()
    tracker = AvailabilityTracker()
    ticker = adapter.parse(fixture("ticker"), received_ns=1_100_000_000)[0]
    tracker.observe(ticker)
    stale = stale_event_from(
        ticker,
        observed_at_ns=2_000_000_000,
        source_order=1_000_000,
        reason="market_state_stale",
    )
    status = tracker.observe(stale)
    assert stale.provenance.source_id == ticker.provenance.source_id
    assert stale.exchange_event_time_ns == ticker.exchange_event_time_ns
    assert stale.receive_time_ns == 2_000_000_000
    assert not status.available and not status.reset_required
    recovery_payload = json.loads(fixture("ticker"))
    recovery_payload["data"][0]["E"] = 2001
    recovery_payload["data"][0]["c"] = "101.0"
    recovery = adapter.parse(json.dumps(recovery_payload), received_ns=2_100_000_000)[0]
    assert tracker.observe(recovery).available


def captured(name: str) -> list[str]:
    return (CAPTURED / name).read_text(encoding="utf-8").splitlines()


@pytest.mark.parametrize(
    ("name", "channels"),
    [
        ("agg_trade.json", [Channel.TRADE]),
        ("book_ticker.json", [Channel.BOOK_TICKER]),
        ("mark_price.json", [Channel.MARK_PRICE, Channel.INDEX_PRICE, Channel.FUNDING]),
        ("ticker.json", [Channel.MARKET_STATE]),
        ("force_order.json", [Channel.LIQUIDATION]),
        ("depth_partial.jsonl", [Channel.BOOK_SNAPSHOT]),
    ],
)
def test_captured_frames_map_to_ready_events_of_their_stream(
    name: str, channels: list[Channel]
) -> None:
    raw = captured(name)[0]
    stream, data = json.loads(raw)["stream"], json.loads(raw)["data"]
    received_ns = (data["E"] + 50) * 1_000_000
    events = BinanceEventAdapter().parse(raw, received_ns=received_ns)
    assert [event.channel for event in events] == channels
    for event in events:
        assert event.channel_ready
        assert event.provenance.remote_path == stream
        assert event.exchange_event_time_ns == data["E"] * 1_000_000
        assert event.knowledge_time_ns == received_ns
        assert CausalEvent.from_mapping(event.to_dict()) == event


@pytest.mark.parametrize(
    ("name", "symbols", "rejected"),
    [("mark_price_array.json", ["BTCUSDT", "ETHUSDT"], 3), ("ticker_array.json", ["SPCXUSDT"], 2)],
)
def test_captured_all_market_arrays_keep_supported_symbols(
    name: str, symbols: list[str], rejected: int
) -> None:
    adapter = BinanceEventAdapter()
    events = adapter.parse(captured(name)[0], received_ns=1_798_406_360_000_000_000)
    assert list(dict.fromkeys(event.canonical_symbol for event in events)) == symbols
    assert adapter.rejected_items == rejected


def test_captured_partial_depth_frames_keep_the_book_usable() -> None:
    adapter = BinanceEventAdapter()
    frames = captured("depth_partial.jsonl")
    events = [
        event
        for index, raw in enumerate(frames)
        for event in adapter.parse(raw, received_ns=1_798_406_605_000_000_000 + index)
    ]
    books = reconstruct_l2(events)
    assert [book.reason for book in books] == ["snapshot", "snapshot"]
    for raw, book in zip(frames, books, strict=True):
        data = json.loads(raw)["data"]
        assert book.ready and book.source_sequence == data["u"]
        assert book.bids is not None and book.asks is not None
        assert [float(level.price) for level in book.bids] == [float(p) for p, _ in data["b"]]
        assert [float(level.quantity) for level in book.asks] == [float(q) for _, q in data["a"]]


def test_captured_rest_snapshot_bootstraps_captured_diff_depth() -> None:
    adapter = BinanceEventAdapter()
    before, contained, first, second = captured("depth_diff.jsonl")
    snapshot = json.loads(captured("depth_snapshot.json")[0])
    received_ns = 1_798_406_621_000_000_000
    marker = adapter.parse(before, received_ns=received_ns)
    assert len(marker) == 1 and marker[0].reset_required

    stream = json.loads(first)["stream"]
    wrapped = json.dumps({"stream": stream, "data": {**snapshot, "s": "AMDLUSDT"}})
    events = [*marker, *adapter.parse(wrapped, received_ns=received_ns + 1)]
    assert adapter.parse(contained, received_ns=received_ns + 2) == ()
    events += adapter.parse(first, received_ns=received_ns + 3)
    events += adapter.parse(second, received_ns=received_ns + 4)
    books = reconstruct_l2(events)
    assert [book.reason for book in books] == [
        "explicit_gap_or_unavailable",
        "snapshot",
        "delta",
        "delta",
    ]
    assert books[-1].ready and books[-1].sequence_verified
    assert books[-1].bids is not None
    assert float(books[-1].bids[0].quantity) == 33.43


def test_captured_trade_reaches_flow_with_a_quote_notional() -> None:
    raw = captured("agg_trade.json")[0]
    received_ns = (json.loads(raw)["data"]["E"] + 50) * 1_000_000
    adapter = BinanceEventAdapter()
    (trade,) = adapter.parse(raw, received_ns=received_ns)
    assert trade.provenance.contract_multiplier == 1.0
    # A marker of the stream must not look like a change of the contract.
    stale = stale_event_from(
        trade, observed_at_ns=received_ns + 1, source_order=10**9, reason="trade_stale"
    )
    assert stale.provenance.contract_multiplier == 1.0
    (window,) = aggregate_flow(
        reconstruct_flow([trade]),
        start_ns=received_ns,
        end_ns=received_ns + 1,
        interval_ns=1,
    )
    assert window.total_notional == 4_780.512  # 49797.00 USDT x 0.096 BTC


def test_coin_margined_trades_never_get_the_usd_margined_multiplier() -> None:
    frame = json.loads(captured("agg_trade.json")[0])
    received_ns = (frame["data"]["E"] + 50) * 1_000_000
    for change in ({"st": 2}, {"s": "BTCUSD_PERP"}):
        raw = json.dumps({**frame, "data": {**frame["data"], **change}})
        with pytest.raises(BinancePayloadError):
            BinanceEventAdapter().parse(raw, received_ns=received_ns)
