"""Sequence rules for partial-depth, diff-depth, and all-market frames."""

from __future__ import annotations

import json

import pytest

from neot.data.canonical_events import causal_order_key
from neot.data.causal_l2 import OrderBookReconstructor, reconstruct_l2
from neot.data.contracts import CausalEvent, Channel
from neot.features.availability import AvailabilityTracker
from neot.ingestion.binance import BinanceEventAdapter, BinancePayloadError

DIFF = "btcusdt@depth@500ms"
MILLISECOND = 1_000_000


def parse(
    adapter: BinanceEventAdapter,
    event_ms: int,
    stream: str = DIFF,
    *,
    received_ms: int | None = None,
    **data: object,
) -> tuple[CausalEvent, ...]:
    raw = json.dumps({"stream": stream, "data": {"E": event_ms, "s": "BTCUSDT", **data}})
    received_ms = event_ms if received_ms is None else received_ms
    return adapter.parse(raw, received_ns=received_ms * MILLISECOND)


def snapshot(
    adapter: BinanceEventAdapter, event_ms: int, last: int, *, received_ms: int | None = None
) -> tuple[CausalEvent, ...]:
    sides = {"bids": [["99", "1"], ["98", "1"]], "asks": [["101", "1"]]}
    return parse(adapter, event_ms, received_ms=received_ms, lastUpdateId=last, **sides)


def update(
    adapter: BinanceEventAdapter,
    event_ms: int,
    previous: int,
    first: int,
    final: int,
    *,
    stream: str = DIFF,
    bids: object = (("99", "5"),),
    asks: object = (),
    received_ms: int | None = None,
) -> tuple[CausalEvent, ...]:
    fields = {"e": "depthUpdate", "pu": previous, "U": first, "u": final, "b": bids, "a": asks}
    return parse(adapter, event_ms, stream, received_ms=received_ms, **fields)


def test_non_contiguous_update_ids_continue_the_book_through_pu() -> None:
    adapter = BinanceEventAdapter()
    book = OrderBookReconstructor()
    assert book.observe(snapshot(adapter, 1000, 100)[0]).ready
    # The first delta starts before lastUpdateId; ids inside a USD-M chain always skip values.
    for event_ms, previous, first, final in [(1500, 90, 95, 130), (2000, 130, 171, 190)]:
        (event,) = update(adapter, event_ms, previous, first, final)
        assert event.channel is Channel.BOOK_DELTA and event.channel_ready
        observation = book.observe(event)
        assert observation.ready and observation.sequence_verified
    assert observation.bids is not None and observation.bids[0].quantity == 5


def test_deltas_already_contained_in_the_snapshot_are_skipped() -> None:
    adapter = BinanceEventAdapter()
    snapshot(adapter, 1000, 100)
    assert update(adapter, 1100, 60, 70, 80) == ()
    assert update(adapter, 1200, 80, 85, 100) == ()
    (event,) = update(adapter, 1300, 100, 110, 120)
    assert event.previous_source_sequence == 100 and event.channel_ready


@pytest.mark.parametrize(
    ("previous", "first", "final", "linked"),
    [
        (90, 95, 130, True),
        (90, 100, 130, True),  # U <= lastUpdateId <= u, with either end exactly on it
        (100, 101, 130, True),  # continues the update that the snapshot ends with
        (90, 101, 130, False),  # starts after the snapshot without continuing it
        (101, 102, 130, False),
        (120, 95, 130, False),  # contradicts itself
    ],
)
def test_the_first_delta_follows_the_documented_bootstrap_rule(
    previous: int, first: int, final: int, linked: bool
) -> None:
    adapter = BinanceEventAdapter()
    snapshot(adapter, 1000, 100)
    (event,) = update(adapter, 1500, previous, first, final)
    assert event.channel_ready is linked and event.reset_required is not linked


def test_a_delta_stamped_before_the_rest_response_continues_its_snapshot() -> None:
    adapter = BinanceEventAdapter()
    # E is when the response was produced and T the last transaction in it. The delta that
    # continues the book was stamped between the two.
    sides = {"bids": [["99", "1"]], "asks": [["101", "1"]]}
    events = list(parse(adapter, 1007, received_ms=1200, T=1000, lastUpdateId=100, **sides))
    events += update(adapter, 1005, 98, 99, 103, received_ms=1201)
    events += update(adapter, 1105, 103, 104, 110, received_ms=1300)
    # Nobody can have known the response before it was produced.
    assert events[0].exchange_event_time_ns == 1007 * MILLISECOND
    books = reconstruct_l2(events)
    assert [book.reason for book in books] == ["snapshot", "delta", "delta"]
    assert books[-1].sequence_verified


@pytest.mark.parametrize("skew_ms", [-5_000, 0, 5_000])
def test_events_leave_the_adapter_in_causal_order_whatever_the_clock_says(skew_ms: int) -> None:
    adapter = BinanceEventAdapter()
    events: list[CausalEvent] = []
    events += snapshot(adapter, 9000, 100, received_ms=9001 + skew_ms)
    # A gap and the snapshot that repairs it fall into one millisecond of the exchange clock.
    events += update(adapter, 9100, 104, 105, 110, received_ms=9101 + skew_ms)
    events += snapshot(adapter, 9100, 112, received_ms=9150 + skew_ms)
    events += update(adapter, 9098, 109, 111, 113, received_ms=9151 + skew_ms)
    assert [event.channel_available for event in events] == [True, False, True, True]
    book, tracker = OrderBookReconstructor(), AvailabilityTracker()
    states = [(book.observe(event).ready, tracker.observe(event).ready) for event in events]
    assert states == [(True, True), (False, False), (True, True), (True, True)]
    assert sorted(events, key=causal_order_key) == events
    # Only events that the clock would put out of order get another receive time.
    raised = [bool(event.receive_time_ns % MILLISECOND) for event in events]  # type: ignore[operator]
    assert raised == [False, False, skew_ms < 0, skew_ms < 0]


def test_a_clock_that_is_off_by_more_than_the_skew_is_not_corrected() -> None:
    adapter = BinanceEventAdapter(max_clock_skew_ns=2_000 * MILLISECOND)
    snapshot(adapter, 10_000, 100, received_ms=90_000)
    (delta,) = update(adapter, 10_100, 100, 101, 110, received_ms=10_101)
    assert delta.receive_time_ns == 10_101 * MILLISECOND


def test_a_snapshot_older_than_the_stream_is_a_gap_not_a_book() -> None:
    adapter = BinanceEventAdapter()
    snapshot(adapter, 1000, 100)
    (marker,) = update(adapter, 1500, 110, 120, 130)
    assert marker.reset_required and marker.quality.notes == ("binance_depth_sequence_gap",)
    assert update(adapter, 2000, 130, 140, 150) == ()
    snapshot(adapter, 2100, 145)
    assert update(adapter, 2500, 140, 144, 160)[0].channel_ready


def test_only_the_first_delta_may_overlap_the_known_sequence() -> None:
    adapter = BinanceEventAdapter()
    snapshot(adapter, 1000, 100)
    assert update(adapter, 1500, 90, 95, 130)[0].channel_ready
    (marker,) = update(adapter, 2000, 120, 125, 160)
    assert marker.reset_required and marker.quality.notes == ("binance_depth_sequence_gap",)


def test_a_rejected_delta_is_followed_by_a_reset_marker() -> None:
    adapter = BinanceEventAdapter()
    snapshot(adapter, 1000, 100)
    update(adapter, 1500, 100, 110, 120)
    with pytest.raises(BinancePayloadError, match="bid price"):
        update(adapter, 2000, 120, 130, 140, bids=[["bad", "1"]])
    (marker,) = update(adapter, 2500, 140, 150, 160)
    assert marker.reset_required and marker.gap_before


def test_a_rejected_snapshot_does_not_make_the_stream_available() -> None:
    adapter = BinanceEventAdapter()
    snapshot(adapter, 2000, 100)
    assert update(adapter, 2100, 110, 120, 130)[0].reset_required
    with pytest.raises(BinancePayloadError, match="late event"):
        snapshot(adapter, 1000, 200)
    assert update(adapter, 2200, 200, 210, 220) == ()


@pytest.mark.parametrize("suffix", ["depth5", "depth10@100ms", "depth20@500ms"])
def test_partial_depth_replaces_the_book_even_after_a_missed_frame(suffix: str) -> None:
    adapter = BinanceEventAdapter()
    book = OrderBookReconstructor()
    stream = f"btcusdt@{suffix}"
    first = [["99", "1"], ["98", "1"]]
    later = [["97", "2"]]
    asks = [["101", "1"]]
    (event,) = update(adapter, 1000, 90, 95, 100, stream=stream, bids=first, asks=asks)
    assert event.channel is Channel.BOOK_SNAPSHOT and event.quality.snapshot_complete
    assert book.observe(event).ready
    (event,) = update(adapter, 2000, 180, 190, 200, stream=stream, bids=later, asks=asks)
    observation = book.observe(event)
    assert observation.ready and observation.source_sequence == 200
    assert observation.bids is not None
    assert [float(level.price) for level in observation.bids] == [97.0]


@pytest.mark.parametrize("symbol", ["btcu\u017fdt", "BTCUSD\u2466", "BTC-USDT", "", "\uff22TC"])
def test_only_ascii_symbols_are_normalized(symbol: str) -> None:
    raw = {"e": "aggTrade", "E": 1, "s": symbol, "a": 1, "p": "1", "q": "1", "m": True}
    with pytest.raises(BinancePayloadError, match="symbol"):
        BinanceEventAdapter().parse(json.dumps(raw), received_ns=MILLISECOND)


def test_an_all_market_frame_loses_only_its_unsupported_items() -> None:
    adapter = BinanceEventAdapter()

    def item(symbol: str, kind: int = 1) -> dict[str, object]:
        return {
            "e": "24hrTicker",
            "E": 1000,
            "s": symbol,
            "c": "1",
            "P": "0",
            "q": "1",
            "st": kind,
        }

    unsupported = [item("BTCUSDT_270326"), item("BTCUSD_PERP", 2), item("\u5e01\u5b89USDT")]
    frame = {"stream": "!ticker@arr", "data": [*unsupported, item("ETHUSDT")]}
    events = adapter.parse(json.dumps(frame), received_ns=1000 * MILLISECOND)
    assert [event.canonical_symbol for event in events] == ["ETHUSDT"]
    assert adapter.rejected_items == 3
    frame["data"] = unsupported
    with pytest.raises(BinancePayloadError, match="alphanumeric"):
        adapter.parse(json.dumps(frame), received_ns=1000 * MILLISECOND)
