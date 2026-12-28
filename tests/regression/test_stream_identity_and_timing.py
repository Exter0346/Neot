"""Regression coverage for corrected stream identity and timing semantics."""

import json
from dataclasses import replace

import pytest
from tests.integration.test_knowledge_time_and_storage import SECOND, intent, wire

from neot.data.contracts import Channel, ContractError, TimeBasis
from neot.features.availability import AvailabilityTracker
from neot.ingestion.binance import BinanceEventAdapter, BinancePayloadError, ChannelStaleness
from neot.labels.executable_utility import (
    ExecutableLabelSpec,
    Instrument,
    ObservationPrefix,
    build_executable_labels,
)
from neot.simulation.replay import ReplayEngine


def quote():
    return BinanceEventAdapter().parse(wire("book_ticker"), received_ns=SECOND)[0]


def alternate(row):
    return replace(
        row,
        event_id="independent",
        source_order=99,
        provenance=replace(row.provenance, remote_path="independent/path", raw_row_index=99),
    )


def test_tracker_independent_paths_do_not_overwrite():
    first = quote()
    other = replace(
        alternate(first),
        channel_available=False,
        channel_ready=False,
        channel_age_ms=None,
        payload=None,
    )
    tracker = AvailabilityTracker()
    assert tracker.observe(first).ready
    assert not tracker.observe(other).ready
    assert tracker.status(first, as_of_ns=SECOND, stale_after_ms=0).ready


def test_replay_rejects_ambiguous_quote_source():
    first = quote()
    with pytest.raises(ContractError, match="ambiguous"):
        ReplayEngine().run([first, alternate(first)], [], utc_day_ids=[0])


def test_labels_reject_ambiguous_quote_source():
    first = quote()
    with pytest.raises(ContractError, match="ambiguous"):
        build_executable_labels(
            [
                first,
                alternate(first),
                replace(
                    BinanceEventAdapter().parse(
                        wire("book_ticker", milliseconds=2000), received_ns=2 * SECOND
                    )[0],
                    source_order=2,
                    source_sequence=11,
                ),
            ],
            observation=ObservationPrefix(SECOND),
            instrument=Instrument("binance", first.market_type, "BTCUSDT"),
            spec=ExecutableLabelSpec(horizon_ns=SECOND),
        )


def test_replay_rejects_incompatible_quote_mark_clock():
    first = quote()
    mark = next(
        row
        for row in BinanceEventAdapter().parse(wire("mark"), received_ns=SECOND)
        if row.channel is Channel.MARK_PRICE
    )
    mark = replace(
        mark, provenance=replace(mark.provenance, time_basis=TimeBasis.HISTORICAL_EVENT_TIME)
    )
    with pytest.raises(ContractError, match="time bases"):
        ReplayEngine().run([first, mark], [intent("entry", SECOND)], utc_day_ids=[0])


def test_adapter_independent_quote_paths_are_isolated():
    adapter = BinanceEventAdapter()
    raw = json.loads(wire("book_ticker"))
    first = adapter.parse(json.dumps(raw), received_ns=SECOND)[0]
    raw["stream"] = "independent/bookTicker"
    second = adapter.parse(json.dumps(raw), received_ns=SECOND)[0]
    assert first.event_id != second.event_id
    assert second.channel_ready
    with pytest.raises(BinancePayloadError, match="duplicate"):
        adapter.parse(json.dumps(raw), received_ns=SECOND)
    assert second.provenance.remote_path == "independent/bookTicker"


def test_adapter_independent_depth_path_cannot_reuse_snapshot():
    adapter = BinanceEventAdapter()
    adapter.parse(wire("depth"), received_ns=SECOND)
    raw = {
        "stream": "independent/depth",
        "data": {
            "e": "depthUpdate",
            "E": 2000,
            "s": "BTCUSDT",
            "U": 101,
            "u": 101,
            "pu": 100,
            "b": [["99", "4"]],
            "a": [],
        },
    }
    result = adapter.parse(json.dumps(raw), received_ns=2 * SECOND)[0]
    assert result.reset_required and not result.channel_ready


def test_stale_detection_cannot_precede_template_knowledge():
    from neot.ingestion.rest import stale_event_from

    first = replace(quote(), receive_time_ns=3 * SECOND, channel_age_ms=2_000)
    with pytest.raises(ContractError, match="knowledge"):
        stale_event_from(first, observed_at_ns=2 * SECOND, source_order=99, reason="stale")


def test_independent_adapter_source_paths_have_distinct_ids():
    raw = json.loads(wire("book_ticker"))
    first = BinanceEventAdapter().parse(json.dumps(raw), received_ns=SECOND)[0]
    raw["stream"] = "independent/bookTicker"
    other = BinanceEventAdapter().parse(json.dumps(raw), received_ns=SECOND)[0]
    assert first.event_id != other.event_id
    assert first.provenance.raw_row_index == other.provenance.raw_row_index


def test_staleness_independent_path_cannot_refresh_primary():
    first = quote()
    other = alternate(first)
    scanner = ChannelStaleness({Channel.BOOK_TICKER: SECOND})
    scanner.observe(first, monotonic_ns=0)
    scanner.observe(other, monotonic_ns=SECOND)
    assert scanner.due(monotonic_ns=SECOND + 1) == (first,)
    assert scanner.due(monotonic_ns=2 * SECOND + 1) == (other,)
