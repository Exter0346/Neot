"""Production API integration for the explicit publication-time contract."""

from __future__ import annotations

import json
import os
import subprocess
from dataclasses import replace
from pathlib import Path

import pytest

from neot.data.acquisition.catalog import ArtifactDescriptor, SealedRangeGuard
from neot.data.acquisition.content_store import ContentAddressedStore
from neot.data.cache_identity import (
    ArtifactFingerprint,
    CacheIntegrityError,
    CacheTransaction,
    build_cache_identity,
)
from neot.data.canonical_events import sort_causal
from neot.data.causal_l2 import OrderBookReconstructor, reconstruct_l2
from neot.data.causal_panel import PanelContract, PanelStream, SymbolStreams, build_causal_panel
from neot.data.contracts import CausalEvent, Channel, ContractError, TimeBasis
from neot.features.availability import AvailabilityTracker
from neot.ingestion.binance import BinanceEventAdapter
from neot.ingestion.rest import stale_event_from
from neot.labels.executable_utility import (
    ExecutableLabelSpec,
    Instrument,
    LabelContractError,
    ObservationPrefix,
    build_executable_labels,
)
from neot.simulation.replay import (
    ExecutionPolicy,
    ReplayContractError,
    ReplayEngine,
    Side,
    Signal,
    SignalAction,
)

SECOND = 1_000_000_000
FIXTURES = Path(__file__).parents[1] / "fixtures" / "synthetic" / "binance"


def wire(name, *, milliseconds=1000):
    value = json.loads((FIXTURES / f"{name}.json").read_text())
    data = value["data"]
    for item in data if isinstance(data, list) else [data]:
        item["E"] = milliseconds
    return json.dumps(value)


def intent(name, timestamp, action=SignalAction.ENTER):
    from neot.data.contracts import MarketType

    return Signal(
        name,
        timestamp,
        "binance",
        MarketType.PERPETUAL,
        "BTCUSDT",
        action,
        Side.LONG if action is SignalAction.ENTER else None,
    )


def pair(flow=(), l2=()):
    return {
        "BTCUSDT": SymbolStreams(
            PanelStream.seal(family="flow", symbol="BTCUSDT", events=flow),
            PanelStream.seal(family="l2", symbol="BTCUSDT", events=l2),
        )
    }


def observed_contract(*, start=0, end=4 * SECOND, interval=SECOND, stale=5 * SECOND):
    return PanelContract(
        "observed_test",
        ("BTCUSDT",),
        start,
        end,
        interval,
        stale,
        time_basis=TimeBasis.OBSERVED_TIME,
    )


def test_real_binance_mark_index_quote_availability_and_replay():
    adapter = BinanceEventAdapter()
    bundle = adapter.parse(wire("mark"), received_ns=SECOND)
    quote = adapter.parse(wire("book_ticker"), received_ns=SECOND)[0]
    mark = next(row for row in bundle if row.channel is Channel.MARK_PRICE)
    index = next(row for row in bundle if row.channel is Channel.INDEX_PRICE)
    assert mark.payload == {"mark_price": 100.1}
    assert index.payload == {"index_price": 100.0}
    tracker = AvailabilityTracker()
    for row in (*bundle, quote):
        assert row.provenance.time_basis is TimeBasis.OBSERVED_TIME
        assert tracker.observe(row).ready
        assert CausalEvent.from_mapping(row.to_dict()) == row
    assert ReplayEngine().run([mark, quote], [intent("valid", SECOND)], utc_day_ids=[0]).trades
    for missing in ([index, quote], [mark, index]):
        result = ReplayEngine().run(missing, [intent("missing", SECOND)], utc_day_ids=[0])
        assert result.signals[0].status.value == "DATA_NOT_READY"


@pytest.mark.parametrize("delayed_channel", [Channel.MARK_PRICE, Channel.BOOK_TICKER])
def test_delayed_market_state_changes_future_but_not_past_signals(delayed_channel):
    adapter = BinanceEventAdapter()
    received = 3 * SECOND
    quote = adapter.parse(
        wire("book_ticker"),
        received_ns=received if delayed_channel is Channel.BOOK_TICKER else SECOND,
    )[0]
    mark = next(
        row
        for row in adapter.parse(
            wire("mark"), received_ns=received if delayed_channel is Channel.MARK_PRICE else SECOND
        )
        if row.channel is Channel.MARK_PRICE
    )
    signals = [intent("past", 2 * SECOND), intent("future", 3 * SECOND)]
    result = ReplayEngine().run([quote, mark], signals, utc_day_ids=[0])
    assert result.signals[0].status.value == "DATA_NOT_READY"
    assert result.signals[1].status.value == "EXECUTED"


def test_delayed_trade_and_snapshot_preserve_actual_panel_prefix_and_future_effect():
    adapter = BinanceEventAdapter()
    old = adapter.parse(wire("depth", milliseconds=0), received_ns=0)[0]
    future_book = adapter.parse(wire("depth"), received_ns=3 * SECOND)[0]
    future_trade = adapter.parse(wire("agg_trade"), received_ns=3 * SECOND)[0]
    contract = observed_contract()
    before = build_causal_panel(contract, pair(l2=(old,)))
    after = build_causal_panel(contract, pair(flow=(future_trade,), l2=(old, future_book)))
    assert before.rows[:2] == after.rows[:2]
    assert after.rows[3].features["flow_trade_count"] == 1
    assert after.rows[3].features["l2_age_ms"] == 3000
    assert future_trade.exchange_event_time_ns == SECOND
    assert future_trade.knowledge_time_ns == 3 * SECOND


def test_real_adapter_common_book_stream_bootstrap_and_delayed_delta():
    adapter = BinanceEventAdapter()
    initial = adapter.parse(wire("depth", milliseconds=0), received_ns=0)[0]
    raw = {
        "stream": initial.provenance.remote_path,
        "data": {
            "e": "depthUpdate",
            "E": 1000,
            "s": "BTCUSDT",
            "U": 101,
            "u": 101,
            "pu": 100,
            "b": [["99", "4"]],
            "a": [],
        },
    }
    delayed = adapter.parse(json.dumps(raw), received_ns=3 * SECOND)[0]
    assert delayed.provenance.remote_path == initial.provenance.remote_path
    incremental = OrderBookReconstructor()
    assert incremental.observe(initial).ready
    assert incremental.observe(delayed) == reconstruct_l2([initial, delayed])[-1]
    contract = observed_contract()
    before = build_causal_panel(contract, pair(l2=(initial,)))
    after = build_causal_panel(contract, pair(l2=(initial, delayed)))
    assert after.rows[:2] == before.rows[:2]
    assert after.rows[3].features["l2_top_bid_quantity"] == 4


def test_age_survives_adapter_tracker_book_panel_replay_and_labels():
    adapter = BinanceEventAdapter()
    at = SECOND + 100_000_000
    book = adapter.parse(wire("depth"), received_ns=at)[0]
    quote = adapter.parse(wire("book_ticker"), received_ns=at)[0]
    mark = next(
        row
        for row in adapter.parse(wire("mark"), received_ns=at)
        if row.channel is Channel.MARK_PRICE
    )
    tracker = AvailabilityTracker()
    assert tracker.observe(book).age_ms == 100
    decision = SECOND + 200_000_000
    assert tracker.status(book, as_of_ns=decision, stale_after_ms=200).age_ms == 200
    observation = reconstruct_l2([book])[0]
    assert observation.age_ms == 100 and observation.knowledge_time_ns == at
    contract = observed_contract(
        start=SECOND, end=SECOND + 300_000_000, interval=100_000_000, stale=200_000_000
    )
    panel = build_causal_panel(contract, pair(l2=(book,)))
    assert panel.rows[0].features["l2_available"] is False  # exact publication boundary
    assert panel.rows[1].features["l2_age_ms"] == 200
    assert panel.rows[2].features["l2_available"] is False
    execution = ExecutionPolicy(max_quote_age_ns=200_000_000, max_mark_age_ns=200_000_000)
    assert (
        ReplayEngine(execution=execution)
        .run([quote, mark], [intent("equal", decision)], utc_day_ids=[0])
        .trades
    )
    assert (
        ReplayEngine(execution=execution)
        .run([quote, mark], [intent("stale", decision + 1)], utc_day_ids=[0])
        .signals[0]
        .status.value
        == "DATA_NOT_READY"
    )
    future_wire = json.loads(wire("book_ticker", milliseconds=2000))
    future_wire["data"]["u"] = 11
    future = adapter.parse(json.dumps(future_wire), received_ns=2 * SECOND + 100_000_000)[0]
    # The entry quote is 1.0 s old by elapsed time and 1.1 s old with its declared age.
    labels = build_executable_labels(
        [quote, future],
        observation=ObservationPrefix(decision),
        instrument=Instrument("binance", quote.market_type, "BTCUSDT"),
        spec=ExecutableLabelSpec(horizon_ns=SECOND),
        execution=replace(execution, max_quote_age_ns=1_100_000_000),
    )
    assert labels.entry_quote.timestamp_ns == at
    with pytest.raises(LabelContractError, match="stale"):
        build_executable_labels(
            [quote, future],
            observation=ObservationPrefix(decision),
            instrument=Instrument("binance", quote.market_type, "BTCUSDT"),
            spec=ExecutableLabelSpec(horizon_ns=SECOND),
            execution=replace(execution, max_quote_age_ns=1_099_999_999),
        )


def test_post_entry_stale_knowledge_remains_invalid_run():
    adapter = BinanceEventAdapter()
    quote = adapter.parse(wire("book_ticker"), received_ns=SECOND)[0]
    mark = next(
        row
        for row in adapter.parse(wire("mark"), received_ns=SECOND)
        if row.channel is Channel.MARK_PRICE
    )
    stale = stale_event_from(
        quote, observed_at_ns=2 * SECOND, source_order=9 * SECOND, reason="stale"
    )
    with pytest.raises(ReplayContractError, match="POST_ENTRY_ACCOUNTING_GAP"):
        ReplayEngine().run([quote, mark, stale], [intent("enter", SECOND)], utc_day_ids=[0])


def test_observed_zero_flow_is_distinct_from_missing_panel_cell():
    adapter = BinanceEventAdapter()
    buy = adapter.parse(wire("agg_trade"), received_ns=SECOND)[0]
    sell_wire = json.loads(wire("agg_trade", milliseconds=1100))
    sell_wire["data"].update(a=43, m=True)
    sell = adapter.parse(json.dumps(sell_wire), received_ns=SECOND + 100_000_000)[0]
    panel = build_causal_panel(observed_contract(), pair(flow=(buy, sell)))
    assert panel.rows[0].features["flow_signed_quantity"] is None
    assert panel.rows[0].features["flow_available"] is False
    assert panel.rows[1].features["flow_signed_quantity"] == 0
    assert panel.rows[1].features["flow_ready"] is True


def test_explicit_clocks_reject_missing_receive_mixed_basis_and_legacy_artifact():
    observed = BinanceEventAdapter().parse(wire("book_ticker"), received_ns=3 * SECOND)[0]
    with pytest.raises(ContractError, match="receive"):
        replace(observed, receive_time_ns=None)
    historical = replace(
        observed,
        provenance=replace(observed.provenance, time_basis=TimeBasis.HISTORICAL_EVENT_TIME),
    )
    assert historical.knowledge_time_ns == SECOND
    assert observed.knowledge_time_ns == 3 * SECOND
    with pytest.raises(ContractError, match="time bases"):
        sort_causal([historical, replace(observed, source_order=99, event_id="other")])
    legacy = observed.to_dict()
    legacy["schema_version"] = "neot_causal_market/v1"
    with pytest.raises(ContractError, match="schema_version"):
        CausalEvent.from_mapping(legacy)
    with pytest.raises(ContractError, match="time_basis"):
        missing = observed.to_dict()
        del missing["provenance"]["time_basis"]
        CausalEvent.from_mapping(missing)


def _junction(link, target):
    if os.name == "nt":
        command = (
            "New-Item -ItemType Junction -Path '"
            + str(link).replace("'", "''")
            + "' -Target '"
            + str(target).replace("'", "''")
            + "' | Out-Null"
        )
        result = subprocess.run(
            ["powershell", "-NoProfile", "-Command", command], capture_output=True, text=True
        )
        assert result.returncode == 0, result.stderr
    else:
        link.symlink_to(target, target_is_directory=True)


def test_cache_and_acquisition_reject_existing_junction_escape_inside_test_root(tmp_path):
    reference = ArtifactFingerprint("input", "0" * 64, 0)
    identity = build_cache_identity(
        contract="test",
        schema_version="v2",
        source_artifacts=[reference],
        implementation_artifacts=[reference],
        config={},
    )
    transaction = CacheTransaction(tmp_path / "cache", identity)
    outside = tmp_path / "outside"
    outside.mkdir()
    _junction(transaction.work_path / "linked", outside)
    with pytest.raises(CacheIntegrityError, match="root"):
        transaction.output_path("linked/file.bin")
    store = ContentAddressedStore(tmp_path / "store", guard=SealedRangeGuard())
    store.initialize()
    _junction(store.quarantine_root / "linked", outside)
    artifact = ArtifactDescriptor("linked", "v1", "file.bin", "https://example.invalid/file")
    with pytest.raises(ValueError, match="root"):
        store.quarantine_path(artifact)
    assert not list(outside.iterdir())


def test_unready_delta_masks_panel_until_complete_snapshot():
    adapter = BinanceEventAdapter()
    initial = adapter.parse(wire("depth", milliseconds=0), received_ns=0)[0]
    raw = {
        "stream": initial.provenance.remote_path,
        "data": {
            "e": "depthUpdate",
            "E": 1000,
            "s": "BTCUSDT",
            "U": 101,
            "u": 101,
            "pu": 100,
            "b": [["99", "4"]],
            "a": [],
        },
    }
    unready = replace(adapter.parse(json.dumps(raw), received_ns=SECOND)[0], channel_ready=False)
    raw["data"].update(E=2000, U=102, u=102, pu=101)
    arbitrary = adapter.parse(json.dumps(raw), received_ns=2 * SECOND)[0]
    restore_wire = json.loads(wire("depth", milliseconds=3000))
    restore_wire["data"]["lastUpdateId"] = 103
    restored = adapter.parse(json.dumps(restore_wire), received_ns=3 * SECOND)[0]
    panel = build_causal_panel(
        observed_contract(), pair(l2=(initial, unready, arbitrary, restored))
    )
    assert panel.rows[0].features["l2_ready"] is True
    for row in panel.rows[1:3]:
        assert row.features["l2_ready"] is False
        assert row.features["l2_available"] is False
        assert row.features["l2_best_bid"] is None
        assert row.features["l2_top_bid_quantity"] is None
    assert panel.rows[3].features["l2_ready"] is True
    assert panel.rows[3].features["l2_best_bid"] == 99


def test_same_public_stream_symbols_remain_independent():
    adapter = BinanceEventAdapter()
    btc_wire = json.loads(wire("book_ticker"))
    btc_wire["stream"] = "!bookTicker"
    btc = adapter.parse(json.dumps(btc_wire), received_ns=SECOND)[0]
    eth_wire = json.loads(json.dumps(btc_wire))
    eth_wire["data"].update(s="ETHUSDT", b="199", a="201")
    eth = adapter.parse(json.dumps(eth_wire), received_ns=SECOND)[0]
    tracker = AvailabilityTracker()
    assert tracker.observe(btc).ready and tracker.observe(eth).ready
    stale = stale_event_from(btc, observed_at_ns=2 * SECOND, source_order=99, reason="stale")
    assert not tracker.observe(stale).ready
    assert tracker.status(eth, as_of_ns=2 * SECOND, stale_after_ms=1000).ready
    marks = []
    for symbol, price in [("BTCUSDT", "100"), ("ETHUSDT", "200")]:
        raw = json.loads(wire("mark"))
        raw["stream"] = "!markPrice@arr"
        raw["data"][0].update(s=symbol, p=price, i=price)
        marks.extend(adapter.parse(json.dumps(raw), received_ns=SECOND))
    eth_signal = replace(intent("eth", 2 * SECOND), canonical_symbol="ETHUSDT")
    result = ReplayEngine().run([btc, eth, stale, *marks], [eth_signal], utc_day_ids=[0])
    assert result.signals[0].status.value == "EXECUTED"
    assert result.trades[0].canonical_symbol == "ETHUSDT"
