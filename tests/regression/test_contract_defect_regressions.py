"""Behavioral regressions for seven corrected cross-module contract defects."""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path

import pytest

from neot.data.acquisition.catalog import safe_relative_path
from neot.data.cache_identity import ArtifactFingerprint, CacheIntegrityError
from neot.data.canonical_events import build_event
from neot.data.causal_l2 import L2ReconstructionError, OrderBookReconstructor, reconstruct_l2
from neot.data.contracts import Channel, MarketType, Provenance, QualityFlags, TimeBasis
from neot.experiments.lock import ExperimentProtocol, ProtocolError, seal_protocol
from neot.experiments.provenance import FileRole, build_file_manifest
from neot.features.availability import AvailabilityTracker
from neot.ingestion.binance import BinanceEventAdapter
from neot.ingestion.rest import stale_event_from
from neot.simulation.replay import ReplayContractError, ReplayEngine, Side, Signal, SignalAction

SECOND = 1_000_000_000
FIXTURES = Path(__file__).parents[1] / "fixtures" / "synthetic" / "binance"


def event(timestamp: int, channel: Channel, payload: dict, **kwargs):
    return build_event(
        exchange="binance",
        market_type=MarketType.PERPETUAL,
        canonical_symbol="BTCUSDT",
        exchange_symbol="BTCUSDT",
        exchange_event_time_ns=timestamp,
        source_order=timestamp,
        channel=channel,
        provenance=Provenance("synthetic", "v1", "book", "0" * 64, timestamp),
        payload=payload,
        **kwargs,
    )


def snapshot(timestamp=SECOND, sequence=1):
    return event(
        timestamp,
        Channel.BOOK_SNAPSHOT,
        {"bids": [[99, 2]], "asks": [[101, 2]]},
        source_sequence=sequence,
        quality=QualityFlags(snapshot_complete=True),
    )


def delta(timestamp=2 * SECOND, sequence=2, ready=True):
    return event(
        timestamp,
        Channel.BOOK_DELTA,
        {"updates": [["bid", 99, 3]]},
        source_sequence=sequence,
        previous_source_sequence=sequence - 1,
        ready=ready,
    )


def signal(name, timestamp, action=SignalAction.ENTER):
    return Signal(
        name,
        timestamp,
        "binance",
        MarketType.PERPETUAL,
        "BTCUSDT",
        action,
        Side.LONG if action is SignalAction.ENTER else None,
    )


def test_mark_adapter_replay_contract():
    events = BinanceEventAdapter().parse((FIXTURES / "mark.json").read_text(), received_ns=SECOND)
    try:
        result = ReplayEngine().run(events, [], utc_day_ids=[0])
    except ReplayContractError as error:
        pytest.fail(f"Real adapter mark event violates Replay contract: {error}")
    assert result.state == "PASS_ACCOUNTED"


def test_stale_future_knowledge_does_not_change_past_decisions():
    quote = event(
        SECOND, Channel.BOOK_TICKER, {"bid_price": 99, "ask_price": 101}, receive_time_ns=SECOND
    )
    quote = replace(quote, provenance=replace(quote.provenance, time_basis=TimeBasis.OBSERVED_TIME))
    mark = event(SECOND, Channel.MARK_PRICE, {"mark_price": 100}, receive_time_ns=SECOND)
    mark = replace(mark, provenance=replace(mark.provenance, time_basis=TimeBasis.OBSERVED_TIME))
    intents = [
        signal("enter", 2 * SECOND),
        signal("exit", 2 * SECOND + SECOND // 2, SignalAction.EXIT),
    ]
    earlier = ReplayEngine().run([quote, mark], intents, utc_day_ids=[0])
    assert earlier.signals[0].status.value == "EXECUTED"
    stale = stale_event_from(
        quote, observed_at_ns=3 * SECOND, source_order=9 * SECOND, reason="stale"
    )
    later = ReplayEngine().run([quote, mark, stale], intents, utc_day_ids=[0])
    assert later.signals == earlier.signals
    assert later.trades == earlier.trades
    assert stale.exchange_event_time_ns == quote.exchange_event_time_ns
    assert stale.receive_time_ns == 3 * SECOND


def test_delayed_ordinary_quote_is_not_known_before_receive():
    quote = BinanceEventAdapter().parse(
        (FIXTURES / "book_ticker.json").read_text(), received_ns=3 * SECOND
    )[0]
    mark = event(2 * SECOND, Channel.MARK_PRICE, {"mark_price": 100}, receive_time_ns=2 * SECOND)
    mark = replace(mark, provenance=replace(mark.provenance, time_basis=TimeBasis.OBSERVED_TIME))
    result = ReplayEngine().run([quote, mark], [signal("past", 2 * SECOND)], utc_day_ids=[0])
    assert result.signals[0].status.value == "DATA_NOT_READY"


def test_declared_age_is_conserved():
    quote = event(SECOND, Channel.BOOK_TICKER, {"bid_price": 99, "ask_price": 101}, age_ms=100)
    tracker = AvailabilityTracker()
    assert tracker.observe(quote).age_ms == 100
    at_publication = tracker.status(quote, as_of_ns=SECOND, stale_after_ms=100)
    assert at_publication.age_ms == 100
    assert at_publication.ready
    assert not tracker.status(quote, as_of_ns=SECOND, stale_after_ms=99).available
    at_threshold = tracker.status(quote, as_of_ns=SECOND + 50_000_000, stale_after_ms=150)
    assert at_threshold.age_ms == 150
    assert at_threshold.ready
    assert not tracker.status(quote, as_of_ns=SECOND + 50_000_001, stale_after_ms=150).available
    with pytest.raises(ValueError):
        tracker.status(quote, as_of_ns=SECOND - 1, stale_after_ms=150)


def test_unready_delta_requires_snapshot_recovery():
    rows = reconstruct_l2(
        [snapshot(), delta(ready=False), delta(3 * SECOND, 3), snapshot(4 * SECOND, 4)]
    )
    assert rows[0].ready
    assert not rows[1].ready and not rows[1].available and rows[1].reset_required
    assert rows[1].bids is None and rows[1].asks is None
    assert not rows[2].ready
    assert rows[3].ready


@pytest.mark.parametrize("field", ["exchange", "market", "symbol", "source", "revision", "path"])
def test_incremental_book_rejects_other_stream_before_state_mutation(field):
    first = snapshot()
    wrong = delta()
    if field == "exchange":
        wrong = replace(wrong, exchange="another")
    elif field == "market":
        wrong = replace(wrong, market_type=MarketType.SPOT)
    elif field == "symbol":
        wrong = replace(wrong, canonical_symbol="ETHUSDT", exchange_symbol="ETHUSDT")
    else:
        name = {"source": "source_id", "revision": "revision", "path": "remote_path"}[field]
        wrong = replace(wrong, provenance=replace(wrong.provenance, **{name: "another"}))
    book = OrderBookReconstructor()
    book.observe(first)
    with pytest.raises(L2ReconstructionError, match="stream"):
        book.observe(wrong)
    accepted = book.observe(delta())
    assert accepted.ready and accepted.bids[0].quantity == 3


@pytest.mark.parametrize("mutation", ["scalar", "nested_dict", "nested_list", "serialization_view"])
def test_protocol_verification_rejects_nested_in_memory_mutation(tmp_path, mutation):
    code = tmp_path / "implementation.py"
    code.write_text("VALUE = 1\n")
    config = {"cost_bps": 16, "policy": {"one_position": True}, "features": ["flow", "l2"]}
    protocol = ExperimentProtocol(
        "regression", (), build_file_manifest(tmp_path, {FileRole.CODE: [code]}), config
    )
    locked = seal_protocol(tmp_path, protocol, tmp_path / "lock.json")
    locked.verify()
    if mutation == "scalar":
        locked.protocol.config["cost_bps"] = 0
    elif mutation == "nested_dict":
        locked.protocol.config["policy"]["one_position"] = False
    elif mutation == "nested_list":
        locked.protocol.config["features"].append("future")
    else:
        locked.protocol.to_dict()["config"]["cost_bps"] = 0
    with pytest.raises(ProtocolError, match=r"protocol|config|serialization|hash|mutat"):
        locked.verify()


WINDOWS_DRIVE = "C"

UNSAFE_KEYS = [
    f"{WINDOWS_DRIVE}:/outside/file",
    f"{WINDOWS_DRIVE}:relative/file",
    r"\\server\share\file",
    r"\rooted\file",
    rf"\\?\{WINDOWS_DRIVE}:\file",
    "../escape",
    "a/../escape",
    "a:file",
    "NUL/file",
    "folder./file",
    "folder /file",
]


@pytest.mark.parametrize("key", UNSAFE_KEYS)
def test_cache_rejects_windows_and_posix_unsafe_relative_keys(key):
    with pytest.raises(CacheIntegrityError):
        ArtifactFingerprint(key, "0" * 64, 0)


@pytest.mark.parametrize("key", UNSAFE_KEYS)
def test_acquisition_rejects_windows_and_posix_unsafe_relative_keys(key):
    with pytest.raises(ValueError):
        safe_relative_path(key)


def test_positive_controls_ready_book_valid_paths_and_fresh_tracker():
    assert reconstruct_l2([snapshot(), delta()])[-1].ready
    assert safe_relative_path("folder/data.csv").parts == ("folder", "data.csv")
    assert ArtifactFingerprint("folder/data.csv", "0" * 64, 0).logical_name == "folder/data.csv"
    quote = event(SECOND, Channel.BOOK_TICKER, {"bid_price": 99, "ask_price": 101})
    tracker = AvailabilityTracker()
    assert tracker.observe(quote).ready
    assert tracker.status(quote, as_of_ns=SECOND, stale_after_ms=0).ready
