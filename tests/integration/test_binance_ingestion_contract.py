from __future__ import annotations

import json
from pathlib import Path

from neot.data.causal_l2 import reconstruct_l2
from neot.data.contracts import CausalEvent
from neot.features.availability import AvailabilityTracker
from neot.ingestion.binance import BinanceEventAdapter
from neot.ingestion.rest import stale_event_from

FIXTURES = Path(__file__).parents[1] / "fixtures" / "synthetic" / "binance"


def fixture(name: str) -> str:
    return (FIXTURES / f"{name}.json").read_text(encoding="utf-8")


def test_live_events_round_trip_contract_and_feed_stage67_l2() -> None:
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
        as_of_ns=liquidation.exchange_event_time_ns,
        stale_after_ms=10_000,
    )
    assert market.available
    assert not liquidations_before.available
    tracker.observe(liquidation)
    assert tracker.status(
        liquidation,
        as_of_ns=liquidation.exchange_event_time_ns,
        stale_after_ms=10_000,
    ).available


def test_stale_marker_invalidates_the_same_stage63_stream_identity() -> None:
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
