from __future__ import annotations

from neot.data.canonical_events import build_event, gap_event, sort_causal
from neot.data.causal_l2 import reconstruct_l2
from neot.data.contracts import (
    Channel,
    MarketType,
    Provenance,
    QualityFlags,
    ReplayQuality,
)
from neot.features.availability import AvailabilityTracker


def test_book_gap_snapshot_lifecycle_is_deterministic() -> None:
    def provenance(index: int) -> Provenance:
        return Provenance("synthetic_l2", "v1", "book", "d" * 64, index)

    first = build_event(
        exchange="test",
        market_type=MarketType.PERPETUAL,
        canonical_symbol="BTCUSDT",
        exchange_symbol="BTC-USDT",
        exchange_event_time_ns=1,
        source_order=1,
        source_sequence=1,
        channel=Channel.BOOK_SNAPSHOT,
        provenance=provenance(1),
        payload={"bids": [[100.0, 2.0]], "asks": [[101.0, 1.0]]},
        quality=QualityFlags(snapshot_complete=True, replay_quality=ReplayQuality.PASS),
    )
    gap_template = build_event(
        exchange="test",
        market_type=MarketType.PERPETUAL,
        canonical_symbol="BTCUSDT",
        exchange_symbol="BTC-USDT",
        exchange_event_time_ns=2,
        source_order=2,
        source_sequence=3,
        previous_source_sequence=1,
        channel=Channel.BOOK_DELTA,
        provenance=provenance(2),
        payload={"side": "ask", "price": 101.0, "quantity": 0.0},
    )
    gap = gap_event(gap_template, source_order=2, reason="sequence_2_missing")
    snapshot = build_event(
        exchange="test",
        market_type=MarketType.PERPETUAL,
        canonical_symbol="BTCUSDT",
        exchange_symbol="BTC-USDT",
        exchange_event_time_ns=3,
        source_order=3,
        source_sequence=3,
        channel=Channel.BOOK_SNAPSHOT,
        provenance=provenance(3),
        payload={"bids": [[100.0, 3.0]], "asks": [[101.0, 2.0]]},
        quality=QualityFlags(snapshot_complete=True, replay_quality=ReplayQuality.PASS),
    )
    ordered = sort_causal([snapshot, gap, first])
    tracker = AvailabilityTracker()
    statuses = [tracker.observe(event) for event in ordered]
    assert statuses[0].ready
    assert statuses[1].reset_required and not statuses[1].available
    assert statuses[2].ready and not statuses[2].reset_required
    assert [book.ready for book in reconstruct_l2([snapshot, gap, first])] == [True, False, True]
