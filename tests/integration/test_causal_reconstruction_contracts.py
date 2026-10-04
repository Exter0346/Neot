from __future__ import annotations

from neot.data.canonical_events import build_event, gap_event
from neot.data.causal_flow import reconstruct_flow
from neot.data.causal_l2 import OrderBookReconstructor
from neot.data.contracts import (
    Channel,
    MarketType,
    Provenance,
    QualityFlags,
    ReplayQuality,
)


def provenance(index: int, source: str) -> Provenance:
    return Provenance(source, "v1", f"{source}.jsonl", "c" * 64, index)


def test_flow_future_suffix_cannot_change_reconstructed_prefix() -> None:
    def trade(index: int, timestamp: int) -> object:
        return build_event(
            exchange="test",
            market_type=MarketType.PERPETUAL,
            canonical_symbol="ETHUSDT",
            exchange_symbol="ETH-USDT",
            exchange_event_time_ns=timestamp,
            source_order=index,
            source_sequence=index,
            channel=Channel.TRADE,
            provenance=provenance(index, "trades"),
            payload={
                "trade_id": str(index),
                "side": "buy" if index % 2 else "sell",
                "price": 2_000 + index,
                "quantity": 1,
            },
        )

    prefix = [trade(1, 10), trade(2, 20)]
    future = trade(3, 30)
    before = reconstruct_flow(prefix)  # type: ignore[arg-type]
    after = reconstruct_flow([future, *prefix])  # type: ignore[list-item]
    assert [item.event.event_id for item in before.trades] == [
        item.event.event_id for item in after.trades[:2]
    ]


def test_explicit_canonical_gap_invalidates_book_until_complete_snapshot() -> None:
    snapshot = build_event(
        exchange="test",
        market_type=MarketType.PERPETUAL,
        canonical_symbol="ETHUSDT",
        exchange_symbol="ETH-USDT",
        exchange_event_time_ns=1,
        source_order=1,
        source_sequence=10,
        channel=Channel.BOOK_SNAPSHOT,
        provenance=provenance(1, "book"),
        payload={"bids": [[100, 2]], "asks": [[101, 3]]},
        quality=QualityFlags(snapshot_complete=True, replay_quality=ReplayQuality.PASS),
    )
    gap_template = build_event(
        exchange="test",
        market_type=MarketType.PERPETUAL,
        canonical_symbol="ETHUSDT",
        exchange_symbol="ETH-USDT",
        exchange_event_time_ns=2,
        source_order=2,
        source_sequence=12,
        previous_source_sequence=10,
        channel=Channel.BOOK_DELTA,
        provenance=provenance(2, "book"),
        payload={"side": "bid", "price": 100, "quantity": 4},
    )
    gap = gap_event(gap_template, source_order=2, reason="sequence_11_missing")
    delta = build_event(
        exchange="test",
        market_type=MarketType.PERPETUAL,
        canonical_symbol="ETHUSDT",
        exchange_symbol="ETH-USDT",
        exchange_event_time_ns=3,
        source_order=3,
        source_sequence=13,
        previous_source_sequence=12,
        channel=Channel.BOOK_DELTA,
        provenance=provenance(3, "book"),
        payload={"side": "bid", "price": 100, "quantity": 5},
    )
    restored = build_event(
        exchange="test",
        market_type=MarketType.PERPETUAL,
        canonical_symbol="ETHUSDT",
        exchange_symbol="ETH-USDT",
        exchange_event_time_ns=4,
        source_order=4,
        source_sequence=20,
        channel=Channel.BOOK_SNAPSHOT,
        provenance=provenance(4, "book"),
        payload={"bids": [[99, 1]], "asks": [[102, 1]]},
        quality=QualityFlags(snapshot_complete=True, replay_quality=ReplayQuality.PASS),
    )
    reconstructor = OrderBookReconstructor()
    assert reconstructor.observe(snapshot).ready
    assert reconstructor.observe(gap).reset_required
    assert reconstructor.observe(delta).reason == "missing_snapshot"
    assert reconstructor.observe(restored).ready
