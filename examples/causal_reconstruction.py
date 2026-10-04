"""Minimal causal FLOW and L2 reconstruction example."""

from __future__ import annotations

from neot.data.canonical_events import build_event
from neot.data.causal_flow import reconstruct_flow
from neot.data.causal_l2 import reconstruct_l2
from neot.data.contracts import (
    Channel,
    MarketType,
    Provenance,
    QualityFlags,
    ReplayQuality,
)


def provenance(index: int, stream: str) -> Provenance:
    return Provenance(stream, "demo-v1", f"{stream}.jsonl", "d" * 64, index)


def main() -> None:
    trade = build_event(
        exchange="demo",
        market_type=MarketType.PERPETUAL,
        canonical_symbol="BTCUSDT",
        exchange_symbol="BTC-USDT",
        exchange_event_time_ns=1,
        source_order=1,
        source_sequence=1,
        channel=Channel.TRADE,
        provenance=provenance(1, "trades"),
        payload={"trade_id": "1", "side": "buy", "price": 100.0, "quantity": 2.0},
    )
    book = build_event(
        exchange="demo",
        market_type=MarketType.PERPETUAL,
        canonical_symbol="BTCUSDT",
        exchange_symbol="BTC-USDT",
        exchange_event_time_ns=1,
        source_order=1,
        source_sequence=10,
        channel=Channel.BOOK_SNAPSHOT,
        provenance=provenance(1, "book"),
        payload={"bids": [[99.0, 2.0]], "asks": [[101.0, 3.0]]},
        quality=QualityFlags(snapshot_complete=True, replay_quality=ReplayQuality.PASS),
    )
    flow = reconstruct_flow([trade])
    l2 = reconstruct_l2([book])
    print(f"flow_trades={len(flow.trades)} best_bid={l2[-1].best_bid}")


if __name__ == "__main__":
    main()
