from __future__ import annotations

from neot.data.semantic_coverage import SemanticIdentity, semantic_key

identity = SemanticIdentity(
    exchange="binance",
    market="usdt_perpetual_futures",
    symbol="BTCUSDT",
    period="2026-09-01",
    period_granularity="day",
    channel="agg_trades",
    depth="na",
    resolution="event",
)

print(semantic_key(identity))
