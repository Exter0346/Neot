"""Run a tiny causal LONG replay without private market data."""

from __future__ import annotations

from neot.data.canonical_events import build_event
from neot.data.contracts import Channel, MarketType, Provenance
from neot.simulation import ReplayEngine, Side, Signal, SignalAction

SECOND = 1_000_000_000


def market_event(timestamp_ns: int, channel: Channel, payload: dict[str, float], order: int):
    return build_event(
        exchange="SYNTHETIC",
        market_type=MarketType.PERPETUAL,
        canonical_symbol="BTCUSDT",
        exchange_symbol="BTCUSDT",
        exchange_event_time_ns=timestamp_ns,
        source_order=order,
        channel=channel,
        provenance=Provenance(
            source_id="example",
            revision="v1",
            remote_path=channel.value,
            sha256="d" * 64,
            raw_row_index=order,
        ),
        payload=payload,
    )


events = [
    market_event(0, Channel.BOOK_TICKER, {"bid_price": 99.9, "ask_price": 100.1}, 0),
    market_event(0, Channel.MARK_PRICE, {"mark_price": 100.0}, 0),
    market_event(
        SECOND,
        Channel.BOOK_TICKER,
        {"bid_price": 101.0, "ask_price": 101.2},
        1,
    ),
    market_event(SECOND, Channel.MARK_PRICE, {"mark_price": 101.1}, 1),
]
signals = [
    Signal(
        "enter",
        0,
        "SYNTHETIC",
        MarketType.PERPETUAL,
        "BTCUSDT",
        SignalAction.ENTER,
        Side.LONG,
        0.8,
    ),
    Signal(
        "exit",
        SECOND,
        "SYNTHETIC",
        MarketType.PERPETUAL,
        "BTCUSDT",
        SignalAction.EXIT,
    ),
]

result = ReplayEngine().run(events, signals, utc_day_ids=[0])
print(f"state={result.state}")
print(f"trades={result.metrics.trades}")
print(f"pnl_usd={result.metrics.total_pnl_usd:.6f}")
