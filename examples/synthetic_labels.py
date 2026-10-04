"""Build terminal and first-passage labels from a tiny causal quote path."""

from neot.data.canonical_events import build_event
from neot.data.contracts import MarketType, Provenance
from neot.labels import (
    ExecutableLabelSpec,
    Instrument,
    ObservationPrefix,
    build_executable_labels,
)

SECOND = 1_000_000_000


def quote(timestamp_ns: int, bid: float, ask: float, order: int):
    from neot.data.contracts import Channel

    return build_event(
        exchange="BINANCE",
        market_type=MarketType.PERPETUAL,
        canonical_symbol="BTCUSDT",
        exchange_symbol="BTCUSDT",
        exchange_event_time_ns=timestamp_ns,
        source_order=order,
        channel=Channel.BOOK_TICKER,
        provenance=Provenance("synthetic", "v1", "BTCUSDT/book_ticker", "e" * 64, order),
        payload={"bid_price": bid, "ask_price": ask},
        age_ms=0.0,
    )


def main() -> None:
    events = [
        quote(0, 99.9, 100.1, 0),
        quote(5 * SECOND, 101.0, 101.2, 1),
        quote(10 * SECOND, 101.4, 101.6, 2),
    ]
    result = build_executable_labels(
        events,
        observation=ObservationPrefix(0, feature_event_times_ns=(0,)),
        instrument=Instrument("BINANCE", MarketType.PERPETUAL, "BTCUSDT"),
        spec=ExecutableLabelSpec(
            horizon_ns=10 * SECOND,
            notional_usd=1_000.0,
            barrier_bps=50.0,
        ),
    )
    print(f"terminal={result.terminal.side}")
    print(f"long_bps={result.terminal.long_utility_bps:.3f}")
    print(f"short_bps={result.terminal.short_utility_bps:.3f}")
    print(f"first_passage={result.first_passage.outcome}")


if __name__ == "__main__":
    main()
