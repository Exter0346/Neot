from __future__ import annotations

import pytest

from neot.data.canonical_events import build_event
from neot.data.contracts import (
    CausalEvent,
    Channel,
    MarketType,
    Provenance,
    QualityFlags,
    ReplayQuality,
)
from neot.labels.executable_utility import (
    ExecutableLabelSpec,
    Instrument,
    ObservationPrefix,
    build_executable_labels,
)
from neot.simulation.replay import (
    ExecutionPolicy,
    FixedFractionRisk,
    ReplayEngine,
    ReplayPolicy,
    Side,
    Signal,
    SignalAction,
)

SECOND = 1_000_000_000
NOTIONAL = 1_000.0


def market_event(
    timestamp_ns: int,
    channel: Channel,
    payload: dict[str, float],
    order: int,
) -> CausalEvent:
    return build_event(
        exchange="BINANCE",
        market_type=MarketType.PERPETUAL,
        canonical_symbol="BTCUSDT",
        exchange_symbol="BTCUSDT",
        exchange_event_time_ns=timestamp_ns,
        source_order=order,
        channel=channel,
        provenance=Provenance("synthetic", "v1", f"BTCUSDT/{channel.value}", "d" * 64, order),
        payload=payload,
        age_ms=0.0,
        quality=QualityFlags(replay_quality=ReplayQuality.PASS, crossed=False),
    )


def quote(timestamp_ns: int, bid: float, ask: float, order: int) -> CausalEvent:
    return market_event(
        timestamp_ns, Channel.BOOK_TICKER, {"bid_price": bid, "ask_price": ask}, order
    )


def mark(timestamp_ns: int, value: float, order: int) -> CausalEvent:
    return market_event(timestamp_ns, Channel.MARK_PRICE, {"mark_price": value}, order)


def execution() -> ExecutionPolicy:
    return ExecutionPolicy(
        entry_fee_rate=0.0007,
        exit_fee_rate=0.0009,
        liquidation_fee_rate=0.0005,
        slippage_bps=3.0,
        max_quote_age_ns=2 * SECOND,
        max_mark_age_ns=2 * SECOND,
    )


def label_events() -> list[CausalEvent]:
    return [quote(0, 99.9, 100.1, 0), quote(10 * SECOND, 102.0, 102.2, 1)]


def replay_events() -> list[CausalEvent]:
    return [
        quote(0, 99.9, 100.1, 0),
        mark(0, 100.0, 0),
        quote(10 * SECOND, 102.0, 102.2, 1),
        mark(10 * SECOND, 102.1, 1),
    ]


def replay(side: Side):
    engine = ReplayEngine(
        execution=execution(),
        risk=FixedFractionRisk(
            margin_fraction=0.5,
            leverage=1.0,
            max_notional_usd=NOTIONAL,
            maintenance_margin_rate=0.0,
        ),
        replay=ReplayPolicy(starting_equity_usd=2 * NOTIONAL),
    )
    signals = [
        Signal(
            "open",
            0,
            "BINANCE",
            MarketType.PERPETUAL,
            "BTCUSDT",
            SignalAction.ENTER,
            side,
        ),
        Signal(
            "close",
            10 * SECOND,
            "BINANCE",
            MarketType.PERPETUAL,
            "BTCUSDT",
            SignalAction.EXIT,
        ),
    ]
    return engine.run(replay_events(), signals, utc_day_ids=[0]).trades[0]


def labels():
    return build_executable_labels(
        label_events(),
        observation=ObservationPrefix(0, feature_event_times_ns=(0,)),
        instrument=Instrument("BINANCE", MarketType.PERPETUAL, "BTCUSDT"),
        spec=ExecutableLabelSpec(
            horizon_ns=10 * SECOND,
            notional_usd=NOTIONAL,
            barrier_bps=25.0,
        ),
        execution=execution(),
    )


def test_long_label_utility_equals_replay_trade_pnl() -> None:
    assert labels().terminal.long_utility_usd == pytest.approx(replay(Side.LONG).net_pnl_usd)


def test_short_label_utility_equals_replay_trade_pnl() -> None:
    assert labels().terminal.short_utility_usd == pytest.approx(replay(Side.SHORT).net_pnl_usd)


def test_labels_and_replay_share_actual_fill_prices() -> None:
    outcome = labels()
    trade = replay(Side.LONG)
    assert outcome.entry_quote.ask < trade.entry_price
    assert outcome.terminal_quote.bid > trade.exit_price


def test_canonical_event_input_is_order_invariant_for_labels_and_replay() -> None:
    outcome = build_executable_labels(
        reversed(label_events()),
        observation=ObservationPrefix(0),
        instrument=Instrument("BINANCE", MarketType.PERPETUAL, "BTCUSDT"),
        spec=ExecutableLabelSpec(10 * SECOND, notional_usd=NOTIONAL, barrier_bps=25.0),
        execution=execution(),
    )
    assert outcome == labels()


def test_future_suffix_changes_label_without_mutating_observation_prefix() -> None:
    prefix = ObservationPrefix(0, feature_event_times_ns=(0,))
    common = [quote(0, 99.9, 100.1, 0)]
    up = build_executable_labels(
        [*common, quote(10 * SECOND, 102.0, 102.2, 1)],
        observation=prefix,
        instrument=Instrument("BINANCE", MarketType.PERPETUAL, "BTCUSDT"),
        spec=ExecutableLabelSpec(10 * SECOND, notional_usd=NOTIONAL, barrier_bps=25.0),
        execution=execution(),
    )
    down = build_executable_labels(
        [*common, quote(10 * SECOND, 97.8, 98.0, 1)],
        observation=prefix,
        instrument=Instrument("BINANCE", MarketType.PERPETUAL, "BTCUSDT"),
        spec=ExecutableLabelSpec(10 * SECOND, notional_usd=NOTIONAL, barrier_bps=25.0),
        execution=execution(),
    )
    assert prefix.feature_event_times_ns == (0,)
    assert up.terminal.side != down.terminal.side
