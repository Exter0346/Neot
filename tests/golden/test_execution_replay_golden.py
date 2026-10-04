from __future__ import annotations

import math

import pytest

from neot.data.canonical_events import build_event
from neot.data.contracts import (
    Channel,
    MarketType,
    Provenance,
    QualityFlags,
    ReplayQuality,
)
from neot.simulation.replay import (
    ExecutionPolicy,
    FixedFractionRisk,
    ReplayContractError,
    ReplayEngine,
    ReplayPolicy,
    Side,
    Signal,
    SignalAction,
    SignalStatus,
)

SECOND = 1_000_000_000
HALF_DAY = 43_200 * SECOND


def market_event(
    timestamp_ns: int,
    channel: Channel,
    symbol: str,
    payload: dict[str, float] | None,
    order: int,
    *,
    available: bool = True,
    ready: bool = True,
    gap: bool = False,
) -> object:
    provenance = Provenance(
        source_id="synthetic",
        revision="v1",
        remote_path=f"{symbol}/{channel.value}",
        sha256="a" * 64,
        raw_row_index=order,
    )
    return build_event(
        exchange="BINANCE",
        market_type=MarketType.PERPETUAL,
        canonical_symbol=symbol,
        exchange_symbol=symbol,
        exchange_event_time_ns=timestamp_ns,
        source_order=order,
        channel=channel,
        provenance=provenance,
        payload=payload,
        available=available,
        ready=ready,
        age_ms=0.0 if available else None,
        gap_before=gap,
        reset_required=gap,
        quality=QualityFlags(
            snapshot_complete=not gap,
            replay_quality=ReplayQuality.PASS if not gap else ReplayQuality.DEGRADED,
        ),
    )


def quote(timestamp_ns: int, bid: float, ask: float, order: int, symbol: str = "BTCUSDT") -> object:
    return market_event(
        timestamp_ns,
        Channel.BOOK_TICKER,
        symbol,
        {"bid_price": bid, "ask_price": ask},
        order,
    )


def mark(timestamp_ns: int, value: float, order: int, symbol: str = "BTCUSDT") -> object:
    return market_event(
        timestamp_ns,
        Channel.MARK_PRICE,
        symbol,
        {"mark_price": value},
        order,
    )


def signal(
    signal_id: str,
    timestamp_ns: int,
    action: SignalAction,
    side: Side | None,
    *,
    symbol: str = "BTCUSDT",
    confidence: float = 1.0,
) -> Signal:
    return Signal(
        signal_id,
        timestamp_ns,
        "BINANCE",
        MarketType.PERPETUAL,
        symbol,
        action,
        side,
        confidence,
    )


def engine(
    *,
    entry_fee: float = 0.0008,
    exit_fee: float = 0.0008,
    slippage_bps: float = 0.0,
    max_age_ns: int = 10 * SECOND,
    max_holding_ns: int | None = None,
) -> ReplayEngine:
    return ReplayEngine(
        execution=ExecutionPolicy(
            entry_fee_rate=entry_fee,
            exit_fee_rate=exit_fee,
            liquidation_fee_rate=0.0005,
            slippage_bps=slippage_bps,
            max_quote_age_ns=max_age_ns,
            max_mark_age_ns=max_age_ns,
        ),
        risk=FixedFractionRisk(
            margin_fraction=0.20,
            leverage=10.0,
            max_notional_usd=2_500.0,
            maintenance_margin_rate=0.005,
        ),
        replay=ReplayPolicy(
            starting_equity_usd=250.0,
            max_holding_ns=max_holding_ns,
        ),
    )


def test_a_long_executable_spread_and_two_fees() -> None:
    events = [
        quote(0, 99.9, 100.1, 0),
        mark(0, 100.0, 0),
        quote(SECOND, 101.0, 101.2, 1),
        mark(SECOND, 101.1, 1),
    ]
    signals = [
        signal("open", 0, SignalAction.ENTER, Side.LONG),
        signal("close", SECOND, SignalAction.EXIT, None),
    ]
    result = engine().run(events, signals, utc_day_ids=[0])
    trade = result.trades[0]
    assert trade.entry_price == pytest.approx(100.1)
    assert trade.exit_price == pytest.approx(101.0)
    assert trade.entry_fee_usd == pytest.approx(0.4)
    assert trade.exit_fee_usd == pytest.approx(0.4035964035964036)
    assert trade.net_pnl_usd == pytest.approx(3.691908091908092)
    assert result.metrics.ending_equity_usd == pytest.approx(253.6919080919081)


def test_b_short_executable_spread_and_two_fees() -> None:
    events = [
        quote(0, 100.0, 100.2, 0),
        mark(0, 100.1, 0),
        quote(SECOND, 97.8, 98.0, 1),
        mark(SECOND, 97.9, 1),
    ]
    signals = [
        signal("open", 0, SignalAction.ENTER, Side.SHORT),
        signal("close", SECOND, SignalAction.EXIT, None),
    ]
    trade = engine().run(events, signals, utc_day_ids=[0]).trades[0]
    assert trade.entry_price == pytest.approx(100.0)
    assert trade.exit_price == pytest.approx(98.0)
    assert trade.entry_fee_usd == pytest.approx(0.4)
    assert trade.exit_fee_usd == pytest.approx(0.392)
    assert trade.net_pnl_usd == pytest.approx(9.208)


def test_c_liquidation_stops_future_path() -> None:
    events = [
        quote(0, 99.8, 100.0, 0),
        mark(0, 100.0, 0),
        quote(SECOND, 89.9, 90.1, 1),
        mark(SECOND, 90.0, 1),
        quote(2 * SECOND, 109.9, 110.1, 2),
        mark(2 * SECOND, 110.0, 2),
    ]
    result = engine().run(
        events,
        [signal("open", 0, SignalAction.ENTER, Side.LONG)],
        utc_day_ids=[0],
    )
    trade = result.trades[0]
    assert trade.liquidated is True
    assert trade.exit_time_ns == SECOND
    assert trade.net_pnl_usd == pytest.approx(-50.0)
    assert result.metrics.ending_equity_usd == pytest.approx(200.0)
    assert all(point.timestamp_ns <= SECOND for point in result.marked_equity if point.side)


def test_d_intratrade_drawdown_survives_recovery() -> None:
    events = [
        quote(0, 99.8, 100.0, 0),
        mark(0, 100.0, 0),
        quote(SECOND, 94.9, 95.1, 1),
        mark(SECOND, 100.0, 1),
        quote(2 * SECOND, 100.9, 101.1, 2),
        mark(2 * SECOND, 101.0, 2),
    ]
    signals = [
        signal("open", 0, SignalAction.ENTER, Side.LONG),
        signal("close", 2 * SECOND, SignalAction.EXIT, None),
    ]
    result = engine().run(events, signals, utc_day_ids=[0])
    assert result.trades[0].net_pnl_usd > 0.0
    assert result.trades[0].intratrade_max_drawdown_fraction > 0.10
    assert result.metrics.max_marked_equity_drawdown_fraction > 0.10


def test_e_12h_boundary_uses_marked_equity_without_forced_close() -> None:
    entry_time = HALF_DAY - 5 * SECOND
    exit_time = HALF_DAY + 5 * SECOND
    events = [
        quote(entry_time, 99.8, 100.0, 0),
        mark(entry_time, 100.0, 0),
        quote(HALF_DAY, 100.8, 101.0, 1),
        mark(HALF_DAY, 100.9, 1),
        quote(exit_time, 101.8, 102.0, 2),
        mark(exit_time, 101.9, 2),
    ]
    signals = [
        signal("open", entry_time, SignalAction.ENTER, Side.LONG),
        signal("close", exit_time, SignalAction.EXIT, None),
    ]
    result = engine(max_age_ns=20 * SECOND).run(events, signals, utc_day_ids=[0])
    first, second = result.blocks_12h
    assert first.equity_end_usd == pytest.approx(second.equity_start_usd)
    assert first.pnl_usd + second.pnl_usd == pytest.approx(result.metrics.total_pnl_usd)
    assert result.trades[0].entry_time_ns < HALF_DAY < result.trades[0].exit_time_ns


def test_f_exit_precedes_entry_at_same_timestamp() -> None:
    events = [
        quote(0, 99.8, 100.0, 0),
        mark(0, 100.0, 0),
        quote(SECOND, 100.8, 101.0, 1),
        mark(SECOND, 100.9, 1),
        quote(SECOND, 49.8, 50.0, 0, "ETHUSDT"),
        mark(SECOND, 49.9, 0, "ETHUSDT"),
        quote(2 * SECOND, 50.8, 51.0, 1, "ETHUSDT"),
        mark(2 * SECOND, 50.9, 1, "ETHUSDT"),
    ]
    signals = [
        signal("btc-open", 0, SignalAction.ENTER, Side.LONG),
        signal("eth-open", SECOND, SignalAction.ENTER, Side.LONG, symbol="ETHUSDT"),
        signal("btc-close", SECOND, SignalAction.EXIT, None),
        signal("eth-close", 2 * SECOND, SignalAction.EXIT, None, symbol="ETHUSDT"),
    ]
    result = engine().run(events, signals, utc_day_ids=[0])
    assert [trade.canonical_symbol for trade in result.trades] == ["BTCUSDT", "ETHUSDT"]
    assert result.trades[0].exit_time_ns == result.trades[1].entry_time_ns


def test_g_simultaneous_arbitration_is_deterministic() -> None:
    events = [
        quote(0, 99.8, 100.0, 0, "AAAUSDT"),
        mark(0, 99.9, 0, "AAAUSDT"),
        quote(0, 49.8, 50.0, 0, "ZZZUSDT"),
        mark(0, 49.9, 0, "ZZZUSDT"),
    ]
    signals = [
        signal("weak", 0, SignalAction.ENTER, Side.LONG, symbol="AAAUSDT", confidence=0.4),
        signal("strong", 0, SignalAction.ENTER, Side.LONG, symbol="ZZZUSDT", confidence=0.9),
    ]
    result = engine().run(events, signals, utc_day_ids=[0])
    assert result.trades[0].canonical_symbol == "ZZZUSDT"
    statuses = {row.signal_id: row.status for row in result.signals}
    assert statuses["weak"] is SignalStatus.SIMULTANEOUS_ARBITRATION_LOSS


def test_h_nonfinite_post_entry_state_invalidates_run() -> None:
    events = [quote(0, 99.8, 100.0, 0), mark(0, 100.0, 0)]
    gap = market_event(
        SECOND,
        Channel.BOOK_TICKER,
        "BTCUSDT",
        None,
        1,
        available=False,
        ready=False,
        gap=True,
    )
    with pytest.raises(ReplayContractError, match="POST_ENTRY_ACCOUNTING_GAP"):
        engine().run(
            [*events, gap],
            [signal("open", 0, SignalAction.ENTER, Side.LONG)],
            utc_day_ids=[0],
        )


def test_i_zero_trade_day_retains_two_blocks() -> None:
    result = engine().run([], [], utc_day_ids=[0])
    assert result.metrics.trades == 0
    assert result.metrics.zero_trade_blocks == 2
    assert len(result.blocks_12h) == 2
    assert result.metrics.ending_equity_usd == 250.0


def test_j_nonfinite_execution_config_is_rejected() -> None:
    with pytest.raises(ReplayContractError, match="entry_fee_rate"):
        ExecutionPolicy(entry_fee_rate=math.nan)


def test_k_nonfinite_signal_is_rejected() -> None:
    with pytest.raises(ReplayContractError, match="confidence"):
        signal("bad", 0, SignalAction.ENTER, Side.LONG, confidence=math.nan)


def test_l_full_tie_uses_lexical_symbol_then_signal_id() -> None:
    events = [
        quote(0, 99.8, 100.0, 0, "ZZZUSDT"),
        mark(0, 99.9, 0, "ZZZUSDT"),
        quote(0, 49.8, 50.0, 0, "AAAUSDT"),
        mark(0, 49.9, 0, "AAAUSDT"),
    ]
    signals = [
        signal("z", 0, SignalAction.ENTER, Side.LONG, symbol="ZZZUSDT"),
        signal("a", 0, SignalAction.ENTER, Side.LONG, symbol="AAAUSDT"),
    ]
    result = engine().run(events, signals, utc_day_ids=[0])
    assert result.trades[0].canonical_symbol == "AAAUSDT"


def test_m_exit_fee_uses_exit_fill_not_entry_notional() -> None:
    events = [
        quote(0, 99.8, 100.0, 0),
        mark(0, 100.0, 0),
        quote(SECOND, 119.8, 120.0, 1),
        mark(SECOND, 119.9, 1),
    ]
    signals = [
        signal("open", 0, SignalAction.ENTER, Side.LONG),
        signal("close", SECOND, SignalAction.EXIT, None),
    ]
    trade = engine().run(events, signals, utc_day_ids=[0]).trades[0]
    assert trade.entry_notional_usd == pytest.approx(500.0)
    assert trade.exit_notional_usd == pytest.approx(599.0)
    assert trade.exit_fee_usd == pytest.approx(599.0 * 0.0008)


def test_n_open_position_is_closed_at_end_with_last_executable_quote() -> None:
    events = [quote(0, 99.8, 100.0, 0), mark(0, 100.0, 0)]
    result = engine().run(
        events,
        [signal("open", 0, SignalAction.ENTER, Side.LONG)],
        utc_day_ids=[0],
    )
    assert len(result.trades) == 1
    assert result.trades[0].exit_reason == "END_OF_REPLAY"
    assert result.state == "PASS_ACCOUNTED"
