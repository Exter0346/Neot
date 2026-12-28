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
    maintenance: float = 0.005,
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
            maintenance_margin_rate=maintenance,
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
    # 10,000 * 3.691908... / 500 of entry notional.
    assert result.metrics.after_cost_expectancy_bps == pytest.approx(73.83816183816184)
    assert (result.metrics.wins, result.metrics.win_rate) == (1, 1.0)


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
    # Q = 500 / 100 = 5. The book bid 89.9 is worse than the mark 90, so it is the fill.
    # gross = 5 * (89.9 - 100) = -50.5; fees = 0.4 + 5 * 89.9 * 0.0005 = 0.4 + 0.22475.
    # Uncapped -51.12475; the most to lose is margin 50 + entry fee 0.4.
    assert trade.exit_price == pytest.approx(89.9)
    assert trade.gross_pnl_usd == pytest.approx(-50.5)
    assert trade.exit_fee_usd == pytest.approx(0.22475)
    assert trade.net_pnl_usd == pytest.approx(-50.4)
    assert trade.absorbed_loss_usd == pytest.approx(0.72475)
    assert result.metrics.ending_equity_usd == pytest.approx(199.6)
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
    assert (result.metrics.trades, result.metrics.wins) == (0, 0)
    assert result.metrics.win_rate is None
    assert result.metrics.after_cost_expectancy_bps is None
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


def flat_then(
    timestamp_ns: int, bid: float, ask: float, *marks: float, entry_mark: float = 100.0
) -> list[object]:
    """Book 99.8/100 at time zero, then one book and any number of marks at ``timestamp_ns``."""

    return [
        quote(0, 99.8, 100.0, 0),
        mark(0, entry_mark, 0),
        quote(timestamp_ns, bid, ask, 1),
        *(mark(timestamp_ns, value, order) for order, value in enumerate(marks, start=1)),
    ]


def test_o_long_with_slippage_on_both_fills() -> None:
    # Slippage 10 bps: entry 100 * 1.001 = 100.1, exit 102 * 0.999 = 101.898.
    # Q = 500 / 100.1 = 4.995004995...; gross = Q * 1.798 = 8.981018981...
    # fees = 500 * 0.0008 + Q * 101.898 * 0.0008 = 0.4 + 0.407184815...
    signals = [
        signal("open", 0, SignalAction.ENTER, Side.LONG),
        signal("close", SECOND, SignalAction.EXIT, None),
    ]
    trade = (
        engine(slippage_bps=10.0)
        .run(flat_then(SECOND, 102.0, 102.2, 102.1), signals, utc_day_ids=[0])
        .trades[0]
    )
    assert trade.entry_price == pytest.approx(100.1)
    assert trade.exit_price == pytest.approx(101.898)
    assert trade.gross_pnl_usd == pytest.approx(8.98101898101898)
    assert trade.exit_fee_usd == pytest.approx(0.4071848151848152)
    assert trade.net_pnl_usd == pytest.approx(8.173834165834165)
    assert trade.absorbed_loss_usd == 0.0


def test_p_short_with_slippage_on_both_fills() -> None:
    # Entry 100 * 0.999 = 99.9, exit 98 * 1.001 = 98.098, Q = 500 / 99.9 = 5.005005005...
    # gross = Q * 1.802 = 9.019019019...; fees = 0.4 + Q * 98.098 * 0.0008 = 0.4 + 0.392784784...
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
    trade = engine(slippage_bps=10.0).run(events, signals, utc_day_ids=[0]).trades[0]
    assert trade.entry_price == pytest.approx(99.9)
    assert trade.exit_price == pytest.approx(98.098)
    assert trade.gross_pnl_usd == pytest.approx(9.01901901901902)
    assert trade.exit_fee_usd == pytest.approx(0.3927847847847848)
    assert trade.net_pnl_usd == pytest.approx(8.226234234234234)


def test_q_short_liquidation_at_the_mark_keeps_remaining_margin() -> None:
    # Short from bid 100: Q = 5, margin 50, entry fee 0.4.
    # Mark 105: collateral 50 - 25 - 0.2625 = 24.7375 > maintenance 5 * 105 * 0.005 = 2.625.
    # Mark 109.6: collateral 50 - 48 - 0.274 = 1.726 <= maintenance 2.74, so it liquidates.
    # The book ask 109.4 is better than the mark, so the fill is the mark:
    # net = -48 - 0.4 - 0.274 = -48.674, less than the full margin.
    events = [
        quote(0, 100.0, 100.2, 0),
        mark(0, 100.0, 0),
        quote(SECOND, 104.8, 105.0, 1),
        mark(SECOND, 105.0, 1),
        quote(2 * SECOND, 109.2, 109.4, 2),
        mark(2 * SECOND, 109.6, 2),
    ]
    result = engine().run(
        events, [signal("open", 0, SignalAction.ENTER, Side.SHORT)], utc_day_ids=[0]
    )
    trade = result.trades[0]
    assert trade.liquidated is True
    assert trade.exit_time_ns == 2 * SECOND
    assert trade.exit_price == pytest.approx(109.6)
    assert trade.exit_fee_usd == pytest.approx(0.274)
    assert trade.net_pnl_usd == pytest.approx(-48.674)
    assert trade.absorbed_loss_usd == 0.0
    assert result.signals[0].status is SignalStatus.LIQUIDATED
    # The realized loss counts as drawdown although the book never showed it: 48.674 / 250.
    assert trade.intratrade_max_drawdown_fraction == pytest.approx(0.194696)


@pytest.mark.parametrize(("price", "liquidated"), [(90.50, False), (90.49, True)])
def test_r_liquidation_threshold_uses_margin_maintenance_and_fee(
    price: float, liquidated: bool
) -> None:
    # 50 + 5 * (m - 100) - 5 * m * 0.0005 <= 5 * m * 0.005 gives m <= 450 / 4.9725 = 90.4977.
    # The entry fee was paid on top of the margin and does not shift the threshold.
    result = engine().run(
        flat_then(SECOND, 90.6, 90.8, price),
        [signal("open", 0, SignalAction.ENTER, Side.LONG)],
        utc_day_ids=[0],
    )
    trade = result.trades[0]
    assert trade.liquidated is liquidated
    if liquidated:
        # 5 * (90.49 - 100) - 0.4 - 5 * 90.49 * 0.0005 = -47.55 - 0.4 - 0.226225
        assert trade.net_pnl_usd == pytest.approx(-48.176225)


@pytest.mark.parametrize("reason", ["SIGNAL_EXIT", "MAX_HOLD", "END_OF_REPLAY"])
def test_s_every_exit_loses_at_most_margin_and_entry_fee(reason: str) -> None:
    # The book crashes to 80 while the mark lags at 99, so nothing is liquidated.
    # gross = 5 * (80 - 100) = -100; fees = 0.4 + 5 * 80 * 0.0008 = 0.4 + 0.32.
    # Uncapped -100.72; capped at -(50 + 0.4) with 50.32 absorbed.
    signals = [signal("open", 0, SignalAction.ENTER, Side.LONG)]
    if reason == "SIGNAL_EXIT":
        signals.append(signal("close", SECOND, SignalAction.EXIT, None))
    result = engine(max_holding_ns=SECOND if reason == "MAX_HOLD" else None).run(
        flat_then(SECOND, 80.0, 80.2, 99.0), signals, utc_day_ids=[0]
    )
    trade = result.trades[0]
    assert (trade.exit_reason, trade.liquidated) == (reason, False)
    assert trade.gross_pnl_usd == pytest.approx(-100.0)
    assert trade.exit_fee_usd == pytest.approx(0.32)
    assert trade.net_pnl_usd == pytest.approx(-50.4)
    assert trade.absorbed_loss_usd == pytest.approx(50.32)
    assert min(point.equity_marked_usd for point in result.marked_equity) == pytest.approx(199.6)
    # 50.4 / 250
    assert result.metrics.max_marked_equity_drawdown_fraction == pytest.approx(0.2016)


def test_t_marks_of_one_timestamp_are_evaluated_in_event_order() -> None:
    # All at one timestamp: marks 100, 90.4, 80, 100 and an unchanged book.
    # 90.4 is the first mark below 90.4977, so it is the trigger and the fill; 80 comes too late.
    # net = 5 * (90.4 - 100) - 0.4 - 5 * 90.4 * 0.0005 = -48 - 0.4 - 0.226
    result = engine().run(
        flat_then(SECOND, 99.8, 100.0, 100.0, 90.4, 80.0, 100.0),
        [
            signal("open", 0, SignalAction.ENTER, Side.LONG),
            signal("close", SECOND, SignalAction.EXIT, None),
        ],
        utc_day_ids=[0],
    )
    trade = result.trades[0]
    assert (trade.exit_reason, trade.exit_time_ns) == ("LIQUIDATION", SECOND)
    assert trade.exit_price == pytest.approx(90.4)
    assert trade.net_pnl_usd == pytest.approx(-48.626)
    assert result.signals[1].status is SignalStatus.NO_POSITION


def test_u_entry_against_a_liquidating_mark_is_liquidated_at_once() -> None:
    # Bought at 100 while the mark is 90: collateral 50 - 50 - 0.225 < 0.
    # The fill is the mark 90 (the book bid is 99.8): -50 - 0.4 - 0.225 capped at -50.4.
    result = engine().run(
        [quote(0, 99.8, 100.0, 0), mark(0, 90.0, 0)],
        [signal("open", 0, SignalAction.ENTER, Side.LONG)],
        utc_day_ids=[0],
    )
    trade = result.trades[0]
    assert (trade.exit_reason, trade.exit_time_ns) == ("LIQUIDATION", 0)
    assert trade.net_pnl_usd == pytest.approx(-50.4)
    assert trade.absorbed_loss_usd == pytest.approx(0.225)
    assert result.signals[0].status is SignalStatus.LIQUIDATED


def test_v_liquidation_never_books_a_profit() -> None:
    # Maintenance rate 0.2 is above the 0.1 margin rate. Opened with the mark at 130:
    # collateral 50 + 150 - 0.325 = 199.675 > 130. Mark 110: 50 + 50 - 0.275 = 99.725 <= 110.
    # Book bid 105 and mark 110 are both above the entry, so the entry price 100 is the fill:
    # net = 0 - 0.4 - 5 * 100 * 0.0005 = -0.65.
    result = engine(maintenance=0.2).run(
        flat_then(SECOND, 105.0, 105.2, 110.0, entry_mark=130.0),
        [signal("open", 0, SignalAction.ENTER, Side.LONG)],
        utc_day_ids=[0],
    )
    trade = result.trades[0]
    assert trade.liquidated is True
    assert trade.exit_price == pytest.approx(100.0)
    assert trade.net_pnl_usd == pytest.approx(-0.65)


@pytest.mark.parametrize(
    ("side", "bid", "ask", "expected"),
    [
        # 250 + 5 * (101 - 100) - 0.4 - 5 * 101 * 0.0008 = 255 - 0.4 - 0.404
        (Side.LONG, 101.0, 101.4, 254.196),
        # 250 + 5 * (100 - 99) - 0.4 - 5 * 99 * 0.0008 = 255 - 0.4 - 0.396
        (Side.SHORT, 98.6, 99.0, 254.204),
    ],
)
def test_w_marked_equity_is_the_after_cost_exit_value(
    side: Side, bid: float, ask: float, expected: float
) -> None:
    entry = quote(0, 99.8, 100.0, 0) if side is Side.LONG else quote(0, 100.0, 100.2, 0)
    result = engine().run(
        [entry, mark(0, 100.0, 0), quote(SECOND, bid, ask, 1), mark(SECOND, 100.0, 1)],
        [signal("open", 0, SignalAction.ENTER, side)],
        utc_day_ids=[0],
    )
    marked = [point for point in result.marked_equity if point.event == "OPEN_MARK"]
    assert [point.equity_marked_usd for point in marked] == [pytest.approx(expected)]


def test_x_costs_can_turn_a_gross_gain_into_a_loss() -> None:
    # gross = 5 * 0.1 = 0.5; fees = 0.4 + 5 * 100.1 * 0.0008 = 0.4 + 0.4004.
    signals = [
        signal("open", 0, SignalAction.ENTER, Side.LONG),
        signal("close", SECOND, SignalAction.EXIT, None),
    ]
    result = engine().run(flat_then(SECOND, 100.1, 100.3, 100.2), signals, utc_day_ids=[0])
    assert result.trades[0].gross_pnl_usd == pytest.approx(0.5)
    assert result.trades[0].net_pnl_usd == pytest.approx(-0.3004)
    assert (result.metrics.wins, result.metrics.win_rate) == (0, 0.0)
