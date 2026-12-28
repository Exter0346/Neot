"""Behavioral regressions for replay accounting, data gaps, and input validation."""

from __future__ import annotations

import random
from dataclasses import replace

import pytest
from tests.golden.test_execution_replay_golden import (
    HALF_DAY,
    SECOND,
    engine,
    mark,
    market_event,
    quote,
    signal,
)

from neot.data.contracts import Channel, MarketType, ReplayQuality
from neot.simulation.replay import (
    AdaptiveConfidenceRisk,
    ExecutableQuote,
    ExecutionPolicy,
    FixedFractionRisk,
    ReplayContractError,
    ReplayEngine,
    ReplayPolicy,
    ReplayResult,
    Side,
    Signal,
    SignalAction,
    SignalStatus,
    UnsupportedMarketError,
    _validate_accounting,
    entry_fill_price,
    executable_quote_from_event,
    exit_fill_price,
    linear_gross_pnl,
    observe_quote,
    round_trip_utility,
)

ENTER, EXIT = SignalAction.ENTER, SignalAction.EXIT
DAY = 2 * HALF_DAY


def book(timestamp_ns: int, order: int, symbol: str = "BTCUSDT") -> list[object]:
    return [
        quote(timestamp_ns, 99.8, 100.0, order, symbol),
        mark(timestamp_ns, 99.9, order, symbol),
    ]


def open_long(timestamp_ns: int = 0) -> Signal:
    return signal("open", timestamp_ns, ENTER, Side.LONG)


def close(timestamp_ns: int, side: Side | None = None) -> Signal:
    return signal("close", timestamp_ns, EXIT, side)


# Data gaps


def test_simultaneous_quote_and_mark_after_a_hole_are_a_gap() -> None:
    rows = [*book(0, 0), *book(600 * SECOND, 1)]
    with pytest.raises(ReplayContractError, match="POST_ENTRY_ACCOUNTING_GAP: quotes are further"):
        engine().run(rows, [open_long(), close(600 * SECOND)], utc_day_ids=[0])


def test_mark_hole_is_a_gap_while_quotes_keep_flowing() -> None:
    execution = ExecutionPolicy(max_quote_age_ns=100 * SECOND, max_mark_age_ns=10 * SECOND)
    rows = [*book(0, 0), *book(11 * SECOND, 1)]
    with pytest.raises(ReplayContractError, match="POST_ENTRY_ACCOUNTING_GAP: marks are further"):
        ReplayEngine(execution=execution).run(rows, [open_long()], utc_day_ids=[0])


def test_interval_equal_to_the_age_limit_is_not_a_gap() -> None:
    rows = [*book(0, 0), *book(10 * SECOND, 1)]
    result = engine().run(rows, [open_long(), close(10 * SECOND)], utc_day_ids=[0])
    assert result.trades[0].exit_reason == "SIGNAL_EXIT"


def test_hole_without_an_open_position_does_not_invalidate_the_run() -> None:
    rows = [*book(0, 0), *book(600 * SECOND, 1)]
    result = engine().run(rows, [open_long(600 * SECOND)], utc_day_ids=[0])
    assert result.signals[0].status is SignalStatus.EXECUTED


def test_other_instruments_do_not_change_the_result() -> None:
    rows = [*book(0, 0), *book(8 * SECOND, 1)]
    signals = [open_long(), close(8 * SECOND)]
    foreign = [
        market_event(5 * SECOND, Channel.TRADE, "DOGEUSDT", {"price": 1.0, "quantity": 1.0}, 0),
        *book(6 * SECOND, 0, "DOGEUSDT"),
    ]
    alone = engine(max_age_ns=8 * SECOND).run(rows, signals, utc_day_ids=[0])
    together = engine(max_age_ns=8 * SECOND).run([*rows, *foreign], signals, utc_day_ids=[0])
    assert together == alone


@pytest.mark.parametrize("max_holding_ns", [None, 60 * SECOND])
@pytest.mark.parametrize("dead", ["both", "quote", "mark"])
def test_stream_that_dies_while_the_run_goes_on_is_a_gap(
    max_holding_ns: int | None, dead: str
) -> None:
    kept = {"both": [], "quote": [1], "mark": [0]}[dead]
    rows = [
        *(row for step in range(4) for row in book(step * SECOND, step)),
        *(book(step * SECOND, step)[index] for step in range(4, 200) for index in kept),
        *(row for step in range(200) for row in book(step * SECOND, step, "ETHUSDT")),
    ]
    entries = [
        signal(f"eth{second}", second * SECOND, ENTER, Side.LONG, symbol="ETHUSDT")
        for second in range(100, 120)
    ]
    with pytest.raises(ReplayContractError, match="INVALID_RUN_POST_ENTRY_ACCOUNTING_GAP"):
        engine(max_holding_ns=max_holding_ns).run(rows, [open_long(), *entries], utc_day_ids=[0])


def test_other_instruments_extend_the_run_up_to_the_age_limit() -> None:
    signals = [open_long(), signal("eth", 14 * SECOND, ENTER, Side.LONG, symbol="ETHUSDT")]
    rows = [*book(0, 0), *book(5 * SECOND, 1), *book(14 * SECOND, 0, "ETHUSDT")]
    last = book(15 * SECOND, 1, "ETHUSDT")
    result = engine().run([*rows, *last], signals, utc_day_ids=[0])
    # The position closes where the run ends, so the entry refused before was really refused.
    trade = result.trades[0]
    assert (trade.exit_reason, trade.exit_time_ns) == ("END_OF_REPLAY", 15 * SECOND)
    assert result.signals[1].status is SignalStatus.PORTFOLIO_BUSY
    late = book(15 * SECOND + 1, 1, "ETHUSDT")
    with pytest.raises(ReplayContractError, match="BTCUSDT quotes or marks stop before the run"):
        engine().run([*rows, *late], signals, utc_day_ids=[0])


def test_signals_after_the_data_extend_the_run() -> None:
    late = signal("late", 600 * SECOND, ENTER, Side.LONG, symbol="ETHUSDT")
    with pytest.raises(ReplayContractError, match="stop before the run"):
        engine().run(book(0, 0), [open_long(), late], utc_day_ids=[0])
    result = engine().run(book(0, 0), [late], utc_day_ids=[0])
    assert result.signals[0].status is SignalStatus.DATA_NOT_READY


def test_entry_after_the_last_event_closes_at_the_entry_time() -> None:
    result = engine().run(book(0, 0), [open_long(3 * SECOND)], utc_day_ids=[0])
    trade = result.trades[0]
    assert (trade.entry_time_ns, trade.exit_time_ns) == (3 * SECOND, 3 * SECOND)
    assert trade.exit_reason == "END_OF_REPLAY"


def test_stale_mark_blocks_entry_and_invalidates_an_open_position() -> None:
    quotes = [quote(step * SECOND, 99.8, 100.0, step) for step in range(13)]
    rows = [*quotes, mark(0, 99.9, 0)]
    late = engine().run(rows, [open_long(11 * SECOND)], utc_day_ids=[0])
    assert late.signals[0].status is SignalStatus.DATA_NOT_READY
    with pytest.raises(ReplayContractError, match="fresh quote and mark"):
        engine().run(rows, [open_long()], utc_day_ids=[0])


@pytest.mark.parametrize("position", [0, 1])
def test_declared_age_counts_towards_staleness(position: int) -> None:
    rows = book(0, 0)
    for age_ms, status in (
        (9_000.0, SignalStatus.EXECUTED),
        (9_000.1, SignalStatus.DATA_NOT_READY),
    ):
        aged = list(rows)
        aged[position] = replace(rows[position], channel_age_ms=age_ms)
        result = engine().run(aged, [open_long(SECOND)], utc_day_ids=[0])
        assert result.signals[0].status is status


@pytest.mark.parametrize("flags", [{"row_excluded": True}, {"replay_quality": ReplayQuality.FAIL}])
@pytest.mark.parametrize("position", [0, 1])
def test_events_rejected_by_their_quality_flags_are_not_state(position: int, flags: dict) -> None:
    def rejected(row):
        return replace(row, quality=replace(row.quality, **flags))

    first, second = book(0, 0), book(SECOND, 1)
    first[position] = rejected(first[position])
    result = engine().run(first, [open_long()], utc_day_ids=[0])
    assert result.signals[0].status is SignalStatus.DATA_NOT_READY
    second[position] = rejected(second[position])
    with pytest.raises(ReplayContractError, match="reset or unusable"):
        engine().run([*book(0, 0), *second], [open_long()], utc_day_ids=[0])


@pytest.mark.parametrize("position", [0, 1])
def test_gap_marker_clears_the_state_of_an_instrument_that_is_not_held(position: int) -> None:
    channel = (Channel.BOOK_TICKER, Channel.MARK_PRICE)[position]
    lost = market_event(SECOND, channel, "BTCUSDT", None, 1, available=False, ready=False, gap=True)
    signals = [
        signal("lost", SECOND, ENTER, Side.LONG),
        signal("restored", 2 * SECOND, ENTER, Side.LONG),
    ]
    rows = [*book(0, 0), lost, book(2 * SECOND, 2)[position]]
    result = engine().run(rows, signals, utc_day_ids=[0])
    assert [row.status for row in result.signals] == [
        SignalStatus.DATA_NOT_READY,
        SignalStatus.EXECUTED,
    ]


@pytest.mark.parametrize("flags", [{"row_excluded": True}, {"replay_quality": ReplayQuality.FAIL}])
def test_both_quote_adapters_refuse_a_rejected_event(flags: dict) -> None:
    good = book(0, 0)[0]
    bad = replace(good, quality=replace(good.quality, **flags))
    observation = observe_quote(good)
    assert observation is not None
    assert executable_quote_from_event(good) == observation.quote
    assert observe_quote(bad) is None
    with pytest.raises(ReplayContractError, match="usable stream"):
        executable_quote_from_event(bad)


# Quotes inside one timestamp


def test_orders_see_the_last_quote_of_their_timestamp_and_nothing_later() -> None:
    rows = [
        quote(0, 109.8, 110.0, 0),
        quote(0, 99.8, 100.0, 1),
        mark(0, 99.9, 0),
        quote(1, 89.8, 90.0, 2),
    ]
    trade = engine().run(rows, [open_long()], utc_day_ids=[0]).trades[0]
    assert trade.entry_price == pytest.approx(100.0)
    assert trade.exit_price == pytest.approx(89.8)


# Locked and crossed books


@pytest.mark.parametrize(("bid", "ask"), [(50.0, 50.0), (50.1, 50.0)])
def test_locked_or_crossed_book_elsewhere_is_ignored(bid: float, ask: float) -> None:
    rows = [*book(0, 0), *book(SECOND, 1)]
    signals = [open_long(), close(SECOND)]
    foreign = quote(SECOND, bid, ask, 0, "ETHUSDT")
    assert engine().run([*rows, foreign], signals, utc_day_ids=[0]) == engine().run(
        rows, signals, utc_day_ids=[0]
    )


def test_locked_book_makes_the_instrument_unavailable_until_the_next_valid_quote() -> None:
    rows = [
        *book(0, 0),
        quote(SECOND, 100.0, 100.0, 1),
        mark(SECOND, 100.0, 1),
        quote(2 * SECOND, 99.8, 100.0, 2),
    ]
    signals = [
        signal("locked", SECOND, ENTER, Side.LONG),
        signal("valid", 2 * SECOND, ENTER, Side.LONG),
    ]
    result = engine().run(rows, signals, utc_day_ids=[0])
    assert [row.status for row in result.signals] == [
        SignalStatus.DATA_NOT_READY,
        SignalStatus.EXECUTED,
    ]


def test_locked_quality_flag_is_honoured() -> None:
    first, price = book(0, 0)
    flagged = replace(first, quality=replace(first.quality, locked=True))
    result = engine().run([flagged, price], [open_long()], utc_day_ids=[0])
    assert result.signals[0].status is SignalStatus.DATA_NOT_READY


def test_locked_book_of_the_held_instrument_invalidates_the_run() -> None:
    rows = [*book(0, 0), quote(SECOND, 100.0, 100.0, 1), *book(2 * SECOND, 2)]
    with pytest.raises(ReplayContractError, match="POST_ENTRY_ACCOUNTING_GAP: locked or crossed"):
        engine().run(rows, [open_long()], utc_day_ids=[0])


def test_locked_quote_replaced_within_its_timestamp_is_never_seen() -> None:
    rows = [*book(0, 0), quote(SECOND, 100.0, 100.0, 1), *book(SECOND, 2)]
    result = engine().run(rows, [open_long(), close(SECOND)], utc_day_ids=[0])
    assert result.signals[1].status is SignalStatus.EXECUTED


# Maximum holding time and the end of the data


def test_rejected_entry_does_not_schedule_a_deadline() -> None:
    at = DAY - 10 * SECOND
    result = engine(max_holding_ns=60 * SECOND).run(
        [mark(at, 100.0, 0)], [open_long(at)], utc_day_ids=[0]
    )
    assert result.signals[0].status is SignalStatus.DATA_NOT_READY


def test_position_open_at_the_end_of_the_data_closes_there() -> None:
    # A maximum holding time beyond the end does not matter, however far away it is.
    rows = [*book(0, 0), *book(5 * SECOND, 1)]
    for max_holding_ns in (None, 15 * SECOND, 15 * SECOND + 1, 2 * DAY):
        result = engine(max_holding_ns=max_holding_ns).run(rows, [open_long()], utc_day_ids=[0])
        trade = result.trades[0]
        assert (trade.exit_reason, trade.exit_time_ns) == ("END_OF_REPLAY", 5 * SECOND)


@pytest.mark.parametrize("position", [0, 1])
def test_declared_age_counts_at_the_end_of_the_run(position: int) -> None:
    def run(age_ms: float) -> ReplayResult:
        rows = book(0, 0)
        rows[position] = replace(rows[position], channel_age_ms=age_ms)
        rows += book(9 * SECOND, 0, "ETHUSDT")
        return engine(max_holding_ns=60 * SECOND).run(rows, [open_long()], utc_day_ids=[0])

    assert run(1_000.0).trades[0].exit_time_ns == 9 * SECOND
    with pytest.raises(ReplayContractError, match="stop before the run ends"):
        run(1_000.1)


def test_deadline_between_events_fires_at_the_deadline_once() -> None:
    rows = [event for step in range(5) for event in book(4 * step * SECOND, step)]
    signals = [open_long(), signal("again", 8 * SECOND, ENTER, Side.LONG)]
    result = engine(max_holding_ns=6 * SECOND).run(rows, signals, utc_day_ids=[0])
    assert [(trade.exit_reason, trade.exit_time_ns) for trade in result.trades] == [
        ("MAX_HOLD", 6 * SECOND),
        ("MAX_HOLD", 14 * SECOND),
    ]


def test_late_exit_signal_cannot_extend_the_maximum_holding_time() -> None:
    result = engine(max_holding_ns=6 * SECOND).run(
        [*book(0, 0), *book(5 * SECOND, 1)], [open_long(), close(7 * SECOND)], utc_day_ids=[0]
    )
    assert result.trades[0].exit_time_ns == 6 * SECOND
    assert result.trades[0].exit_reason == "MAX_HOLD"
    assert result.signals[1].status is SignalStatus.NO_POSITION


def test_deadline_on_an_undeclared_day_is_rejected() -> None:
    rows = [*book(0, 0), *book(2 * DAY, 1)]
    with pytest.raises(ReplayContractError, match="absent"):
        engine(max_age_ns=3 * DAY, max_holding_ns=DAY).run(rows, [open_long()], utc_day_ids=[0, 2])


# Signals and configuration


def test_exit_for_the_other_side_does_not_close_the_position() -> None:
    rows = [*book(0, 0), *book(SECOND, 1), *book(2 * SECOND, 2)]
    signals = [
        open_long(),
        signal("wrong", SECOND, EXIT, Side.SHORT),
        signal("right", 2 * SECOND, EXIT, Side.LONG),
    ]
    result = engine().run(rows, signals, utc_day_ids=[0])
    assert [row.status for row in result.signals] == [
        SignalStatus.EXECUTED,
        SignalStatus.POSITION_MISMATCH,
        SignalStatus.EXECUTED,
    ]
    assert result.trades[0].exit_time_ns == 2 * SECOND


def test_exit_for_another_instrument_does_not_close_the_position() -> None:
    rows = [*book(0, 0), *book(SECOND, 1)]
    signals = [open_long(), signal("other", SECOND, EXIT, None, symbol="ETHUSDT")]
    result = engine().run(rows, signals, utc_day_ids=[0])
    assert result.signals[1].status is SignalStatus.POSITION_MISMATCH
    assert result.trades[0].exit_reason == "END_OF_REPLAY"


def test_open_position_at_the_end_raises_when_closing_is_disabled() -> None:
    replay = ReplayEngine(replay=ReplayPolicy(close_open_position_at_end=False))
    with pytest.raises(ReplayContractError, match="ended with an open position"):
        replay.run(book(0, 0), [open_long()], utc_day_ids=[0])
    # A stream that died is reported as such, whatever the policy for a normal end is.
    longer = [*book(0, 0), *book(60 * SECOND, 0, "ETHUSDT")]
    with pytest.raises(ReplayContractError, match="POST_ENTRY_ACCOUNTING_GAP"):
        replay.run(longer, [open_long()], utc_day_ids=[0])


@pytest.mark.parametrize(
    "risk",
    [
        FixedFractionRisk(margin_fraction=1.0),
        AdaptiveConfidenceRisk(maximum_margin_fraction=1.0),
        FixedFractionRisk(margin_fraction=0.9, leverage=500.0, max_notional_usd=1e9),
    ],
)
def test_sizing_that_cannot_pay_the_entry_fee_is_rejected_at_construction(risk) -> None:
    with pytest.raises(ReplayContractError, match="no equity for the entry fee"):
        ReplayEngine(risk=risk)


def test_notional_cap_counts_when_the_entry_fee_is_checked() -> None:
    risk = FixedFractionRisk(margin_fraction=0.99, leverage=25.0, max_notional_usd=10_000.0)
    large = ReplayEngine(risk=risk, replay=ReplayPolicy(starting_equity_usd=1e6))
    # The cap limits the fee to 10,000 * 0.0005 = 5 USD while 1% of the equity is free.
    trade = large.run(book(0, 0), [open_long()], utc_day_ids=[0]).trades[0]
    assert trade.entry_fee_usd == pytest.approx(5.0)

    # 1% of 600 USD pays the fee, but after a loss of more than 200 USD 1% of the rest does not.
    small = ReplayEngine(risk=risk, replay=ReplayPolicy(starting_equity_usd=600.0))
    rows = [*book(0, 0), quote(SECOND, 98.0, 98.2, 1), mark(SECOND, 99.9, 1)]
    signals = [open_long(), close(SECOND), signal("again", SECOND, ENTER, Side.LONG)]
    result = small.run(rows, signals, utc_day_ids=[0])
    assert result.trades[0].entry_fee_usd == pytest.approx(5.0)
    assert 0.0 < result.trades[0].equity_after_usd < 400.0
    assert {row.signal_id: row.status for row in result.signals}["again"] is (
        SignalStatus.RISK_REJECTED
    )
    with pytest.raises(ReplayContractError, match="no equity for the entry fee"):
        ReplayEngine(risk=risk, replay=ReplayPolicy(starting_equity_usd=499.0))


def test_full_margin_fraction_is_usable_without_an_entry_fee() -> None:
    result = ReplayEngine(
        execution=ExecutionPolicy(entry_fee_rate=0.0),
        risk=FixedFractionRisk(margin_fraction=1.0, max_notional_usd=1e12),
    ).run(book(0, 0), [open_long()], utc_day_ids=[0])
    assert result.trades[0].margin_usd == 10_000.0


@pytest.mark.parametrize("field", ["action", "side", "market_type"])
def test_plain_strings_are_rejected_in_signals(field: str) -> None:
    with pytest.raises(ReplayContractError, match=field):
        replace(open_long(), **{field: str(getattr(open_long(), field))})


def test_plain_strings_are_rejected_in_fill_functions() -> None:
    executable = ExecutableQuote("BINANCE", MarketType.PERPETUAL, "BTCUSDT", 0, 99.0, 101.0)
    for call in (
        lambda: entry_fill_price("LONG", executable, ExecutionPolicy()),
        lambda: exit_fill_price("SHORT", executable, ExecutionPolicy()),
        lambda: linear_gross_pnl("LONG", 1.0, 1.0, 1.0),
    ):
        with pytest.raises(ReplayContractError, match="Side enum"):
            call()
    with pytest.raises(ReplayContractError, match="market_type"):
        replace(executable, market_type="perpetual")


@pytest.mark.parametrize(
    ("market", "side"),
    [
        (MarketType.INVERSE_PERPETUAL, Side.LONG),
        (MarketType.UNKNOWN, Side.LONG),
        (MarketType.SPOT, Side.SHORT),
    ],
)
def test_markets_without_linear_accounting_are_rejected(market: MarketType, side: Side) -> None:
    rows = [replace(row, market_type=market) for row in book(0, 0)]
    intent = replace(open_long(), market_type=market, side=side)
    with pytest.raises(UnsupportedMarketError):
        engine().run(rows, [intent], utc_day_ids=[0])
    executable = ExecutableQuote("BINANCE", market, "BTCUSDT", 0, 99.0, 101.0)
    with pytest.raises(UnsupportedMarketError):
        round_trip_utility(side, executable, executable, 100.0, ExecutionPolicy())


def test_spot_is_long_only_and_unlevered() -> None:
    rows = [replace(row, market_type=MarketType.SPOT) for row in book(0, 0)]
    intent = replace(open_long(), market_type=MarketType.SPOT)
    result = ReplayEngine().run(rows, [intent], utc_day_ids=[0])
    assert result.signals[0].status is SignalStatus.EXECUTED
    with pytest.raises(UnsupportedMarketError, match="leveraged SPOT"):
        engine().run(rows, [intent], utc_day_ids=[0])


# Ledger


def test_liquidation_threshold_is_inclusive() -> None:
    # Margin 50 and quantity 5 from 100: at mark 90 the collateral is exactly 0 = maintenance.
    replay = ReplayEngine(
        execution=ExecutionPolicy(0.0, 0.0, 0.0, 0.0),
        risk=FixedFractionRisk(0.2, 10.0, 1e9, 0.0),
        replay=ReplayPolicy(starting_equity_usd=250.0),
    )
    rows = [quote(0, 99.8, 100.0, 0), mark(0, 100.0, 0), quote(SECOND, 99.8, 100.0, 1)]
    trade = replay.run([*rows, mark(SECOND, 90.0, 1)], [open_long()], utc_day_ids=[0]).trades[0]
    assert (trade.exit_reason, trade.net_pnl_usd) == ("LIQUIDATION", -50.0)


def test_losing_everything_ends_at_exactly_zero_and_stops_trading() -> None:
    # Margin is equity / 1.1 and the fee is a tenth of it: together the whole account.
    replay = ReplayEngine(
        execution=ExecutionPolicy(entry_fee_rate=0.01),
        risk=FixedFractionRisk(margin_fraction=1.0 / 1.1, leverage=10.0, max_notional_usd=1e12),
        replay=ReplayPolicy(starting_equity_usd=333.33),
    )
    rows = [*book(0, 0), quote(SECOND, 49.8, 50.0, 1), mark(SECOND, 50.0, 1), *book(2 * SECOND, 2)]
    signals = [open_long(), signal("again", 2 * SECOND, ENTER, Side.LONG)]
    result = replay.run(rows, signals, utc_day_ids=[0])
    assert result.trades[0].exit_reason == "LIQUIDATION"
    assert result.metrics.ending_equity_usd == 0.0
    assert result.signals[1].status is SignalStatus.STOPPED
    assert result.metrics.max_marked_equity_drawdown_fraction == pytest.approx(1.0)


def test_event_on_the_12h_boundary_belongs_to_the_second_block() -> None:
    rows = [*book(HALF_DAY, 0), *book(HALF_DAY + SECOND, 1)]
    result = engine().run(rows, [open_long(HALF_DAY), close(HALF_DAY + SECOND)], utc_day_ids=[0])
    first, second = result.blocks_12h
    assert (first.entries, first.pnl_usd) == (0, 0.0)
    assert second.entries == 1
    assert second.pnl_usd == pytest.approx(result.metrics.total_pnl_usd)
    assert result.metrics.total_pnl_usd < 0.0


@pytest.mark.parametrize("starting_equity", [1e4, 1e8, 1e10])
def test_ledger_reconciles_at_any_equity(starting_equity: float) -> None:
    generator = random.Random(1)
    price = 100.0
    rows, signals = [], []
    for step in range(400):
        price *= 1.0 + generator.uniform(-0.002, 0.002)
        rows += [
            quote(step * SECOND, price - 0.01, price + 0.01, step),
            mark(step * SECOND, price, step),
        ]
        entering = step % 2 == 0
        signals.append(
            signal(
                f"s{step}",
                step * SECOND,
                ENTER if entering else EXIT,
                Side.LONG if entering else None,
            )
        )
    result = ReplayEngine(
        risk=FixedFractionRisk(max_notional_usd=1e12),
        replay=ReplayPolicy(starting_equity_usd=starting_equity),
    ).run(rows, signals, utc_day_ids=[0])
    assert result.metrics.trades == 200


@pytest.mark.parametrize(
    ("target", "message"),
    [
        ("costs", "trade costs"),
        ("trades", "trade ledger"),
        ("blocks", "12-hour blocks"),
    ],
)
def test_a_one_cent_error_is_detected_in_a_large_ledger(target: str, message: str) -> None:
    result = ReplayEngine(replay=ReplayPolicy(starting_equity_usd=1e9)).run(
        [*book(0, 0), *book(SECOND, 1)], [open_long(), close(SECOND)], utc_day_ids=[0]
    )
    trades, blocks = list(result.trades), result.blocks_12h
    if target == "costs":
        trades = [replace(trades[0], absorbed_loss_usd=0.01)]
    elif target == "trades":
        trades = [
            replace(trades[0], net_pnl_usd=trades[0].net_pnl_usd + 0.01, absorbed_loss_usd=0.01)
        ]
    else:
        blocks = (replace(blocks[0], pnl_usd=blocks[0].pnl_usd + 0.01), blocks[1])
    metrics = result.metrics
    points = list(result.marked_equity)
    _validate_accounting(
        metrics.ending_equity_usd,
        metrics.starting_equity_usd,
        list(result.trades),
        result.blocks_12h,
        points,
    )
    with pytest.raises(ReplayContractError, match=message):
        _validate_accounting(
            metrics.ending_equity_usd, metrics.starting_equity_usd, trades, blocks, points
        )


def test_isolated_margin_invariants_hold_on_random_paths() -> None:
    generator = random.Random(20)
    outcomes: set[str] = set()
    absorbed = 0
    for _ in range(200):
        price = 100.0
        rows, signals = [], []
        for step in range(30):
            price *= 1.0 + generator.uniform(-0.03, 0.03)
            lag = 1.0 + generator.uniform(-0.03, 0.03)
            half_spread = generator.uniform(0.01, 0.1)
            rows += [
                quote(step * SECOND, price - half_spread, price + half_spread, step),
                mark(step * SECOND, price * lag, step),
            ]
            entering = generator.random() < 0.7
            signals.append(
                signal(
                    f"s{step}",
                    step * SECOND,
                    ENTER if entering else EXIT,
                    generator.choice(list(Side)) if entering else None,
                )
            )
        result = ReplayEngine(
            execution=ExecutionPolicy(slippage_bps=generator.uniform(0.0, 20.0)),
            risk=FixedFractionRisk(
                margin_fraction=generator.uniform(0.2, 0.9),
                leverage=generator.choice([5.0, 20.0, 50.0]),
                max_notional_usd=1e9,
            ),
            replay=ReplayPolicy(max_holding_ns=generator.choice([None, 5 * SECOND])),
        ).run(rows, signals, utc_day_ids=[0])
        assert 0.0 <= result.metrics.max_marked_equity_drawdown_fraction <= 1.0
        for trade in result.trades:
            floor = trade.equity_before_usd - trade.margin_usd - trade.entry_fee_usd
            path = [
                point.equity_marked_usd
                for point in result.marked_equity
                if point.side is not None
                and trade.entry_time_ns < point.timestamp_ns < trade.exit_time_ns
            ]
            assert min([*path, trade.equity_after_usd]) >= floor - 1e-9
            assert trade.equity_after_usd >= 0.0
            assert trade.absorbed_loss_usd >= 0.0
            assert (
                trade.gross_pnl_usd
                - trade.entry_fee_usd
                - trade.exit_fee_usd
                + trade.absorbed_loss_usd
            ) == pytest.approx(trade.net_pnl_usd, abs=1e-9)
            assert not trade.liquidated or trade.net_pnl_usd < 0.0
            outcomes.add(trade.exit_reason)
            absorbed += trade.absorbed_loss_usd > 0.0
        assert result.metrics.absorbed_loss_usd == pytest.approx(
            sum(trade.absorbed_loss_usd for trade in result.trades)
        )
    assert outcomes == {"LIQUIDATION", "MAX_HOLD", "SIGNAL_EXIT", "END_OF_REPLAY"}
    assert absorbed > 0
