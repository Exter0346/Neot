from __future__ import annotations

from dataclasses import replace

import pytest

from neot.data.canonical_events import build_event
from neot.data.contracts import Channel, ContractError, MarketType, Provenance, TimeBasis
from neot.simulation.replay import (
    ExecutableQuote,
    ExecutionPolicy,
    ReplayContractError,
    ReplayEngine,
    ReplayPolicy,
    Side,
    Signal,
    SignalAction,
    SignalStatus,
    round_trip_utility,
)

SECOND = 1_000_000_000


def event(
    timestamp_ns: int,
    channel: Channel,
    payload: dict[str, float] | None,
    order: int,
    *,
    available: bool = True,
    ready: bool = True,
    gap: bool = False,
) -> object:
    provenance = Provenance(
        source_id="compatibility",
        revision="v1",
        remote_path=f"stream/{channel.value}",
        sha256="c" * 64,
        raw_row_index=order,
        time_basis=TimeBasis.HISTORICAL_EVENT_TIME,
    )
    return build_event(
        exchange="BINANCE",
        market_type=MarketType.PERPETUAL,
        canonical_symbol="BTCUSDT",
        exchange_symbol="BTCUSDT",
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
        receive_time_ns=timestamp_ns + 99 * SECOND,
    )


def quote(timestamp_ns: int, bid: float, ask: float, order: int) -> object:
    return event(
        timestamp_ns,
        Channel.BOOK_TICKER,
        {"bid_price": bid, "ask_price": ask},
        order,
    )


def mark(timestamp_ns: int, price: float, order: int) -> object:
    return event(timestamp_ns, Channel.MARK_PRICE, {"mark_price": price}, order)


def signal(signal_id: str, timestamp_ns: int, action: SignalAction) -> Signal:
    return Signal(
        signal_id,
        timestamp_ns,
        "BINANCE",
        MarketType.PERPETUAL,
        "BTCUSDT",
        action,
        Side.LONG if action is SignalAction.ENTER else None,
    )


def test_shuffled_input_produces_byte_equivalent_accounting_values() -> None:
    rows = [
        quote(0, 99.8, 100.0, 0),
        mark(0, 99.9, 0),
        quote(SECOND, 100.8, 101.0, 1),
        mark(SECOND, 100.9, 1),
    ]
    signals = [signal("open", 0, SignalAction.ENTER), signal("exit", SECOND, SignalAction.EXIT)]
    first = ReplayEngine().run(rows, signals, utc_day_ids=[0])
    second = ReplayEngine().run(reversed(rows), reversed(signals), utc_day_ids=[0])
    assert first.metrics == second.metrics
    assert first.trades == second.trades
    assert first.signals == second.signals
    assert first.blocks_12h == second.blocks_12h


def test_receive_time_never_changes_replay_order() -> None:
    early = quote(0, 99.8, 100.0, 0)
    later = quote(SECOND, 100.8, 101.0, 1)
    assert hasattr(early, "receive_time_ns") and hasattr(later, "receive_time_ns")
    changed = [
        replace(early, receive_time_ns=10_000 * SECOND),
        replace(later, receive_time_ns=0),
        mark(0, 99.9, 0),
        mark(SECOND, 100.9, 1),
    ]
    signals = [signal("open", 0, SignalAction.ENTER), signal("exit", SECOND, SignalAction.EXIT)]
    result = ReplayEngine().run(changed, signals, utc_day_ids=[0])
    assert result.trades[0].entry_time_ns == 0
    assert result.trades[0].exit_time_ns == SECOND


def test_unavailable_contract_cannot_carry_zero_payload() -> None:
    with pytest.raises(ContractError, match="payload=None"):
        event(
            0,
            Channel.BOOK_TICKER,
            {"bid_price": 0.0, "ask_price": 0.0},
            0,
            available=False,
            ready=False,
        )


def test_gap_clears_quote_until_new_ready_event() -> None:
    gap = event(
        SECOND,
        Channel.BOOK_TICKER,
        None,
        1,
        available=False,
        ready=False,
        gap=True,
    )
    rows = [quote(0, 99.8, 100.0, 0), mark(0, 99.9, 0), gap, mark(2 * SECOND, 100.0, 1)]
    result = ReplayEngine(
        execution=ExecutionPolicy(max_quote_age_ns=10 * SECOND, max_mark_age_ns=10 * SECOND)
    ).run(rows, [signal("open", 2 * SECOND, SignalAction.ENTER)], utc_day_ids=[0])
    assert result.signals[0].status is SignalStatus.DATA_NOT_READY

    restored = [*rows, quote(2 * SECOND, 99.9, 100.1, 2)]
    result = ReplayEngine(
        execution=ExecutionPolicy(max_quote_age_ns=10 * SECOND, max_mark_age_ns=10 * SECOND)
    ).run(restored, [signal("open", 2 * SECOND, SignalAction.ENTER)], utc_day_ids=[0])
    assert result.signals[0].status is SignalStatus.EXECUTED


def test_open_position_never_survives_canonical_reset() -> None:
    reset = event(
        SECOND,
        Channel.BOOK_TICKER,
        None,
        1,
        available=False,
        ready=False,
        gap=True,
    )
    with pytest.raises(ReplayContractError, match="canonical stream reset"):
        ReplayEngine().run(
            [quote(0, 99.8, 100.0, 0), mark(0, 99.9, 0), reset],
            [signal("open", 0, SignalAction.ENTER)],
            utc_day_ids=[0],
        )


def test_round_trip_contract_matches_replay_trade() -> None:
    policy = ExecutionPolicy(
        entry_fee_rate=0.0005,
        exit_fee_rate=0.0005,
        slippage_bps=2.0,
        max_quote_age_ns=2 * SECOND,
        max_mark_age_ns=2 * SECOND,
    )
    rows = [
        quote(0, 99.8, 100.0, 0),
        mark(0, 99.9, 0),
        quote(SECOND, 100.8, 101.0, 1),
        mark(SECOND, 100.9, 1),
    ]
    signals = [signal("open", 0, SignalAction.ENTER), signal("exit", SECOND, SignalAction.EXIT)]
    result = ReplayEngine(execution=policy).run(rows, signals, utc_day_ids=[0])
    trade = result.trades[0]
    expected = round_trip_utility(
        Side.LONG,
        ExecutableQuote("BINANCE", MarketType.PERPETUAL, "BTCUSDT", 0, 99.8, 100.0),
        ExecutableQuote("BINANCE", MarketType.PERPETUAL, "BTCUSDT", SECOND, 100.8, 101.0),
        trade.entry_notional_usd,
        policy,
    )
    assert trade.net_pnl_usd == pytest.approx(expected)


def test_max_hold_is_scheduled_without_an_exit_signal() -> None:
    rows = [
        quote(0, 99.8, 100.0, 0),
        mark(0, 99.9, 0),
        quote(SECOND, 100.8, 101.0, 1),
        mark(SECOND, 100.9, 1),
    ]
    replay = ReplayEngine(
        execution=ExecutionPolicy(
            max_quote_age_ns=2 * SECOND,
            max_mark_age_ns=2 * SECOND,
        ),
        replay=ReplayPolicy(max_holding_ns=SECOND),
    )
    result = replay.run(rows, [signal("open", 0, SignalAction.ENTER)], utc_day_ids=[0])
    assert result.trades[0].exit_time_ns == SECOND
    assert result.trades[0].exit_reason == "MAX_HOLD"
