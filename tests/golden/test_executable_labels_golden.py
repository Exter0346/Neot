from __future__ import annotations

import pytest

from neot.data.canonical_events import build_event
from neot.data.contracts import (
    CausalEvent,
    Channel,
    ContractError,
    MarketType,
    Provenance,
    QualityFlags,
    ReplayQuality,
)
from neot.labels.executable_utility import (
    ExecutableLabelSpec,
    Instrument,
    LabelContractError,
    ObservationPrefix,
    OutcomeSide,
    PassageOutcome,
    build_executable_labels,
    compare_same_future_outcome,
)
from neot.simulation.replay import ExecutionPolicy

SECOND = 1_000_000_000
INSTRUMENT = Instrument("BINANCE", MarketType.PERPETUAL, "BTCUSDT")


def event(
    timestamp_ns: int,
    bid: float | None,
    ask: float | None,
    order: int,
    *,
    channel: Channel = Channel.BOOK_TICKER,
    available: bool = True,
    ready: bool = True,
    gap: bool = False,
) -> CausalEvent:
    payload = None if bid is None else {"bid_price": bid, "ask_price": ask}
    return build_event(
        exchange="BINANCE",
        market_type=MarketType.PERPETUAL,
        canonical_symbol="BTCUSDT",
        exchange_symbol="BTCUSDT",
        exchange_event_time_ns=timestamp_ns,
        source_order=order,
        channel=channel,
        provenance=Provenance(
            "synthetic",
            "v1",
            f"BTCUSDT/{channel.value}",
            "b" * 64,
            order,
        ),
        payload=payload,
        available=available,
        ready=ready,
        age_ms=0.0 if available else None,
        gap_before=gap,
        reset_required=gap,
        quality=QualityFlags(
            replay_quality=ReplayQuality.DEGRADED if gap else ReplayQuality.PASS,
            crossed=False if payload else None,
        ),
    )


def spec(**changes: float | int) -> ExecutableLabelSpec:
    values: dict[str, float | int] = {
        "horizon_ns": 10 * SECOND,
        "notional_usd": 1_000.0,
        "barrier_bps": 50.0,
    }
    values.update(changes)
    return ExecutableLabelSpec(**values)


def policy(**changes: float | int) -> ExecutionPolicy:
    values: dict[str, float | int] = {
        "entry_fee_rate": 0.0,
        "exit_fee_rate": 0.0,
        "liquidation_fee_rate": 0.0,
        "slippage_bps": 0.0,
        "max_quote_age_ns": 10 * SECOND,
        "max_mark_age_ns": 10 * SECOND,
    }
    values.update(changes)
    return ExecutionPolicy(**values)


def labels(
    rows: list[CausalEvent],
    *,
    label_spec: ExecutableLabelSpec | None = None,
    execution: ExecutionPolicy | None = None,
    observation: ObservationPrefix | None = None,
):
    return build_executable_labels(
        rows,
        observation=observation or ObservationPrefix(0),
        instrument=INSTRUMENT,
        spec=label_spec or spec(),
        execution=execution or policy(),
    )


def test_01_terminal_long_uses_entry_ask_and_exit_bid() -> None:
    result = labels([event(0, 99.9, 100.1, 0), event(10 * SECOND, 101.0, 101.2, 1)])
    assert result.terminal.side is OutcomeSide.LONG
    assert result.terminal.long_utility_usd == pytest.approx(8.991008991)


def test_02_terminal_short_uses_entry_bid_and_exit_ask() -> None:
    result = labels([event(0, 100.0, 100.2, 0), event(10 * SECOND, 98.0, 98.2, 1)])
    assert result.terminal.side is OutcomeSide.SHORT
    assert result.terminal.short_utility_usd == pytest.approx(18.0)


def test_03_round_trip_fees_can_turn_small_move_into_skip() -> None:
    result = labels(
        [event(0, 99.9, 100.0, 0), event(10 * SECOND, 100.05, 100.15, 1)],
        execution=policy(entry_fee_rate=0.001, exit_fee_rate=0.001),
    )
    assert result.terminal.side is OutcomeSide.SKIP
    assert max(result.terminal.long_utility_bps, result.terminal.short_utility_bps) < 0


def test_04_adverse_slippage_reduces_both_sides() -> None:
    rows = [event(0, 99.9, 100.1, 0), event(10 * SECOND, 101.0, 101.2, 1)]
    clean = labels(rows)
    slipped = labels(rows, execution=policy(slippage_bps=5.0))
    assert slipped.terminal.long_utility_bps < clean.terminal.long_utility_bps
    assert slipped.terminal.short_utility_bps < clean.terminal.short_utility_bps


def test_05_long_barrier_first() -> None:
    result = labels(
        [
            event(0, 99.9, 100.1, 0),
            event(5 * SECOND, 101.0, 101.2, 1),
            event(10 * SECOND, 100.0, 100.2, 2),
        ]
    )
    assert result.first_passage.outcome is PassageOutcome.LONG_FIRST
    assert result.first_passage.elapsed_ns == 5 * SECOND


def test_06_short_barrier_first() -> None:
    result = labels(
        [
            event(0, 100.0, 100.2, 0),
            event(5 * SECOND, 98.8, 99.0, 1),
            event(10 * SECOND, 100.0, 100.2, 2),
        ]
    )
    assert result.first_passage.outcome is PassageOutcome.SHORT_FIRST


def test_07_no_barrier_hit_is_censored() -> None:
    result = labels(
        [
            event(0, 99.9, 100.1, 0),
            event(5 * SECOND, 100.0, 100.2, 1),
            event(10 * SECOND, 99.9, 100.1, 2),
        ]
    )
    assert result.first_passage.outcome is PassageOutcome.NO_HIT
    assert result.first_passage.hit_time_ns is None


def test_08_only_the_last_quote_of_a_timestamp_is_executable() -> None:
    # The 101.2/101.4 quote would pay LONG but is replaced within its own timestamp.
    # SHORT: (99.9 - 98.8) / 99.9 = 110.11 bps at the last quote.
    result = labels(
        [
            event(0, 99.9, 100.1, 0),
            event(5 * SECOND, 101.2, 101.4, 1),
            event(5 * SECOND, 98.6, 98.8, 2),
            event(10 * SECOND, 99.9, 100.1, 3),
        ]
    )
    assert result.first_passage.outcome is PassageOutcome.SHORT_FIRST
    assert result.first_passage.long_hit_time_ns is None
    assert result.first_passage.short_hit_time_ns == 5 * SECOND
    assert result.first_passage.short_peak_bps == pytest.approx(110.11011011011011)


def test_09_input_order_does_not_change_outcome() -> None:
    rows = [
        event(0, 99.9, 100.1, 0),
        event(5 * SECOND, 101.0, 101.2, 1),
        event(10 * SECOND, 101.5, 101.7, 2),
    ]
    assert labels(rows) == labels(list(reversed(rows)))


def test_10_gap_fails_closed_instead_of_using_stale_quote() -> None:
    rows = [
        event(0, 99.9, 100.1, 0),
        event(5 * SECOND, None, None, 1, available=False, ready=False, gap=True),
        event(10 * SECOND, 101.0, 101.2, 2),
    ]
    with pytest.raises(LabelContractError, match="gap/reset"):
        labels(rows)


def test_11_stale_terminal_quote_fails_closed() -> None:
    with pytest.raises(LabelContractError, match="stale"):
        labels(
            [event(0, 99.9, 100.1, 0), event(5 * SECOND, 101.0, 101.2, 1)],
            execution=policy(max_quote_age_ns=2 * SECOND),
        )


def test_12_ready_quote_without_payload_is_rejected() -> None:
    with pytest.raises(ValueError, match=r"requires (a )?payload"):
        labels([event(0, None, None, 0), event(10 * SECOND, 101.0, 101.2, 1)])


def test_13_ohlc_high_low_are_never_used_as_executable_path() -> None:
    candle = build_event(
        exchange="BINANCE",
        market_type=MarketType.PERPETUAL,
        canonical_symbol="BTCUSDT",
        exchange_symbol="BTCUSDT",
        exchange_event_time_ns=10 * SECOND,
        source_order=0,
        channel=Channel.CANDLE,
        provenance=Provenance("synthetic", "v1", "BTCUSDT/candle", "c" * 64, 0),
        payload={
            "window_start_ns": 0,
            "window_end_ns": 10 * SECOND,
            "open": 100.0,
            "high": 110.0,
            "low": 90.0,
            "close": 100.0,
        },
        available=True,
        ready=True,
        age_ms=0.0,
    )
    with pytest.raises(LabelContractError, match="no canonical BOOK_TICKER"):
        labels([candle])


def test_14_future_feature_timestamp_is_rejected() -> None:
    with pytest.raises(LabelContractError, match="future information"):
        ObservationPrefix(SECOND, feature_event_times_ns=(2 * SECOND,))


def test_15_same_future_outcome_accepts_different_causal_feature_prefixes() -> None:
    rows = [event(0, 99.9, 100.1, 0), event(10 * SECOND, 101.0, 101.2, 1)]
    left = labels(rows, observation=ObservationPrefix(0))
    right = labels(rows, observation=ObservationPrefix(0, feature_event_times_ns=(0,)))
    comparison = compare_same_future_outcome(left, right)
    assert comparison.identical_terminal
    assert comparison.identical_first_passage


def test_16_same_future_outcome_rejects_different_horizon() -> None:
    rows = [
        event(0, 99.9, 100.1, 0),
        event(9 * SECOND, 100.5, 100.7, 1),
        event(10 * SECOND, 101.0, 101.2, 2),
    ]
    left = labels(rows)
    right = labels(rows, label_spec=spec(horizon_ns=9 * SECOND))
    with pytest.raises(LabelContractError, match="identical outcome keys"):
        compare_same_future_outcome(left, right)


def test_17_entry_delay_changes_entry_but_not_observation_boundary() -> None:
    rows = [
        event(0, 99.9, 100.1, 0),
        event(SECOND, 100.9, 101.1, 1),
        event(11 * SECOND, 102.0, 102.2, 2),
    ]
    result = labels(rows, label_spec=spec(entry_delay_ns=SECOND))
    assert result.outcome_key.decision_time_ns == 0
    assert result.outcome_key.entry_time_ns == SECOND
    assert result.entry_quote.ask == pytest.approx(101.1)


def test_contract_rejects_nonfinite_quote_before_labeling() -> None:
    with pytest.raises((ContractError, ValueError)):
        event(0, float("nan"), 100.0, 0)
