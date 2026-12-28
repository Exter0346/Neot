"""Behavioral regressions for executable labels and their stability audits."""

from __future__ import annotations

from dataclasses import replace

import pytest
from tests.golden.test_executable_labels_golden import (
    INSTRUMENT,
    SECOND,
    event,
    labels,
    policy,
    spec,
)

from neot.data.contracts import MarketType
from neot.labels.executable_utility import (
    ExecutableLabels,
    ExecutableLabelSpec,
    Instrument,
    LabelContractError,
    ObservationPrefix,
    OutcomeSide,
    PassageOutcome,
    TerminalLabel,
    build_executable_labels,
    compare_same_future_outcome,
)
from neot.labels.stability_audit import (
    DomainObservation,
    LabelPerturbation,
    audit_label_stability,
    audit_temporal_domain_shift,
    summarize_label_instability,
)

FLAT = (99.9, 100.1)


def flat(*seconds: int) -> list:
    return [event(second * SECOND, *FLAT, order) for order, second in enumerate(seconds)]


# Data gaps and the parsed window


def test_hole_inside_the_horizon_is_unavailable_not_no_hit() -> None:
    long_horizon = spec(horizon_ns=600 * SECOND)
    with pytest.raises(LabelContractError, match="stale"):
        labels(flat(0, 600), label_spec=long_horizon)
    covered = labels(flat(*range(0, 601, 10)), label_spec=long_horizon)
    assert covered.first_passage.outcome is PassageOutcome.NO_HIT


def test_declared_age_counts_towards_a_hole() -> None:
    rows = flat(0, 10)
    aged = [replace(rows[0], channel_age_ms=1.0), rows[1]]
    assert labels(rows).first_passage.outcome is PassageOutcome.NO_HIT
    with pytest.raises(LabelContractError, match="stale"):
        labels(aged)


def test_quote_must_still_be_fresh_at_the_horizon() -> None:
    # The age limit is 10 s: a stream that dies at 5 s covers a horizon of 15 s and no more.
    covered = labels(flat(0, 5), label_spec=spec(horizon_ns=15 * SECOND))
    assert covered.first_passage.outcome is PassageOutcome.NO_HIT
    with pytest.raises(LabelContractError, match="stale"):
        labels(flat(0, 5), label_spec=spec(horizon_ns=15 * SECOND + 1))


def test_gap_marker_at_the_entry_time_counts_only_if_no_quote_follows_it() -> None:
    entry = ObservationPrefix(SECOND)
    lost = event(SECOND, None, None, 1, available=False, ready=False, gap=True)
    before, later = event(0, *FLAT, 0), event(5 * SECOND, *FLAT, 3)
    replaced = [before, lost, event(SECOND, *FLAT, 2), later]
    assert labels(replaced, observation=entry).entry_quote.timestamp_ns == SECOND
    with pytest.raises(LabelContractError, match="no executable quote: gap/reset"):
        labels([before, lost, later], observation=entry)


def test_data_outside_the_window_cannot_change_or_break_the_label() -> None:
    decision = ObservationPrefix(100 * SECOND)
    window = [
        event(99 * SECOND, *FLAT, 10),
        event(105 * SECOND, 101.0, 101.2, 11),
        event(110 * SECOND, 101.0, 101.2, 12),
    ]
    outside = [
        event(50 * SECOND, 100.0, 100.0, 1),
        event(51 * SECOND, 99.9, None, 2),
        event(99 * SECOND, 100.0, 99.0, 3),
        event(110 * SECOND + 1, 101.0, 100.0, 13),
        event(3_600 * SECOND, 0.0, 100.0, 14),
        event(3_601 * SECOND, None, None, 15, available=False, ready=False, gap=True),
    ]
    assert labels([*window, *outside], observation=decision) == labels(window, observation=decision)


def test_first_passage_reads_the_horizon_quote_and_nothing_after_it() -> None:
    at_horizon = [*flat(0, 5), event(10 * SECOND, 101.0, 101.2, 2)]
    passage = labels(at_horizon).first_passage
    assert (passage.outcome, passage.hit_time_ns) == (PassageOutcome.LONG_FIRST, 10 * SECOND)
    after_horizon = [*flat(0, 5, 10), event(10 * SECOND + 1, 101.0, 101.2, 3)]
    assert labels(after_horizon).first_passage.outcome is PassageOutcome.NO_HIT


def test_label_needs_a_quote_at_entry_and_a_wellformed_path() -> None:
    with pytest.raises(LabelContractError, match="no executable quote at requested timestamp"):
        labels(flat(5, 10))
    with pytest.raises(LabelContractError, match="ask_price"):
        labels([*flat(0), event(5 * SECOND, 99.9, None, 1), event(10 * SECOND, *FLAT, 2)])


def test_locked_book_inside_the_horizon_is_unavailable() -> None:
    rows = [*flat(0), event(5 * SECOND, 100.0, 100.0, 1), event(10 * SECOND, *FLAT, 2)]
    with pytest.raises(LabelContractError, match="locked or crossed"):
        labels(rows)


def test_reset_is_unavailable_even_when_a_quote_follows_in_the_same_timestamp() -> None:
    reset = event(5 * SECOND, None, None, 1, available=False, ready=False, gap=True)
    rows = [event(0, *FLAT, 0), reset, event(5 * SECOND, *FLAT, 2), event(10 * SECOND, *FLAT, 3)]
    with pytest.raises(LabelContractError, match="gap/reset"):
        labels(rows)


def test_quote_rejected_by_its_quality_flags_is_unavailable() -> None:
    rows = flat(0, 5, 10)
    rows[1] = replace(rows[1], quality=replace(rows[1].quality, row_excluded=True))
    with pytest.raises(LabelContractError, match="unusable quote inside the horizon"):
        labels(rows)


# Thresholds and identity


@pytest.mark.parametrize("side", ["long", "short"])
def test_barrier_is_reached_when_utility_equals_it(side: str) -> None:
    price = (101.0, 101.2) if side == "long" else (98.6, 98.8)
    rows = [*flat(0), event(5 * SECOND, *price, 1), event(10 * SECOND, *FLAT, 2)]
    peak = getattr(labels(rows).first_passage, f"{side}_peak_bps")
    passage = labels(rows, label_spec=spec(barrier_bps=peak)).first_passage
    assert passage.outcome.value == f"{side.upper()}_FIRST"
    missed = labels(rows, label_spec=spec(barrier_bps=peak * (1.0 + 1e-12))).first_passage
    assert missed.outcome is PassageOutcome.NO_HIT


def test_terminal_minimum_is_inclusive() -> None:
    rows = [*flat(0), event(10 * SECOND, 101.0, 101.2, 1)]
    best = labels(rows).terminal.long_utility_bps
    at_minimum = labels(rows, label_spec=spec(terminal_min_utility_bps=best))
    above = labels(rows, label_spec=spec(terminal_min_utility_bps=best * (1.0 + 1e-12)))
    assert at_minimum.terminal.side is OutcomeSide.LONG
    assert above.terminal.side is OutcomeSide.SKIP


@pytest.mark.parametrize("field", ["bid_price", "ask_price"])
def test_path_fingerprint_covers_prices_not_only_event_ids(field: str) -> None:
    rows = flat(0, 5, 10)
    payload = {**rows[1].payload, field: rows[1].payload[field] + 0.05}
    edited = [rows[0], replace(rows[1], payload=payload), rows[2]]
    assert [row.event_id for row in edited] == [row.event_id for row in rows]
    with pytest.raises(LabelContractError, match="identical outcome keys"):
        compare_same_future_outcome(labels(rows), labels(edited))


def test_observation_prefix_is_immutable() -> None:
    times = [0]
    prefix = ObservationPrefix(0, times, times)
    times.append(SECOND)
    assert prefix.feature_event_times_ns == (0,)
    assert prefix.feature_observed_times_ns == (0,)


@pytest.mark.parametrize(
    "market", [MarketType.INVERSE_PERPETUAL, MarketType.SPOT, MarketType.UNKNOWN]
)
def test_markets_without_two_sided_linear_accounting_are_rejected(market: MarketType) -> None:
    with pytest.raises(LabelContractError, match="no linear accounting model"):
        build_executable_labels(
            [replace(row, market_type=market) for row in flat(0, 10)],
            observation=ObservationPrefix(0),
            instrument=Instrument("BINANCE", market, "BTCUSDT"),
            spec=spec(),
            execution=policy(),
        )


# Audits


def audit(*perturbations: LabelPerturbation):
    # Entry ask 100.1. LONG pays 89.91 bps at the horizon and 59.94 bps one second earlier.
    rows = [*flat(0), event(9 * SECOND, 100.7, 100.9, 1), event(10 * SECOND, 101.0, 101.2, 2)]
    return audit_label_stability(
        rows,
        observation=ObservationPrefix(0),
        instrument=INSTRUMENT,
        baseline_spec=spec(barrier_bps=80.0, terminal_min_utility_bps=80.0),
        execution=policy(),
        perturbations=perturbations,
    )


def test_flip_rates_are_fractions_of_the_tested_perturbations() -> None:
    result = audit(
        LabelPerturbation("same"),
        LabelPerturbation("shorter", horizon_delta_ns=-SECOND),
        LabelPerturbation("cheap", exit_fee_rate=0.0001),
        LabelPerturbation("cheaper", exit_fee_rate=0.00005),
    )
    assert [row.terminal_side_changed for row in result.comparisons] == [False, True, False, False]
    assert result.terminal_flip_rate == 0.25
    assert result.first_passage_flip_rate == 0.25


def test_no_perturbations_leave_the_flip_rates_undefined() -> None:
    result = audit()
    assert result.terminal_flip_rate is None
    assert result.first_passage_flip_rate is None


def label_at(decision_ns: int, up: float, **changes: float | int) -> ExecutableLabels:
    order = decision_ns // SECOND
    rows = [
        event(decision_ns, *FLAT, order),
        event(decision_ns + 10 * SECOND, up, up + 0.2, order + 1),
    ]
    return labels(rows, label_spec=spec(**changes), observation=ObservationPrefix(decision_ns))


def test_paired_labels_must_describe_the_same_decisions() -> None:
    baseline = [label_at(0, 101.0), label_at(100 * SECOND, 99.0)]
    aligned = summarize_label_instability(baseline, {"same": list(baseline)})
    assert not aligned["same"].terminal_side_changed
    with pytest.raises(LabelContractError, match="instrument and decision time"):
        summarize_label_instability(baseline, {"reversed": baseline[::-1]})
    other = replace(
        baseline[0],
        outcome_key=replace(
            baseline[0].outcome_key,
            instrument=Instrument("BINANCE", MarketType.PERPETUAL, "ETHUSDT"),
        ),
    )
    with pytest.raises(LabelContractError, match="instrument and decision time"):
        summarize_label_instability(baseline[:1], {"other": [other]})


def observation(side: OutcomeSide, best_bps: float) -> DomainObservation:
    terminal = TerminalLabel(side, best_bps / 10.0, -10.0, best_bps, -100.0)
    return DomainObservation("synthetic", replace(label_at(0, 101.0), terminal=terminal))


def test_domain_shift_statistics_match_hand_calculation() -> None:
    # Reference utilities {0, 10, 20, 50}, candidate utilities {10, 40}.
    # Mean 25 - 20 = 5. Median 25 - 15 = 10.
    # CDF gaps: [0,10) 1/4, [10,20) 1/2 - 1/2 = 0, [20,40) 3/4 - 1/2 = 1/4, [40,50) 1 - 3/4 = 1/4.
    # KS = 1/4. Wasserstein = 10 * 1/4 + 10 * 0 + 20 * 1/4 + 10 * 1/4 = 10.
    # Sides: reference 2 LONG, 1 SHORT, 1 SKIP; candidate 1 SHORT, 1 SKIP.
    # Total variation = (|1/2 - 0| + |1/4 - 1/2| + |1/4 - 1/2|) / 2 = 1/2.
    reference = [
        observation(OutcomeSide.LONG, 50.0),
        observation(OutcomeSide.SKIP, 0.0),
        observation(OutcomeSide.LONG, 20.0),
        observation(OutcomeSide.SHORT, 10.0),
    ]
    candidate = [observation(OutcomeSide.SHORT, 40.0), observation(OutcomeSide.SKIP, 10.0)]
    report = audit_temporal_domain_shift(reference, candidate)
    assert report.best_utility_mean_delta_bps == pytest.approx(5.0)
    assert report.best_utility_median_delta_bps == pytest.approx(10.0)
    assert report.best_utility_ks == pytest.approx(0.25)
    assert report.best_utility_wasserstein_bps == pytest.approx(10.0)
    assert report.side_total_variation == pytest.approx(0.5)


@pytest.mark.parametrize(
    ("label_spec", "costs"),
    [
        (spec(horizon_ns=9 * SECOND), policy()),
        (spec(notional_usd=2_000.0), policy()),
        (spec(), policy(entry_fee_rate=0.01)),
        (spec(), policy(exit_fee_rate=0.01)),
        (spec(), policy(slippage_bps=1.0)),
    ],
)
def test_domain_shift_requires_one_label_definition(
    label_spec: ExecutableLabelSpec, costs: object
) -> None:
    rows = flat(0, 9, 10)
    reference = [DomainObservation("a", labels(rows))]
    candidate = [DomainObservation("b", labels(rows, label_spec=label_spec, execution=costs))]
    with pytest.raises(LabelContractError, match="one label definition"):
        audit_temporal_domain_shift(reference, candidate)
