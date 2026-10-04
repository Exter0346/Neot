from __future__ import annotations

from dataclasses import replace

import pytest
from tests.golden.test_executable_labels_golden import SECOND, event

from neot.data.contracts import MarketType
from neot.labels.executable_utility import (
    ExecutableLabelSpec,
    Instrument,
    LabelContractError,
    ObservationPrefix,
    build_executable_labels,
)
from neot.labels.stability_audit import (
    DomainObservation,
    LabelPerturbation,
    audit_label_stability,
    audit_temporal_domain_shift,
    summarize_label_instability,
)
from neot.simulation.replay import ExecutionPolicy

INSTRUMENT = Instrument("BINANCE", MarketType.PERPETUAL, "BTCUSDT")
BASE_SPEC = ExecutableLabelSpec(10 * SECOND, notional_usd=1_000.0, barrier_bps=50.0)
BASE_POLICY = ExecutionPolicy(
    entry_fee_rate=0.0005,
    exit_fee_rate=0.0005,
    liquidation_fee_rate=0.0005,
    slippage_bps=2.0,
    max_quote_age_ns=2 * SECOND,
    max_mark_age_ns=2 * SECOND,
)


def path(up: float = 101.2) -> list:
    return [
        event(0, 99.9, 100.1, 0),
        event(5 * SECOND, up - 0.2, up, 1),
        event(9 * SECOND, up - 0.1, up + 0.1, 2),
        event(10 * SECOND, up, up + 0.2, 3),
        event(11 * SECOND, up + 0.1, up + 0.3, 4),
    ]


def label(up: float):
    return build_executable_labels(
        path(up),
        observation=ObservationPrefix(0),
        instrument=INSTRUMENT,
        spec=BASE_SPEC,
        execution=BASE_POLICY,
    )


def test_horizon_perturbations_are_reported_separately() -> None:
    audit = audit_label_stability(
        path(),
        observation=ObservationPrefix(0),
        instrument=INSTRUMENT,
        baseline_spec=BASE_SPEC,
        execution=BASE_POLICY,
        perturbations=(
            LabelPerturbation("horizon_minus", horizon_delta_ns=-SECOND),
            LabelPerturbation("horizon_plus", horizon_delta_ns=SECOND),
        ),
    )
    assert [row.terminal_time_delta_ns for row in audit.comparisons] == [-SECOND, SECOND]
    assert all(not row.same_future_path for row in audit.comparisons)


def test_entry_delay_perturbation_moves_both_entry_and_terminal() -> None:
    audit = audit_label_stability(
        path(),
        observation=ObservationPrefix(0),
        instrument=INSTRUMENT,
        baseline_spec=BASE_SPEC,
        execution=BASE_POLICY,
        perturbations=(LabelPerturbation("delay", entry_delay_delta_ns=SECOND),),
    )
    row = audit.comparisons[0]
    assert row.entry_time_delta_ns == SECOND
    assert row.terminal_time_delta_ns == SECOND


def test_fee_perturbation_keeps_future_path_but_changes_utility() -> None:
    audit = audit_label_stability(
        path(),
        observation=ObservationPrefix(0),
        instrument=INSTRUMENT,
        baseline_spec=BASE_SPEC,
        execution=BASE_POLICY,
        perturbations=(LabelPerturbation("fees", entry_fee_rate=0.001, exit_fee_rate=0.001),),
    )
    row = audit.comparisons[0]
    assert row.same_future_path
    assert row.max_terminal_utility_delta_bps > 0.0


def test_slippage_perturbation_keeps_future_path_but_changes_utility() -> None:
    audit = audit_label_stability(
        path(),
        observation=ObservationPrefix(0),
        instrument=INSTRUMENT,
        baseline_spec=BASE_SPEC,
        execution=BASE_POLICY,
        perturbations=(LabelPerturbation("slip", slippage_bps=8.0),),
    )
    assert audit.comparisons[0].same_future_path
    assert audit.comparisons[0].max_terminal_utility_delta_bps > 10.0


def test_duplicate_perturbation_names_fail_closed() -> None:
    duplicate = LabelPerturbation("same")
    with pytest.raises(LabelContractError, match="unique"):
        audit_label_stability(
            path(),
            observation=ObservationPrefix(0),
            instrument=INSTRUMENT,
            baseline_spec=BASE_SPEC,
            execution=BASE_POLICY,
            perturbations=(duplicate, duplicate),
        )


def test_invalid_negative_perturbed_horizon_fails() -> None:
    with pytest.raises(LabelContractError, match="horizon_ns"):
        audit_label_stability(
            path(),
            observation=ObservationPrefix(0),
            instrument=INSTRUMENT,
            baseline_spec=BASE_SPEC,
            execution=BASE_POLICY,
            perturbations=(LabelPerturbation("invalid", horizon_delta_ns=-20 * SECOND),),
        )


def test_domain_shift_is_unpaired_population_report() -> None:
    reference = [DomainObservation("2026-01", label(100.8)) for _ in range(3)]
    candidate = [DomainObservation("2026-02", label(103.0)) for _ in range(4)]
    report = audit_temporal_domain_shift(reference, candidate)
    assert report.reference_count == 3
    assert report.candidate_count == 4
    assert report.reference_domains == ("2026-01",)
    assert report.candidate_domains == ("2026-02",)
    assert report.best_utility_mean_delta_bps > 0.0
    assert report.best_utility_wasserstein_bps > 0.0


def test_domain_shift_requires_two_populations() -> None:
    with pytest.raises(LabelContractError, match="non-empty"):
        audit_temporal_domain_shift([], [DomainObservation("x", label(101.0))])


def test_summarize_label_instability_requires_pair_alignment() -> None:
    baseline = [label(101.0), label(101.1)]
    with pytest.raises(LabelContractError, match="one-to-one"):
        summarize_label_instability(baseline, {"bad": [label(101.0)]})


def test_summarize_label_instability_detects_cost_flip() -> None:
    baseline = [label(100.5)]
    expensive = build_executable_labels(
        path(100.5),
        observation=ObservationPrefix(0),
        instrument=INSTRUMENT,
        spec=BASE_SPEC,
        execution=replace(BASE_POLICY, entry_fee_rate=0.005, exit_fee_rate=0.005),
    )
    report = summarize_label_instability(baseline, {"high_cost": [expensive]})
    assert report["high_cost"].max_terminal_utility_delta_bps > 0.0
