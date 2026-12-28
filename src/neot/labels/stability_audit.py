"""Audits local label instability separately from temporal/domain shift."""

from __future__ import annotations

import math
from bisect import bisect_right
from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from itertools import pairwise

from neot.data.contracts import CausalEvent
from neot.labels.executable_utility import (
    ExecutableLabels,
    ExecutableLabelSpec,
    Instrument,
    LabelContractError,
    ObservationPrefix,
    OutcomeSide,
    build_executable_labels,
)
from neot.simulation.replay import ExecutionPolicy


@dataclass(frozen=True, slots=True)
class LabelPerturbation:
    name: str
    horizon_delta_ns: int = 0
    entry_delay_delta_ns: int = 0
    entry_fee_rate: float | None = None
    exit_fee_rate: float | None = None
    slippage_bps: float | None = None

    def __post_init__(self) -> None:
        if not self.name:
            raise LabelContractError("perturbation name must be non-empty")
        for name, value in (
            ("entry_fee_rate", self.entry_fee_rate),
            ("exit_fee_rate", self.exit_fee_rate),
            ("slippage_bps", self.slippage_bps),
        ):
            if value is not None and not math.isfinite(value):
                raise LabelContractError(f"{name} perturbation must be finite")


@dataclass(frozen=True, slots=True)
class PerturbationResult:
    name: str
    terminal_side_changed: bool
    first_passage_changed: bool
    max_terminal_utility_delta_bps: float
    same_future_path: bool
    entry_time_delta_ns: int
    terminal_time_delta_ns: int


@dataclass(frozen=True, slots=True)
class LabelStabilityAudit:
    """Flip rates are ``None`` when no perturbation was tested."""

    baseline: ExecutableLabels
    variants: tuple[ExecutableLabels, ...]
    comparisons: tuple[PerturbationResult, ...]
    terminal_flip_rate: float | None
    first_passage_flip_rate: float | None


@dataclass(frozen=True, slots=True)
class DomainObservation:
    domain_id: str
    labels: ExecutableLabels

    def __post_init__(self) -> None:
        if not self.domain_id:
            raise LabelContractError("domain_id must be non-empty")


@dataclass(frozen=True, slots=True)
class DomainShiftAudit:
    reference_count: int
    candidate_count: int
    reference_domains: tuple[str, ...]
    candidate_domains: tuple[str, ...]
    reference_side_mix: dict[str, float]
    candidate_side_mix: dict[str, float]
    side_total_variation: float
    best_utility_mean_delta_bps: float
    best_utility_median_delta_bps: float
    best_utility_wasserstein_bps: float
    best_utility_ks: float


def audit_label_stability(
    events: Iterable[CausalEvent],
    *,
    observation: ObservationPrefix,
    instrument: Instrument,
    baseline_spec: ExecutableLabelSpec,
    execution: ExecutionPolicy | None = None,
    perturbations: Sequence[LabelPerturbation],
) -> LabelStabilityAudit:
    """Re-label one fixed event stream under preregistered local perturbations."""

    rows = tuple(events)
    policy = execution if execution is not None else ExecutionPolicy()
    baseline = build_executable_labels(
        rows,
        observation=observation,
        instrument=instrument,
        spec=baseline_spec,
        execution=policy,
    )
    variants: list[ExecutableLabels] = []
    comparisons: list[PerturbationResult] = []
    seen_names: set[str] = set()
    for perturbation in perturbations:
        if perturbation.name in seen_names:
            raise LabelContractError("perturbation names must be unique")
        seen_names.add(perturbation.name)
        spec = replace(
            baseline_spec,
            horizon_ns=baseline_spec.horizon_ns + perturbation.horizon_delta_ns,
            entry_delay_ns=baseline_spec.entry_delay_ns + perturbation.entry_delay_delta_ns,
        )
        variant_policy = replace(
            policy,
            entry_fee_rate=(
                policy.entry_fee_rate
                if perturbation.entry_fee_rate is None
                else perturbation.entry_fee_rate
            ),
            exit_fee_rate=(
                policy.exit_fee_rate
                if perturbation.exit_fee_rate is None
                else perturbation.exit_fee_rate
            ),
            slippage_bps=(
                policy.slippage_bps
                if perturbation.slippage_bps is None
                else perturbation.slippage_bps
            ),
        )
        variant = build_executable_labels(
            rows,
            observation=observation,
            instrument=instrument,
            spec=spec,
            execution=variant_policy,
        )
        variants.append(variant)
        utility_delta = max(
            abs(baseline.terminal.long_utility_bps - variant.terminal.long_utility_bps),
            abs(baseline.terminal.short_utility_bps - variant.terminal.short_utility_bps),
        )
        comparisons.append(
            PerturbationResult(
                name=perturbation.name,
                terminal_side_changed=baseline.terminal.side is not variant.terminal.side,
                first_passage_changed=(
                    baseline.first_passage.outcome is not variant.first_passage.outcome
                ),
                max_terminal_utility_delta_bps=utility_delta,
                same_future_path=(
                    baseline.outcome_key.future_path_sha256
                    == variant.outcome_key.future_path_sha256
                ),
                entry_time_delta_ns=(
                    variant.outcome_key.entry_time_ns - baseline.outcome_key.entry_time_ns
                ),
                terminal_time_delta_ns=(
                    variant.outcome_key.terminal_time_ns - baseline.outcome_key.terminal_time_ns
                ),
            )
        )
    count = len(comparisons)
    return LabelStabilityAudit(
        baseline=baseline,
        variants=tuple(variants),
        comparisons=tuple(comparisons),
        terminal_flip_rate=(
            sum(item.terminal_side_changed for item in comparisons) / count if count else None
        ),
        first_passage_flip_rate=(
            sum(item.first_passage_changed for item in comparisons) / count if count else None
        ),
    )


def audit_temporal_domain_shift(
    reference: Sequence[DomainObservation],
    candidate: Sequence[DomainObservation],
) -> DomainShiftAudit:
    """Compare unpaired label populations; this is not label instability."""

    if not reference or not candidate:
        raise LabelContractError("domain-shift audit requires two non-empty populations")
    if len({_label_definition(item.labels) for item in (*reference, *candidate)}) != 1:
        raise LabelContractError(
            "domain-shift audit requires one label definition: "
            "horizon, delay, notional, costs, and thresholds must match"
        )
    reference_values = [_best_utility(item.labels) for item in reference]
    candidate_values = [_best_utility(item.labels) for item in candidate]
    reference_mix = _side_mix(item.labels.terminal.side for item in reference)
    candidate_mix = _side_mix(item.labels.terminal.side for item in candidate)
    sides = tuple(side.value for side in OutcomeSide)
    total_variation = 0.5 * sum(abs(reference_mix[side] - candidate_mix[side]) for side in sides)
    return DomainShiftAudit(
        reference_count=len(reference),
        candidate_count=len(candidate),
        reference_domains=tuple(sorted({item.domain_id for item in reference})),
        candidate_domains=tuple(sorted({item.domain_id for item in candidate})),
        reference_side_mix=reference_mix,
        candidate_side_mix=candidate_mix,
        side_total_variation=total_variation,
        best_utility_mean_delta_bps=(
            sum(candidate_values) / len(candidate_values)
            - sum(reference_values) / len(reference_values)
        ),
        best_utility_median_delta_bps=(_median(candidate_values) - _median(reference_values)),
        best_utility_wasserstein_bps=_wasserstein(reference_values, candidate_values),
        best_utility_ks=_ks_distance(reference_values, candidate_values),
    )


def summarize_label_instability(
    baseline: Sequence[ExecutableLabels],
    variants: Mapping[str, Sequence[ExecutableLabels]],
) -> dict[str, PerturbationResult]:
    """Aggregate paired perturbations without conflating population shift."""

    if not baseline:
        raise LabelContractError("baseline label population cannot be empty")
    result: dict[str, PerturbationResult] = {}
    for name, rows in variants.items():
        if not name or len(rows) != len(baseline):
            raise LabelContractError("each named variant must align one-to-one with baseline")
        side_flips = 0
        passage_flips = 0
        utility_delta = 0.0
        same_path = True
        for left, right in zip(baseline, rows, strict=True):
            if (
                left.outcome_key.instrument != right.outcome_key.instrument
                or left.outcome_key.decision_time_ns != right.outcome_key.decision_time_ns
            ):
                raise LabelContractError("paired labels must share instrument and decision time")
            side_flips += left.terminal.side is not right.terminal.side
            passage_flips += left.first_passage.outcome is not right.first_passage.outcome
            utility_delta = max(
                utility_delta,
                abs(left.terminal.long_utility_bps - right.terminal.long_utility_bps),
                abs(left.terminal.short_utility_bps - right.terminal.short_utility_bps),
            )
            same_path &= left.outcome_key.future_path_sha256 == right.outcome_key.future_path_sha256
        first = baseline[0]
        other = rows[0]
        result[name] = PerturbationResult(
            name=name,
            terminal_side_changed=side_flips > 0,
            first_passage_changed=passage_flips > 0,
            max_terminal_utility_delta_bps=utility_delta,
            same_future_path=same_path,
            entry_time_delta_ns=(other.outcome_key.entry_time_ns - first.outcome_key.entry_time_ns),
            terminal_time_delta_ns=(
                other.outcome_key.terminal_time_ns - first.outcome_key.terminal_time_ns
            ),
        )
    return result


def _label_definition(labels: ExecutableLabels) -> tuple[float, ...]:
    key = labels.outcome_key
    return (
        key.entry_time_ns - key.decision_time_ns,
        key.terminal_time_ns - key.entry_time_ns,
        key.notional_usd,
        key.entry_fee_rate,
        key.exit_fee_rate,
        key.slippage_bps,
        key.barrier_bps,
        key.terminal_min_utility_bps,
        key.tie_tolerance_bps,
    )


def _best_utility(labels: ExecutableLabels) -> float:
    return max(labels.terminal.long_utility_bps, labels.terminal.short_utility_bps)


def _side_mix(sides: Iterable[OutcomeSide]) -> dict[str, float]:
    counter = Counter(side.value for side in sides)
    total = sum(counter.values())
    return {side.value: counter[side.value] / total for side in OutcomeSide}


def _median(values: Sequence[float]) -> float:
    ordered = sorted(values)
    middle = len(ordered) // 2
    if len(ordered) % 2:
        return ordered[middle]
    return (ordered[middle - 1] + ordered[middle]) / 2.0


def _wasserstein(left: Sequence[float], right: Sequence[float]) -> float:
    points = sorted(set(left) | set(right))
    if len(points) < 2:
        return 0.0
    left_sorted = sorted(left)
    right_sorted = sorted(right)
    distance = 0.0
    for low, high in pairwise(points):
        left_cdf = bisect_right(left_sorted, low) / len(left_sorted)
        right_cdf = bisect_right(right_sorted, low) / len(right_sorted)
        distance += abs(left_cdf - right_cdf) * (high - low)
    return distance


def _ks_distance(left: Sequence[float], right: Sequence[float]) -> float:
    left_sorted = sorted(left)
    right_sorted = sorted(right)
    return max(
        abs(
            bisect_right(left_sorted, point) / len(left_sorted)
            - bisect_right(right_sorted, point) / len(right_sorted)
        )
        for point in sorted(set(left) | set(right))
    )


__all__ = [
    "DomainObservation",
    "DomainShiftAudit",
    "LabelPerturbation",
    "LabelStabilityAudit",
    "PerturbationResult",
    "audit_label_stability",
    "audit_temporal_domain_shift",
    "summarize_label_instability",
]
