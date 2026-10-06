"""Execution-aligned terminal and first-passage labels.

Labels intentionally do not own an execution model.  Every fill and every
after-cost utility value is delegated to :mod:`neot.simulation.replay`.
"""

from __future__ import annotations

import hashlib
import json
import math
from bisect import bisect_right
from collections.abc import Iterable
from dataclasses import dataclass
from enum import StrEnum

from neot.data.canonical_events import sort_causal, validate_consumed_streams
from neot.data.contracts import CausalEvent, Channel, MarketType
from neot.simulation.replay import (
    ExecutableQuote,
    ExecutionPolicy,
    ReplayContractError,
    Side,
    executable_quote_from_event,
    round_trip_utility,
)


class LabelContractError(ValueError):
    """Raised when an executable label cannot be produced causally."""


class OutcomeSide(StrEnum):
    LONG = "LONG"
    SHORT = "SHORT"
    SKIP = "SKIP"
    AMBIGUOUS = "AMBIGUOUS"


class PassageOutcome(StrEnum):
    LONG_FIRST = "LONG_FIRST"
    SHORT_FIRST = "SHORT_FIRST"
    NO_HIT = "NO_HIT"
    AMBIGUOUS = "AMBIGUOUS"


@dataclass(frozen=True, slots=True)
class Instrument:
    exchange: str
    market_type: MarketType
    canonical_symbol: str

    def __post_init__(self) -> None:
        if not self.exchange or not self.canonical_symbol:
            raise LabelContractError("instrument identity fields must be non-empty")
        if not isinstance(self.market_type, MarketType):
            raise LabelContractError("market_type must use the canonical MarketType enum")


@dataclass(frozen=True, slots=True)
class ObservationPrefix:
    """Evidence available to a model at one decision timestamp.

    Label construction may inspect the future path, but model features may not.
    Listing feature timestamps makes that boundary testable.
    """

    decision_time_ns: int
    feature_event_times_ns: tuple[int, ...] = ()
    feature_observed_times_ns: tuple[int, ...] = ()

    def __post_init__(self) -> None:
        if self.decision_time_ns < 0:
            raise LabelContractError("decision_time_ns cannot be negative")
        for name, values in (
            ("feature_event_times_ns", self.feature_event_times_ns),
            ("feature_observed_times_ns", self.feature_observed_times_ns),
        ):
            if any(value < 0 for value in values):
                raise LabelContractError(f"{name} cannot contain negative timestamps")
            if any(value > self.decision_time_ns for value in values):
                raise LabelContractError(f"{name} contains future information")


@dataclass(frozen=True, slots=True)
class ExecutableLabelSpec:
    horizon_ns: int
    entry_delay_ns: int = 0
    notional_usd: float = 1_000.0
    barrier_bps: float = 25.0
    terminal_min_utility_bps: float = 0.0
    tie_tolerance_bps: float = 1e-9

    def __post_init__(self) -> None:
        if self.horizon_ns <= 0:
            raise LabelContractError("horizon_ns must be positive")
        if self.entry_delay_ns < 0:
            raise LabelContractError("entry_delay_ns cannot be negative")
        for name, value in (
            ("notional_usd", self.notional_usd),
            ("barrier_bps", self.barrier_bps),
            ("terminal_min_utility_bps", self.terminal_min_utility_bps),
            ("tie_tolerance_bps", self.tie_tolerance_bps),
        ):
            if not math.isfinite(value):
                raise LabelContractError(f"{name} must be finite")
        if self.notional_usd <= 0.0 or self.barrier_bps <= 0.0:
            raise LabelContractError("notional_usd and barrier_bps must be positive")
        if self.tie_tolerance_bps < 0.0:
            raise LabelContractError("tie_tolerance_bps cannot be negative")


@dataclass(frozen=True, slots=True)
class TerminalLabel:
    side: OutcomeSide
    long_utility_usd: float
    short_utility_usd: float
    long_utility_bps: float
    short_utility_bps: float


@dataclass(frozen=True, slots=True)
class FirstPassageLabel:
    outcome: PassageOutcome
    hit_time_ns: int | None
    elapsed_ns: int | None
    long_hit_time_ns: int | None
    short_hit_time_ns: int | None
    long_peak_bps: float
    short_peak_bps: float


@dataclass(frozen=True, slots=True)
class OutcomeKey:
    instrument: Instrument
    decision_time_ns: int
    entry_time_ns: int
    terminal_time_ns: int
    notional_usd: float
    entry_fee_rate: float
    exit_fee_rate: float
    slippage_bps: float
    entry_quote_time_ns: int
    entry_bid: float
    entry_ask: float
    terminal_quote_time_ns: int
    terminal_bid: float
    terminal_ask: float
    barrier_bps: float
    terminal_min_utility_bps: float
    tie_tolerance_bps: float
    future_path_sha256: str


@dataclass(frozen=True, slots=True)
class ExecutableLabels:
    outcome_key: OutcomeKey
    entry_quote: ExecutableQuote
    terminal_quote: ExecutableQuote
    terminal: TerminalLabel
    first_passage: FirstPassageLabel


@dataclass(frozen=True, slots=True)
class SameFutureOutcomeComparison:
    identical_outcome_key: bool
    identical_terminal: bool
    identical_first_passage: bool
    max_utility_delta_bps: float


@dataclass(frozen=True, slots=True)
class _QuoteRecord:
    timestamp_ns: int
    quote: ExecutableQuote | None
    declared_age_ns: int | None
    event_id: str


class _QuoteTape:
    def __init__(self, events: Iterable[CausalEvent], instrument: Instrument) -> None:
        records: list[_QuoteRecord] = []
        ordered = sort_causal(events)
        consumed = [
            event
            for event in ordered
            if event.exchange == instrument.exchange
            and event.market_type is instrument.market_type
            and event.canonical_symbol == instrument.canonical_symbol
        ]
        validate_consumed_streams(consumed, frozenset({Channel.BOOK_TICKER}))
        for event in ordered:
            if (
                event.exchange != instrument.exchange
                or event.market_type is not instrument.market_type
                or event.canonical_symbol != instrument.canonical_symbol
                or event.channel is not Channel.BOOK_TICKER
            ):
                continue
            if (
                not event.channel_available
                or not event.channel_ready
                or event.reset_required
                or event.gap_before
            ):
                records.append(_QuoteRecord(event.knowledge_time_ns, None, None, event.event_id))
                continue
            try:
                quote = executable_quote_from_event(event)
            except ReplayContractError as exc:
                raise LabelContractError(str(exc)) from exc
            if event.channel_age_ms is None:
                raise LabelContractError("ready quote requires explicit channel_age_ms")
            age_ns = int(event.channel_age_ms * 1_000_000.0)
            records.append(_QuoteRecord(event.knowledge_time_ns, quote, age_ns, event.event_id))
        if not records:
            raise LabelContractError("no canonical BOOK_TICKER events for instrument")
        self._records = tuple(records)
        self._times = tuple(record.timestamp_ns for record in records)

    def asof(self, timestamp_ns: int, max_age_ns: int) -> ExecutableQuote:
        index = bisect_right(self._times, timestamp_ns) - 1
        if index < 0:
            raise LabelContractError("no executable quote at requested timestamp")
        record = self._records[index]
        if record.quote is None or record.declared_age_ns is None:
            raise LabelContractError("quote stream is unavailable after gap/reset")
        effective_age = record.declared_age_ns + timestamp_ns - record.timestamp_ns
        if effective_age < 0 or effective_age > max_age_ns:
            raise LabelContractError("executable quote is stale")
        return record.quote

    def quote_times(self, start_exclusive_ns: int, end_inclusive_ns: int) -> tuple[int, ...]:
        left = bisect_right(self._times, start_exclusive_ns)
        right = bisect_right(self._times, end_inclusive_ns)
        return tuple(sorted(set(self._times[left:right])))

    def quotes_at(self, timestamp_ns: int, max_age_ns: int) -> tuple[ExecutableQuote, ...]:
        left = bisect_right(self._times, timestamp_ns - 1)
        right = bisect_right(self._times, timestamp_ns)
        records = self._records[left:right]
        if not records:
            return (self.asof(timestamp_ns, max_age_ns),)
        if any(record.quote is None for record in records):
            raise LabelContractError("quote stream has a gap/reset on outcome timestamp")
        quotes: list[ExecutableQuote] = []
        for record in records:
            assert record.quote is not None
            assert record.declared_age_ns is not None
            if record.declared_age_ns > max_age_ns:
                raise LabelContractError("executable quote is stale")
            quotes.append(record.quote)
        return tuple(quotes)

    def path_fingerprint(self, start_ns: int, end_ns: int) -> str:
        rows = [
            {
                "t": record.timestamp_ns,
                "event_id": record.event_id,
                "bid": None if record.quote is None else record.quote.bid,
                "ask": None if record.quote is None else record.quote.ask,
                "age": record.declared_age_ns,
            }
            for record in self._records
            if start_ns <= record.timestamp_ns <= end_ns
        ]
        encoded = json.dumps(rows, sort_keys=True, separators=(",", ":")).encode()
        return hashlib.sha256(encoded).hexdigest()


def utility_bps(
    side: Side,
    entry_quote: ExecutableQuote,
    exit_quote: ExecutableQuote,
    spec: ExecutableLabelSpec,
    execution: ExecutionPolicy,
) -> float:
    """Return after-cost executable utility in bps of fixed notional."""

    value = round_trip_utility(side, entry_quote, exit_quote, spec.notional_usd, execution)
    result = value / spec.notional_usd * 10_000.0
    if not math.isfinite(result):
        raise LabelContractError("utility is non-finite")
    return result


def build_executable_labels(
    events: Iterable[CausalEvent],
    *,
    observation: ObservationPrefix,
    instrument: Instrument,
    spec: ExecutableLabelSpec,
    execution: ExecutionPolicy | None = None,
) -> ExecutableLabels:
    """Build terminal and first-passage labels from one causal quote path."""

    policy = execution if execution is not None else ExecutionPolicy()
    tape = _QuoteTape(events, instrument)
    entry_time = observation.decision_time_ns + spec.entry_delay_ns
    terminal_time = entry_time + spec.horizon_ns
    entry_quote = tape.asof(entry_time, policy.max_quote_age_ns)
    terminal_quote = tape.asof(terminal_time, policy.max_quote_age_ns)
    long_usd = round_trip_utility(Side.LONG, entry_quote, terminal_quote, spec.notional_usd, policy)
    short_usd = round_trip_utility(
        Side.SHORT, entry_quote, terminal_quote, spec.notional_usd, policy
    )
    long_bps = long_usd / spec.notional_usd * 10_000.0
    short_bps = short_usd / spec.notional_usd * 10_000.0
    terminal_side = _terminal_side(long_bps, short_bps, spec)
    terminal = TerminalLabel(terminal_side, long_usd, short_usd, long_bps, short_bps)
    passage = _first_passage(tape, entry_quote, entry_time, terminal_time, spec, policy)
    key = OutcomeKey(
        instrument=instrument,
        decision_time_ns=observation.decision_time_ns,
        entry_time_ns=entry_time,
        terminal_time_ns=terminal_time,
        notional_usd=spec.notional_usd,
        entry_fee_rate=policy.entry_fee_rate,
        exit_fee_rate=policy.exit_fee_rate,
        slippage_bps=policy.slippage_bps,
        entry_quote_time_ns=entry_quote.timestamp_ns,
        entry_bid=entry_quote.bid,
        entry_ask=entry_quote.ask,
        terminal_quote_time_ns=terminal_quote.timestamp_ns,
        terminal_bid=terminal_quote.bid,
        terminal_ask=terminal_quote.ask,
        barrier_bps=spec.barrier_bps,
        terminal_min_utility_bps=spec.terminal_min_utility_bps,
        tie_tolerance_bps=spec.tie_tolerance_bps,
        future_path_sha256=tape.path_fingerprint(entry_time, terminal_time),
    )
    return ExecutableLabels(key, entry_quote, terminal_quote, terminal, passage)


def compare_same_future_outcome(
    left: ExecutableLabels,
    right: ExecutableLabels,
    *,
    tolerance_bps: float = 1e-9,
) -> SameFutureOutcomeComparison:
    """Verify two information sets were scored against the exact same future."""

    if not math.isfinite(tolerance_bps) or tolerance_bps < 0.0:
        raise LabelContractError("tolerance_bps must be finite and non-negative")
    if left.outcome_key != right.outcome_key:
        raise LabelContractError("same-future comparison requires identical outcome keys")
    deltas = (
        abs(left.terminal.long_utility_bps - right.terminal.long_utility_bps),
        abs(left.terminal.short_utility_bps - right.terminal.short_utility_bps),
    )
    return SameFutureOutcomeComparison(
        identical_outcome_key=True,
        identical_terminal=left.terminal.side is right.terminal.side
        and max(deltas) <= tolerance_bps,
        identical_first_passage=left.first_passage == right.first_passage,
        max_utility_delta_bps=max(deltas),
    )


def _terminal_side(long_bps: float, short_bps: float, spec: ExecutableLabelSpec) -> OutcomeSide:
    best = max(long_bps, short_bps)
    if best < spec.terminal_min_utility_bps:
        return OutcomeSide.SKIP
    if abs(long_bps - short_bps) <= spec.tie_tolerance_bps:
        return OutcomeSide.AMBIGUOUS
    return OutcomeSide.LONG if long_bps > short_bps else OutcomeSide.SHORT


def _first_passage(
    tape: _QuoteTape,
    entry_quote: ExecutableQuote,
    entry_time_ns: int,
    terminal_time_ns: int,
    spec: ExecutableLabelSpec,
    execution: ExecutionPolicy,
) -> FirstPassageLabel:
    long_hit: int | None = None
    short_hit: int | None = None
    long_peak = -math.inf
    short_peak = -math.inf
    for timestamp in tape.quote_times(entry_time_ns, terminal_time_ns):
        long_hit_here = False
        short_hit_here = False
        for quote in tape.quotes_at(timestamp, execution.max_quote_age_ns):
            long_value = utility_bps(Side.LONG, entry_quote, quote, spec, execution)
            short_value = utility_bps(Side.SHORT, entry_quote, quote, spec, execution)
            long_peak = max(long_peak, long_value)
            short_peak = max(short_peak, short_value)
            long_hit_here |= long_value >= spec.barrier_bps
            short_hit_here |= short_value >= spec.barrier_bps
        if long_hit is None and long_hit_here:
            long_hit = timestamp
        if short_hit is None and short_hit_here:
            short_hit = timestamp
    if long_peak == -math.inf or short_peak == -math.inf:
        raise LabelContractError("future path has no executable quote after entry")
    if long_hit is None and short_hit is None:
        outcome = PassageOutcome.NO_HIT
        hit = None
    elif long_hit is not None and short_hit is not None and long_hit == short_hit:
        outcome = PassageOutcome.AMBIGUOUS
        hit = long_hit
    elif short_hit is None or (long_hit is not None and long_hit < short_hit):
        outcome = PassageOutcome.LONG_FIRST
        hit = long_hit
    else:
        outcome = PassageOutcome.SHORT_FIRST
        hit = short_hit
    return FirstPassageLabel(
        outcome=outcome,
        hit_time_ns=hit,
        elapsed_ns=None if hit is None else hit - entry_time_ns,
        long_hit_time_ns=long_hit,
        short_hit_time_ns=short_hit,
        long_peak_bps=long_peak,
        short_peak_bps=short_peak,
    )


__all__ = [
    "ExecutableLabelSpec",
    "ExecutableLabels",
    "FirstPassageLabel",
    "Instrument",
    "LabelContractError",
    "ObservationPrefix",
    "OutcomeKey",
    "OutcomeSide",
    "PassageOutcome",
    "SameFutureOutcomeComparison",
    "TerminalLabel",
    "build_executable_labels",
    "compare_same_future_outcome",
    "utility_bps",
]
