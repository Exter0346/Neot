"""Fail-closed channel availability and derived-feature readiness.

:class:`AvailabilityTracker` is a streaming view: it answers for the events it has observed so
far, and an event counts from its own knowledge time on. :class:`OpenInterestWindow` keeps
history and answers for any decision time, so it uses the right-open boundary of the causal
panel: an event at ``as_of_ns`` is not visible yet, and no later event changes an earlier answer.
"""

from __future__ import annotations

import math
from collections import deque
from dataclasses import dataclass
from typing import Generic, TypeVar

from neot.data.canonical_events import causal_order_key, state_key
from neot.data.contracts import (
    ORDER_BOOK_CHANNELS,
    CausalEvent,
    Channel,
    ContractError,
    TimeBasis,
)

T = TypeVar("T")


class FeatureUnavailableError(ContractError):
    """Raised when a caller attempts to consume a missing or unready value."""


@dataclass(frozen=True, slots=True)
class Availability:
    available: bool
    ready: bool
    age_ms: float | None
    gap_before: bool = False
    reset_required: bool = False
    reason: str = ""

    def __post_init__(self) -> None:
        if self.ready and not self.available:
            raise ContractError("ready requires available")
        if self.available and self.age_ms is None:
            raise ContractError("available state requires explicit age_ms")
        if not self.available and self.age_ms is not None:
            raise ContractError("unavailable state requires age_ms=None")
        if self.age_ms is not None and (not math.isfinite(self.age_ms) or self.age_ms < 0):
            raise ContractError("age_ms must be finite and non-negative")
        if self.gap_before and not self.reset_required:
            raise ContractError("gap_before requires reset_required")
        if self.reset_required and self.ready:
            raise ContractError("reset-required state cannot be ready")


@dataclass(frozen=True, slots=True)
class Observation(Generic[T]):
    value: T | None
    status: Availability

    def __post_init__(self) -> None:
        if not self.status.ready and self.value is not None:
            raise ContractError("unready observation cannot expose a value")
        if self.status.ready and self.value is None:
            raise ContractError("ready observation requires a value")
        if isinstance(self.value, float) and not math.isfinite(self.value):
            raise ContractError("observation value must be finite")

    def require(self) -> T:
        if not self.status.ready or self.value is None:
            raise FeatureUnavailableError(self.status.reason or "feature is unavailable")
        return self.value


def _validate_duration_ms(value: float, name: str) -> None:
    if not math.isfinite(value) or value < 0:
        raise ContractError(f"{name} must be finite and non-negative")


@dataclass(slots=True)
class _StreamState:
    last_key: tuple[object, ...] | None = None
    last_event_time_ns: int | None = None
    declared_age_ms: float | None = None
    available: bool = False
    ready: bool = False
    reset_required: bool = False
    gaps: int = 0
    time_basis: TimeBasis | None = None


class AvailabilityTracker:
    """Track independent stream state without cross-channel freshness leaks.

    An order book needs an available, ready, complete ``BOOK_SNAPSHOT`` before anything makes it
    ready, and again after any gap or unusable book event. Every other channel publishes
    self-contained points, so its next ready event restores it. The tracker relies on what
    events declare; :mod:`neot.data.causal_l2` also checks sequences and price levels.
    """

    def __init__(self) -> None:
        self._states: dict[tuple[str, ...], _StreamState] = {}

    def observe(self, event: CausalEvent) -> Availability:
        key = state_key(event)
        is_book = event.channel in ORDER_BOOK_CHANNELS
        state = self._states.setdefault(key, _StreamState(reset_required=is_book))
        if state.time_basis is not None and state.time_basis is not event.provenance.time_basis:
            raise ContractError("availability stream cannot mix time bases")
        order = causal_order_key(event)
        if state.last_key is not None and order <= state.last_key:
            raise ContractError("event order is not strictly causal within stream")
        state.time_basis = event.provenance.time_basis
        state.last_key = order
        state.last_event_time_ns = event.knowledge_time_ns
        state.declared_age_ms = event.channel_age_ms
        state.available = False
        state.ready = False

        if event.gap_before or event.reset_required:
            state.reset_required = True
            state.gaps += 1
            return Availability(
                available=False,
                ready=False,
                age_ms=None,
                gap_before=event.gap_before,
                reset_required=True,
                reason="sequence_gap_requires_snapshot" if is_book else "gap_requires_ready_event",
            )

        available = event.channel_available and not event.rejected_by_quality
        ready = event.channel_ready and available
        if event.channel is Channel.BOOK_SNAPSHOT:
            state.reset_required = not ready or event.quality.snapshot_complete is not True
        elif is_book:
            state.reset_required = state.reset_required or not ready
        elif ready:
            state.reset_required = False
        if state.reset_required:
            return Availability(
                available=False,
                ready=False,
                age_ms=None,
                reset_required=True,
                reason="awaiting_valid_snapshot" if is_book else "awaiting_ready_event",
            )

        state.available = available
        state.ready = ready
        if not available:
            return Availability(False, False, None, reason="unavailable")
        return Availability(
            available=True,
            ready=ready,
            age_ms=event.channel_age_ms,
            reason="ready" if ready else "available_not_ready",
        )

    def status(
        self,
        event: CausalEvent,
        *,
        as_of_ns: int,
        stale_after_ms: float,
    ) -> Availability:
        state = self._states.get(state_key(event))
        if state is None or state.last_event_time_ns is None:
            return Availability(False, False, None, reason="never_seen")
        if as_of_ns < state.last_event_time_ns:
            raise ContractError("as_of_ns precedes the last causal event")
        _validate_duration_ms(stale_after_ms, "stale_after_ms")
        age_ms = (as_of_ns - state.last_event_time_ns) / 1_000_000
        if state.declared_age_ms is not None:
            age_ms += state.declared_age_ms
        if state.reset_required:
            return Availability(
                False,
                False,
                None,
                reset_required=True,
                reason="awaiting_valid_snapshot"
                if event.channel in ORDER_BOOK_CHANNELS
                else "awaiting_ready_event",
            )
        if not state.available or age_ms > stale_after_ms:
            return Availability(False, False, None, reason="stale_or_unavailable")
        return Availability(
            True, state.ready, age_ms, reason="ready" if state.ready else "not_ready"
        )


@dataclass(frozen=True, slots=True)
class _OpenInterestPoint:
    knowledge_time_ns: int
    value: float | None
    declared_age_ms: float
    reset_required: bool = False

    def age_ms(self, at_ns: int) -> float:
        return self.declared_age_ms + (at_ns - self.knowledge_time_ns) / 1_000_000


class OpenInterestWindow:
    """Keep OI snapshots distinct from readiness of a windowed OI change.

    One window follows one instrument and source stream, bound by the first event. Both ends of
    a change are the last point known strictly before their time, so a point at ``as_of_ns`` is
    not used, exactly as an event at the decision time is not part of a panel row.

    A gap is a point of the history like any other: it hides the value from its own time on and
    leaves the answers for earlier decision times alone. ``max_points`` bounds the history; a
    decision time from before the oldest kept point then raises instead of guessing.
    """

    def __init__(self, *, max_points: int = 4096) -> None:
        if max_points < 2:
            raise ValueError("max_points must be at least two")
        self._history: deque[_OpenInterestPoint] = deque(maxlen=max_points)
        self._evicted = False
        self._time_basis: TimeBasis | None = None
        self._stream: tuple[str, ...] | None = None
        self._last_key: tuple[object, ...] | None = None

    def observe(self, event: CausalEvent, value: float | None) -> None:
        """Add one point; an event without a usable value hides the previous one.

        Every point is complete in itself, so the next usable one also ends a gap. Only an event
        of another channel, stream, or time basis, or one out of order, raises.
        """

        if event.channel is not Channel.OPEN_INTEREST:
            raise ContractError("OpenInterestWindow accepts open_interest events only")
        if self._stream is not None and self._stream != state_key(event):
            raise ContractError("open-interest window cannot mix instruments or streams")
        if self._time_basis is not None and self._time_basis is not event.provenance.time_basis:
            raise ContractError("open-interest stream cannot mix time bases")
        order = causal_order_key(event)
        if self._last_key is not None and order <= self._last_key:
            raise ContractError("open-interest events must be observed in strict causal order")
        self._stream = state_key(event)
        self._time_basis = event.provenance.time_basis
        self._last_key = order
        usable = event.channel_ready and not event.rejected_by_quality and _is_open_interest(value)
        reset = event.gap_before or event.reset_required
        if self._history and self._history[-1].reset_required and not usable:
            return  # Still the same gap.
        self._evicted = self._evicted or len(self._history) == self._history.maxlen
        self._history.append(
            _OpenInterestPoint(
                event.knowledge_time_ns,
                value if usable else None,
                event.channel_age_ms or 0.0,
                reset_required=reset,
            )
        )

    def snapshot(self, *, as_of_ns: int, stale_after_ms: float) -> Observation[float]:
        """Return the last value known strictly before ``as_of_ns``, if it is still fresh."""

        _validate_duration_ms(stale_after_ms, "stale_after_ms")
        latest = self._known_before(as_of_ns)
        if latest is None:
            if self._evicted:
                raise ContractError("as_of_ns precedes OI history")
            return Observation(None, Availability(False, False, None, reason="never_seen"))
        if latest.reset_required:
            return Observation(
                None,
                Availability(
                    False, False, None, reset_required=True, reason="awaiting_ready_event"
                ),
            )
        if latest.value is None:
            return Observation(None, Availability(False, False, None, reason="unavailable"))
        age_ms = latest.age_ms(as_of_ns)
        if age_ms > stale_after_ms:
            return Observation(None, Availability(False, False, None, reason="stale"))
        return Observation(latest.value, Availability(True, True, age_ms, reason="point_snapshot"))

    def change(
        self,
        *,
        as_of_ns: int,
        horizon_ms: int,
        stale_after_ms: float,
        baseline_tolerance_ms: float | None = None,
    ) -> Observation[float]:
        """Return the percent change over ``horizon_ms``.

        The baseline may be at most ``baseline_tolerance_ms`` old at the start of the horizon,
        ``stale_after_ms`` by default. Without such a point, without any point observed after it,
        or with a gap between the two, the change is not ready.
        """

        if horizon_ms <= 0:
            raise ValueError("horizon_ms must be positive")
        tolerance_ms = stale_after_ms if baseline_tolerance_ms is None else baseline_tolerance_ms
        _validate_duration_ms(tolerance_ms, "baseline_tolerance_ms")
        snapshot = self.snapshot(as_of_ns=as_of_ns, stale_after_ms=stale_after_ms)
        if not snapshot.status.ready:
            return Observation(None, snapshot.status)
        target_ns = as_of_ns - horizon_ms * 1_000_000
        baseline = self._baseline(target_ns, as_of_ns)
        if (
            baseline is None
            or baseline.value is None
            or baseline is self._known_before(as_of_ns)
            or baseline.age_ms(target_ns) > tolerance_ms
        ):
            return Observation(
                None,
                Availability(True, False, snapshot.status.age_ms, reason="insufficient_history"),
            )
        if baseline.value == 0:
            return Observation(
                None,
                Availability(True, False, snapshot.status.age_ms, reason="zero_baseline"),
            )
        latest = snapshot.require()
        change_pct = (latest - baseline.value) / baseline.value * 100.0
        return Observation(
            change_pct,
            Availability(True, True, snapshot.status.age_ms, reason="window_ready"),
        )

    def _known_before(self, time_ns: int) -> _OpenInterestPoint | None:
        for point in reversed(self._history):
            if point.knowledge_time_ns < time_ns:
                return point
        return None

    def _baseline(self, target_ns: int, as_of_ns: int) -> _OpenInterestPoint | None:
        """Return the point known at ``target_ns`` unless a gap lies between it and ``as_of_ns``."""

        for point in reversed(self._history):
            if point.knowledge_time_ns < target_ns:
                return point
            if point.reset_required and point.knowledge_time_ns < as_of_ns:
                return None
        return None


def _is_open_interest(value: float | None) -> bool:
    try:
        return value is not None and math.isfinite(value) and value >= 0
    except (OverflowError, TypeError):
        return False


def require_numeric(observation: Observation[float]) -> float:
    """Return a ready value; never convert absence into numeric zero."""

    return observation.require()


__all__ = [
    "Availability",
    "AvailabilityTracker",
    "FeatureUnavailableError",
    "Observation",
    "OpenInterestWindow",
    "require_numeric",
]
