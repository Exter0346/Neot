"""Fail-closed channel availability and derived-feature readiness."""

from __future__ import annotations

import math
from collections import deque
from dataclasses import dataclass
from typing import Generic, TypeVar

from neot.data.canonical_events import causal_order_key
from neot.data.contracts import CausalEvent, Channel, ContractError, TimeBasis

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

    def require(self) -> T:
        if not self.status.ready or self.value is None:
            raise FeatureUnavailableError(self.status.reason or "feature is unavailable")
        return self.value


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
    """Track independent stream state without cross-channel freshness leaks."""

    def __init__(self) -> None:
        self._states: dict[tuple[str, ...], _StreamState] = {}

    @staticmethod
    def _state_key(event: CausalEvent) -> tuple[str, ...]:
        family = (
            "order_book"
            if event.channel in {Channel.BOOK_SNAPSHOT, Channel.BOOK_DELTA}
            else event.channel.value
        )
        return (
            event.exchange,
            event.market_type.value,
            event.canonical_symbol,
            family,
            event.provenance.source_id,
            event.provenance.revision,
            event.provenance.remote_path,
        )

    def observe(self, event: CausalEvent) -> Availability:
        key = self._state_key(event)
        state = self._states.setdefault(key, _StreamState())
        if state.time_basis is not None and state.time_basis is not event.provenance.time_basis:
            raise ContractError("availability stream cannot mix time bases")
        order = causal_order_key(event)
        if state.last_key is not None and order <= state.last_key:
            raise ContractError("event order is not strictly causal within stream")
        state.time_basis = event.provenance.time_basis
        state.last_key = order
        state.last_event_time_ns = event.knowledge_time_ns
        state.declared_age_ms = event.channel_age_ms

        if event.gap_before or event.reset_required:
            state.available = False
            state.ready = False
            state.reset_required = True
            state.gaps += 1
            return Availability(
                available=False,
                ready=False,
                age_ms=None,
                gap_before=event.gap_before,
                reset_required=True,
                reason="sequence_gap_requires_snapshot",
            )

        complete_snapshot = event.quality.snapshot_complete is True
        if state.reset_required and not complete_snapshot:
            if event.channel is Channel.BOOK_DELTA:
                raise ContractError("book delta cannot restore a stream after a sequence gap")
            return Availability(
                available=False,
                ready=False,
                age_ms=None,
                reset_required=True,
                reason="awaiting_valid_snapshot",
            )

        if complete_snapshot:
            state.reset_required = False
        state.available = event.channel_available
        state.ready = event.channel_ready and state.available
        return Availability(
            available=state.available,
            ready=state.ready,
            age_ms=event.channel_age_ms if state.available else None,
            reset_required=state.reset_required,
            reason="ready" if state.ready else "available_not_ready",
        )

    def status(
        self,
        event: CausalEvent,
        *,
        as_of_ns: int,
        stale_after_ms: float,
    ) -> Availability:
        key = self._state_key(event)
        state = self._states.get(key)
        if state is None or state.last_event_time_ns is None:
            return Availability(False, False, None, reason="never_seen")
        if as_of_ns < state.last_event_time_ns:
            raise ContractError("as_of_ns precedes the last causal event")
        if stale_after_ms < 0 or not math.isfinite(stale_after_ms):
            raise ContractError("stale_after_ms must be finite and non-negative")
        age_ms = (as_of_ns - state.last_event_time_ns) / 1_000_000
        if state.declared_age_ms is not None:
            age_ms += state.declared_age_ms
        if state.reset_required:
            return Availability(
                False,
                False,
                None,
                reset_required=True,
                reason="awaiting_valid_snapshot",
            )
        if not state.available or age_ms > stale_after_ms:
            return Availability(False, False, None, reason="stale_or_unavailable")
        return Availability(
            True, state.ready, age_ms, reason="ready" if state.ready else "not_ready"
        )


class OpenInterestWindow:
    """Keep OI snapshots distinct from readiness of a windowed OI change."""

    def __init__(self, *, max_points: int = 4096) -> None:
        if max_points < 2:
            raise ValueError("max_points must be at least two")
        self._history: deque[tuple[int, float, float]] = deque(maxlen=max_points)
        self._reset_required = False
        self._time_basis: TimeBasis | None = None

    def observe(self, event: CausalEvent, value: float | None) -> None:
        if event.channel is not Channel.OPEN_INTEREST:
            raise ContractError("OpenInterestWindow accepts open_interest events only")
        if self._time_basis is not None and self._time_basis is not event.provenance.time_basis:
            raise ContractError("open-interest stream cannot mix time bases")
        self._time_basis = event.provenance.time_basis
        if event.gap_before or event.reset_required:
            self._history.clear()
            self._reset_required = True
            return
        if not event.channel_available or not event.channel_ready or value is None:
            return
        if not math.isfinite(value) or value < 0:
            raise ContractError("open interest must be finite and non-negative")
        if self._history and event.knowledge_time_ns <= self._history[-1][0]:
            raise ContractError("open-interest timestamps must increase")
        if self._reset_required and event.quality.snapshot_complete is not True:
            raise ContractError("open-interest gap requires a valid point snapshot")
        self._reset_required = False
        assert event.channel_age_ms is not None
        self._history.append((event.knowledge_time_ns, value, event.channel_age_ms))

    def snapshot(self, *, as_of_ns: int, stale_after_ms: float) -> Observation[float]:
        if self._reset_required:
            return Observation(
                None,
                Availability(False, False, None, reset_required=True, reason="awaiting_snapshot"),
            )
        latest = self._latest(as_of_ns)
        if latest is None:
            return Observation(None, Availability(False, False, None, reason="never_seen"))
        timestamp, value, declared_age_ms = latest
        age_ms = declared_age_ms + (as_of_ns - timestamp) / 1_000_000
        if age_ms > stale_after_ms:
            return Observation(None, Availability(False, False, None, reason="stale"))
        return Observation(value, Availability(True, True, age_ms, reason="point_snapshot"))

    def change(
        self,
        *,
        as_of_ns: int,
        horizon_ms: int,
        stale_after_ms: float,
    ) -> Observation[float]:
        if horizon_ms <= 0:
            raise ValueError("horizon_ms must be positive")
        snapshot = self.snapshot(as_of_ns=as_of_ns, stale_after_ms=stale_after_ms)
        if not snapshot.status.ready:
            return Observation(None, snapshot.status)
        target_ns = as_of_ns - horizon_ms * 1_000_000
        baseline: tuple[int, float, float] | None = None
        for point in self._history:
            if point[0] <= target_ns:
                baseline = point
            else:
                break
        if baseline is None:
            return Observation(
                None,
                Availability(True, False, snapshot.status.age_ms, reason="insufficient_history"),
            )
        if baseline[1] == 0:
            return Observation(
                None,
                Availability(True, False, snapshot.status.age_ms, reason="zero_baseline"),
            )
        latest = snapshot.require()
        change_pct = (latest - baseline[1]) / baseline[1] * 100.0
        return Observation(
            change_pct,
            Availability(True, True, snapshot.status.age_ms, reason="window_ready"),
        )

    def _latest(self, as_of_ns: int) -> tuple[int, float, float] | None:
        if self._history and as_of_ns < self._history[0][0]:
            raise ContractError("as_of_ns precedes OI history")
        result: tuple[int, float, float] | None = None
        for point in self._history:
            if point[0] <= as_of_ns:
                result = point
            else:
                break
        return result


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
