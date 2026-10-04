from __future__ import annotations

import pytest

from neot.data.canonical_events import build_event
from neot.data.contracts import (
    Channel,
    ContractError,
    MarketType,
    Provenance,
    QualityFlags,
    ReplayQuality,
)
from neot.features.availability import (
    Availability,
    AvailabilityTracker,
    FeatureUnavailableError,
    Observation,
    OpenInterestWindow,
    require_numeric,
)


def source(index: int) -> Provenance:
    return Provenance("feed", "v1", "stream", "c" * 64, index)


def market_event(
    channel: Channel,
    timestamp: int,
    order: int,
    *,
    available: bool = True,
    ready: bool = True,
    snapshot: bool | None = None,
    gap: bool = False,
    payload: dict[str, object] | None = None,
):
    if gap:
        available = False
        ready = False
        payload = None
    return build_event(
        exchange="test",
        market_type=MarketType.PERPETUAL,
        canonical_symbol="BTCUSDT",
        exchange_symbol="BTC-USDT",
        exchange_event_time_ns=timestamp,
        source_order=order,
        source_sequence=order,
        channel=channel,
        provenance=source(order),
        payload=payload if payload is not None else ({"value": 1.0} if available else None),
        available=available,
        ready=ready,
        age_ms=0.0 if available else None,
        gap_before=gap,
        reset_required=gap,
        quality=QualityFlags(
            snapshot_complete=snapshot,
            replay_quality=ReplayQuality.PASS if not gap else ReplayQuality.DEGRADED,
        ),
    )


def test_sequence_gap_blocks_book_until_complete_snapshot() -> None:
    tracker = AvailabilityTracker()
    delta = market_event(Channel.BOOK_DELTA, 1, 1)
    assert tracker.observe(delta).ready
    gap = market_event(Channel.BOOK_DELTA, 2, 2, gap=True)
    assert tracker.observe(gap).reset_required
    with pytest.raises(ContractError, match="cannot restore"):
        tracker.observe(market_event(Channel.BOOK_DELTA, 3, 3))
    snapshot = market_event(Channel.BOOK_SNAPSHOT, 4, 4, snapshot=True)
    restored = tracker.observe(snapshot)
    assert restored.available and restored.ready and not restored.reset_required


def test_stale_stream_becomes_unavailable_with_no_age_value() -> None:
    tracker = AvailabilityTracker()
    row = market_event(Channel.TRADE, 1_000_000_000, 1)
    tracker.observe(row)
    status = tracker.status(row, as_of_ns=3_000_000_000, stale_after_ms=500)
    assert not status.available and status.age_ms is None


def test_available_does_not_imply_ready() -> None:
    tracker = AvailabilityTracker()
    row = market_event(Channel.OPEN_INTEREST, 1, 1, ready=False)
    status = tracker.observe(row)
    assert status.available and not status.ready


def test_liquidation_availability_depends_only_on_liquidation_stream() -> None:
    tracker = AvailabilityTracker()
    liquidation = market_event(Channel.LIQUIDATION, 1_000_000_000, 1)
    tracker.observe(liquidation)
    tracker.observe(market_event(Channel.BOOK_TICKER, 5_000_000_000, 2))
    status = tracker.status(liquidation, as_of_ns=5_000_000_000, stale_after_ms=1_000)
    assert not status.available


def test_oi_snapshot_is_not_a_ready_five_minute_change() -> None:
    history = OpenInterestWindow()
    first = market_event(Channel.OPEN_INTEREST, 1_000_000_000, 1, snapshot=True)
    history.observe(first, 1_000.0)
    point = history.snapshot(as_of_ns=1_000_000_000, stale_after_ms=300_000)
    change = history.change(
        as_of_ns=1_000_000_000,
        horizon_ms=300_000,
        stale_after_ms=300_000,
    )
    assert point.status.ready and point.value == 1_000.0
    assert change.status.available and not change.status.ready and change.value is None


def test_oi_change_becomes_ready_only_after_full_history() -> None:
    history = OpenInterestWindow()
    start = 1_000_000_000
    history.observe(market_event(Channel.OPEN_INTEREST, start, 1, snapshot=True), 1_000.0)
    end = start + 300_000 * 1_000_000
    history.observe(market_event(Channel.OPEN_INTEREST, end, 2), 1_100.0)
    change = history.change(as_of_ns=end, horizon_ms=300_000, stale_after_ms=300_000)
    assert change.status.ready
    assert change.require() == pytest.approx(10.0)


def test_oi_gap_clears_history_until_snapshot() -> None:
    history = OpenInterestWindow()
    history.observe(market_event(Channel.OPEN_INTEREST, 1, 1, snapshot=True), 100.0)
    history.observe(market_event(Channel.OPEN_INTEREST, 2, 2, gap=True), None)
    status = history.snapshot(as_of_ns=3, stale_after_ms=100).status
    assert status.reset_required and not status.available
    with pytest.raises(ContractError, match="requires a valid point snapshot"):
        history.observe(market_event(Channel.OPEN_INTEREST, 3, 3), 101.0)
    history.observe(market_event(Channel.OPEN_INTEREST, 4, 4, snapshot=True), 102.0)
    assert history.snapshot(as_of_ns=4, stale_after_ms=100).require() == 102.0


def test_silent_zero_fill_is_impossible() -> None:
    missing: Observation[float] = Observation(
        None, Availability(False, False, None, reason="missing")
    )
    with pytest.raises(FeatureUnavailableError, match="missing"):
        require_numeric(missing)
    with pytest.raises(ContractError, match="cannot expose"):
        Observation(0.0, Availability(True, False, 0.0, reason="warmup"))


def test_tracker_rejects_noncausal_reordering() -> None:
    tracker = AvailabilityTracker()
    tracker.observe(market_event(Channel.TRADE, 2, 2))
    with pytest.raises(ContractError, match="strictly causal"):
        tracker.observe(market_event(Channel.TRADE, 1, 1))
