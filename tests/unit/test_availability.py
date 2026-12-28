from __future__ import annotations

import random
from dataclasses import replace

import pytest

from neot.data.canonical_events import build_event, sort_causal
from neot.data.contracts import (
    Channel,
    ContractError,
    MarketType,
    Provenance,
    QualityFlags,
    ReplayQuality,
    TimeBasis,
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
    assert tracker.observe(market_event(Channel.BOOK_SNAPSHOT, 1, 1, snapshot=True)).ready
    assert tracker.observe(market_event(Channel.BOOK_DELTA, 2, 2)).ready
    gap = market_event(Channel.BOOK_DELTA, 3, 3, gap=True)
    assert tracker.observe(gap).reset_required
    blocked = tracker.observe(market_event(Channel.BOOK_DELTA, 4, 4))
    assert not blocked.available and blocked.reason == "awaiting_valid_snapshot"
    snapshot = market_event(Channel.BOOK_SNAPSHOT, 5, 5, snapshot=True)
    restored = tracker.observe(snapshot)
    assert restored.available and restored.ready and not restored.reset_required
    assert tracker.observe(market_event(Channel.BOOK_DELTA, 6, 6)).ready


def test_a_delta_without_any_snapshot_is_not_a_book() -> None:
    tracker = AvailabilityTracker()
    delta = market_event(Channel.BOOK_DELTA, 1, 1)
    assert tracker.status(delta, as_of_ns=1, stale_after_ms=1).reason == "never_seen"
    assert tracker.observe(delta).reset_required
    assert not tracker.status(delta, as_of_ns=1, stale_after_ms=1).available


@pytest.mark.parametrize(
    "values",
    [
        {"channel": Channel.BOOK_SNAPSHOT, "snapshot": True, "available": False, "ready": False},
        {"channel": Channel.BOOK_SNAPSHOT, "snapshot": True, "ready": False},
        {"channel": Channel.BOOK_SNAPSHOT, "snapshot": None},
        {"channel": Channel.BOOK_SNAPSHOT, "snapshot": False},
        {"channel": Channel.BOOK_DELTA, "snapshot": True},
        {"channel": Channel.BOOK_DELTA, "ready": False},
        {"channel": Channel.BOOK_DELTA, "available": False, "ready": False},
    ],
)
@pytest.mark.parametrize("after_gap", [False, True])
def test_only_a_usable_complete_snapshot_keeps_or_restores_a_book(
    values: dict[str, object], after_gap: bool
) -> None:
    tracker = AvailabilityTracker()
    tracker.observe(market_event(Channel.BOOK_SNAPSHOT, 1, 1, snapshot=True))
    if after_gap:
        tracker.observe(market_event(Channel.BOOK_DELTA, 2, 2, gap=True))
    status = tracker.observe(market_event(timestamp=3, order=3, **values))  # type: ignore[arg-type]
    following = tracker.observe(market_event(Channel.BOOK_DELTA, 4, 4))
    # A usable delta that merely claims completeness continues a healthy book, nothing more.
    continues = values == {"channel": Channel.BOOK_DELTA, "snapshot": True} and not after_gap
    assert status.ready is status.available is continues
    assert following.ready is following.available is continues
    assert tracker.observe(market_event(Channel.BOOK_SNAPSHOT, 5, 5, snapshot=True)).ready


@pytest.mark.parametrize(
    "channel", [Channel.BOOK_TICKER, Channel.TRADE, Channel.MARK_PRICE, Channel.OPEN_INTEREST]
)
def test_point_channels_recover_from_a_gap_with_the_next_ready_event(channel: Channel) -> None:
    tracker = AvailabilityTracker()
    assert tracker.observe(market_event(channel, 1, 1)).ready
    gap = market_event(channel, 2, 2, gap=True)
    assert tracker.observe(gap).reset_required
    assert not tracker.status(gap, as_of_ns=2, stale_after_ms=1).available
    waiting = tracker.observe(market_event(channel, 3, 3, ready=False))
    assert not waiting.available and waiting.reason == "awaiting_ready_event"
    assert tracker.observe(market_event(channel, 4, 4)).ready
    # Without a gap an unavailable event does not require anything special either.
    lost = tracker.observe(market_event(channel, 5, 5, available=False, ready=False))
    assert not lost.available and not lost.reset_required and lost.reason == "unavailable"
    assert tracker.observe(market_event(channel, 6, 6)).ready


@pytest.mark.parametrize(
    "flags", [{"row_excluded": True}, {"replay_quality": ReplayQuality.FAIL}, {"crossed": True}]
)
def test_quality_flags_make_events_unavailable(flags: dict[str, object]) -> None:
    tracker = AvailabilityTracker()
    quality = QualityFlags(snapshot_complete=True, **flags)  # type: ignore[arg-type]
    book = replace(market_event(Channel.BOOK_SNAPSHOT, 1, 1), quality=quality)
    assert not tracker.observe(book).available
    assert not tracker.observe(market_event(Channel.BOOK_DELTA, 2, 2)).available
    if "crossed" not in flags:
        trade = replace(market_event(Channel.TRADE, 1, 1), quality=quality)
        assert not tracker.observe(trade).available
        assert tracker.observe(market_event(Channel.TRADE, 2, 2)).ready


def test_tracker_accepts_a_snapshot_and_its_delta_at_one_nanosecond() -> None:
    tracker = AvailabilityTracker()
    snapshot = market_event(Channel.BOOK_SNAPSHOT, 5, 10, snapshot=True)
    delta = market_event(Channel.BOOK_DELTA, 5, 11)
    assert sort_causal([delta, snapshot]) == [snapshot, delta]
    assert tracker.observe(snapshot).ready and tracker.observe(delta).ready


@pytest.mark.parametrize("limit", [float("nan"), float("inf"), -1.0])
def test_freshness_limits_must_be_finite(limit: float) -> None:
    tracker = AvailabilityTracker()
    row = market_event(Channel.TRADE, 1, 1)
    tracker.observe(row)
    history = oi_window((1, 100.0), (2, 110.0))
    with pytest.raises(ContractError, match="stale_after_ms"):
        tracker.status(row, as_of_ns=1, stale_after_ms=limit)
    with pytest.raises(ContractError, match="stale_after_ms"):
        history.snapshot(as_of_ns=10**15, stale_after_ms=limit)
    with pytest.raises(ContractError, match="baseline_tolerance_ms"):
        history.change(as_of_ns=3, horizon_ms=1, stale_after_ms=1, baseline_tolerance_ms=limit)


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


MINUTE = 60_000_000_000


def oi_event(timestamp: int, order: int, **changes: object):
    return market_event(Channel.OPEN_INTEREST, timestamp, order, **changes)  # type: ignore[arg-type]


def oi_window(*points: tuple[int, float]) -> OpenInterestWindow:
    history = OpenInterestWindow()
    for order, (timestamp, value) in enumerate(points, start=1):
        history.observe(oi_event(timestamp, order), value)
    return history


def test_oi_snapshot_is_not_a_ready_five_minute_change() -> None:
    history = OpenInterestWindow()
    first = market_event(Channel.OPEN_INTEREST, 1_000_000_000, 1, snapshot=True)
    history.observe(first, 1_000.0)
    point = history.snapshot(as_of_ns=1_000_000_001, stale_after_ms=300_000)
    change = history.change(
        as_of_ns=1_000_000_001,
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
    early = history.change(as_of_ns=end, horizon_ms=300_000, stale_after_ms=300_000)
    assert early.status.reason == "insufficient_history"
    change = history.change(as_of_ns=end + 1, horizon_ms=300_000, stale_after_ms=300_000)
    assert change.status.ready
    assert change.require() == pytest.approx(10.0)


def test_oi_gap_hides_the_value_until_the_next_ready_point() -> None:
    history = OpenInterestWindow()
    history.observe(market_event(Channel.OPEN_INTEREST, 1, 1, snapshot=True), 100.0)
    history.observe(market_event(Channel.OPEN_INTEREST, 2, 2, gap=True), None)
    status = history.snapshot(as_of_ns=3, stale_after_ms=100).status
    assert status.reset_required and not status.available
    history.observe(market_event(Channel.OPEN_INTEREST, 3, 3, ready=False), 101.0)
    assert history.snapshot(as_of_ns=4, stale_after_ms=100).status == status
    # A point is complete in itself, whether or not it is marked as a snapshot.
    history.observe(market_event(Channel.OPEN_INTEREST, 4, 4), 102.0)
    assert history.snapshot(as_of_ns=5, stale_after_ms=100).require() == 102.0
    history.observe(market_event(Channel.OPEN_INTEREST, 6, 6, gap=True), None)
    history.observe(market_event(Channel.OPEN_INTEREST, 7, 7, available=False, ready=False), None)
    assert history.snapshot(as_of_ns=8, stale_after_ms=100).status.reset_required
    # Every earlier decision still gets the answer it got at the time.
    answers = [history.snapshot(as_of_ns=at, stale_after_ms=100).value for at in range(1, 9)]
    assert answers == [None, 100.0, None, None, 102.0, 102.0, None, None]


def test_oi_change_is_not_measured_across_a_gap() -> None:
    history = OpenInterestWindow()
    second = 1_000_000_000
    history.observe(oi_event(second, 1), 100.0)
    history.observe(oi_event(2 * second, 2), 110.0)
    values = {"horizon_ms": 1_000, "stale_after_ms": 10_000}
    before = history.change(as_of_ns=2 * second + 1, **values)
    assert before.require() == pytest.approx(10.0)
    history.observe(oi_event(3 * second, 3, gap=True), None)
    history.observe(oi_event(4 * second, 4), 120.0)
    after = history.change(as_of_ns=4 * second + 1, horizon_ms=2_000, stale_after_ms=10_000)
    assert after.status.available and after.status.reason == "insufficient_history"
    assert history.change(as_of_ns=2 * second + 1, **values) == before
    history.observe(oi_event(5 * second, 5), 126.0)
    beyond = history.change(as_of_ns=5 * second + 1, **values)
    assert beyond.require() == pytest.approx(5.0)


def test_oi_window_recovers_with_the_same_events_as_the_tracker() -> None:
    rng = random.Random(41)
    recoveries = 0
    for _ in range(200):
        tracker, history = AvailabilityTracker(), OpenInterestWindow()
        waiting = False
        for order in range(1, 12):
            kind = rng.choice(["marked", "plain", "unready", "lost", "excluded", "gap", "reset"])
            event = oi_event(
                order,
                order,
                snapshot=True if kind == "marked" else None,
                gap=kind == "gap",
                available=kind not in {"lost", "reset"},
                ready=kind not in {"unready", "lost", "reset"},
            )
            if kind == "reset":
                event = replace(event, reset_required=True)
            if kind == "excluded":
                event = replace(event, quality=QualityFlags(row_excluded=True))
            tracked = tracker.observe(event)
            history.observe(event, float(order))
            seen = history.snapshot(as_of_ns=order + 1, stale_after_ms=1).status
            assert (seen.ready, seen.reset_required) == (tracked.ready, tracked.reset_required)
            recoveries += waiting and seen.ready
            waiting = seen.reset_required
    assert recoveries > 100


@pytest.mark.parametrize(
    "value",
    [-1.0, float("nan"), float("inf"), 10**400, "5"],
    ids=["negative", "nan", "infinite", "too large", "text"],
)
def test_an_invalid_oi_value_hides_the_previous_one(value: object) -> None:
    history = oi_window((10, 5.0))
    history.observe(oi_event(20, 2), value)  # type: ignore[arg-type]
    assert history.snapshot(as_of_ns=20, stale_after_ms=1).require() == 5.0
    assert history.snapshot(as_of_ns=21, stale_after_ms=1).status.reason == "unavailable"
    history.observe(oi_event(30, 3), 6.0)
    assert history.snapshot(as_of_ns=31, stale_after_ms=1).require() == 6.0


def test_later_oi_events_never_change_an_earlier_answer() -> None:
    rng = random.Random(20260903)
    stale_ms = 5 / 1_000_000
    flips = 0
    reasons: set[str] = set()
    for _ in range(400):
        history = OpenInterestWindow()
        known: dict[int, Observation[float]] = {}
        now_ns = 1_000_000
        for order in range(1, rng.randrange(3, 12)):
            kind = rng.choice(["point", "point", "point", "unready", "lost", "bad", "gap", "reset"])
            event = oi_event(
                now_ns,
                order,
                gap=kind == "gap",
                available=kind not in {"lost", "reset"},
                ready=kind not in {"unready", "lost", "reset"},
            )
            event = replace(event, reset_required=kind in {"gap", "reset"})
            history.observe(event, -1.0 if kind == "bad" else float(order))
            flips += sum(
                history.snapshot(as_of_ns=at_ns, stale_after_ms=stale_ms) != answer
                for at_ns, answer in known.items()
            )
            # Everything up to the time of this event is settled now; what follows it is not.
            next_ns = now_ns + rng.choice([0, 1, 2, 7])
            for at_ns in range(now_ns - 1, next_ns + 1):
                known[at_ns] = history.snapshot(as_of_ns=at_ns, stale_after_ms=stale_ms)
                reasons.add(known[at_ns].status.reason)
            now_ns = next_ns
    assert flips == 0
    assert reasons == {
        "point_snapshot",
        "stale",
        "unavailable",
        "awaiting_ready_event",
        "never_seen",
    }


def test_oi_uses_only_points_strictly_before_the_decision_time() -> None:
    history = oi_window((10, 5.0), (20, 6.0))
    assert history.snapshot(as_of_ns=10, stale_after_ms=1).status.reason == "never_seen"
    assert history.snapshot(as_of_ns=15, stale_after_ms=1).require() == 5.0
    assert history.snapshot(as_of_ns=20, stale_after_ms=1).require() == 5.0
    assert history.snapshot(as_of_ns=21, stale_after_ms=1).require() == 6.0
    # Nothing was known earlier, whether the question comes before the first point or after it.
    assert history.snapshot(as_of_ns=9, stale_after_ms=1).status.reason == "never_seen"


def test_oi_history_does_not_answer_for_points_it_no_longer_holds() -> None:
    history = OpenInterestWindow(max_points=2)
    for order, timestamp in enumerate((10, 20, 30), start=1):
        history.observe(oi_event(timestamp, order), float(order))
    assert history.snapshot(as_of_ns=21, stale_after_ms=1).require() == 2.0
    for at_ns in (9, 15, 20):
        with pytest.raises(ContractError, match="precedes OI history"):
            history.snapshot(as_of_ns=at_ns, stale_after_ms=1)
    # Repeated gap markers say nothing new and push nothing out.
    for order, timestamp in enumerate(range(40, 50), start=4):
        history.observe(oi_event(timestamp, order, gap=True), None)
    assert history.snapshot(as_of_ns=40, stale_after_ms=1).require() == 3.0


@pytest.mark.parametrize(
    "marker", [{"available": False, "ready": False}, {"ready": False}, {"excluded": True}]
)
def test_oi_marker_hides_the_value_until_the_next_ready_point(marker: dict[str, object]) -> None:
    history = oi_window((10, 1_000.0))
    if "excluded" in marker:
        event = replace(oi_event(20, 2), quality=QualityFlags(row_excluded=True))
    else:
        event = oi_event(20, 2, **marker)
    history.observe(event, None if event.payload is None else 1_000.0)
    # The marker is not known before its own time and hides the value from then on.
    assert history.snapshot(as_of_ns=20, stale_after_ms=100).require() == 1_000.0
    hidden = history.snapshot(as_of_ns=21, stale_after_ms=100)
    assert not hidden.status.available and hidden.status.reason == "unavailable"
    history.observe(oi_event(30, 3), 1_100.0)
    assert history.snapshot(as_of_ns=31, stale_after_ms=100).require() == 1_100.0
    # Nothing was known at the start of this horizon either.
    window_ns = 1_000_000
    history.observe(oi_event(25 + window_ns, 4), 1_200.0)
    change = history.change(as_of_ns=26 + window_ns, horizon_ms=1, stale_after_ms=100)
    assert change.value is None and change.status.reason == "insufficient_history"


@pytest.mark.parametrize("field", ["canonical_symbol", "exchange", "market_type", "provenance"])
def test_oi_window_is_bound_to_one_stream(field: str) -> None:
    history = oi_window((10, 1_000.0))
    event = oi_event(20, 2)
    other = {
        "canonical_symbol": "ETHUSDT",
        "exchange": "other",
        "market_type": MarketType.SPOT,
        "provenance": replace(event.provenance, remote_path="other"),
    }[field]
    with pytest.raises(ContractError, match="cannot mix instruments"):
        history.observe(replace(event, **{field: other}), 5.0)
    assert history.snapshot(as_of_ns=21, stale_after_ms=1).require() == 1_000.0


def test_oi_window_rejects_mixed_time_bases() -> None:
    history = oi_window((10, 1_000.0))
    observed = replace(source(2), time_basis=TimeBasis.OBSERVED_TIME)
    with pytest.raises(ContractError, match="time bases"):
        history.observe(replace(oi_event(20, 2), provenance=observed, receive_time_ns=20), 5.0)


def test_oi_change_requires_a_baseline_near_the_horizon_start() -> None:
    now = 600 * MINUTE
    history = oi_window((MINUTE, 1_000.0), (now, 2_000.0))
    values = {"as_of_ns": now + 1, "horizon_ms": 300_000, "stale_after_ms": 1_000}
    assert history.change(**values).status.reason == "insufficient_history"
    five_minutes_before = now + 1 - 5 * MINUTE
    exact_age_ms = (five_minutes_before - MINUTE) / 1_000_000
    ready = history.change(**values, baseline_tolerance_ms=exact_age_ms)
    assert ready.require() == 100.0
    below = history.change(**values, baseline_tolerance_ms=exact_age_ms - 1e-3)
    assert below.value is None and below.status.available


def test_oi_change_is_not_measured_with_a_single_observation() -> None:
    history = oi_window((10, 1_000.0))
    change = history.change(as_of_ns=10 + 2_000_000, horizon_ms=1, stale_after_ms=100)
    assert change.value is None and change.status.reason == "insufficient_history"


def test_oi_points_of_equal_knowledge_time_resolve_by_causal_order() -> None:
    history = oi_window((10, 1_000.0), (10, 1_001.0))
    assert history.snapshot(as_of_ns=11, stale_after_ms=1).require() == 1_001.0
    with pytest.raises(ContractError, match="strict causal order"):
        history.observe(oi_event(10, 1), 999.0)
    with pytest.raises(ContractError, match="strict causal order"):
        history.observe(oi_event(9, 3), 999.0)
    assert history.snapshot(as_of_ns=11, stale_after_ms=1).require() == 1_001.0


def test_silent_zero_fill_is_impossible() -> None:
    missing: Observation[float] = Observation(
        None, Availability(False, False, None, reason="missing")
    )
    with pytest.raises(FeatureUnavailableError, match="missing"):
        require_numeric(missing)
    with pytest.raises(ContractError, match="cannot expose"):
        Observation(0.0, Availability(True, False, 0.0, reason="warmup"))


def test_ready_observation_requires_a_finite_value() -> None:
    ready = Availability(True, True, 0.0)
    assert Observation(0.0, ready).require() == 0.0
    with pytest.raises(ContractError, match="requires a value"):
        Observation(None, ready)
    for value in (float("nan"), float("inf")):
        with pytest.raises(ContractError, match="finite"):
            Observation(value, ready)


def test_tracker_rejects_noncausal_reordering() -> None:
    tracker = AvailabilityTracker()
    tracker.observe(market_event(Channel.TRADE, 2, 2))
    with pytest.raises(ContractError, match="strictly causal"):
        tracker.observe(market_event(Channel.TRADE, 1, 1))
