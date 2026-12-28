from __future__ import annotations

import decimal
import random
from dataclasses import replace
from decimal import Decimal

import pytest
from tests.oracles.causal_reconstruction_oracle import (
    BookRow,
    apply_book_oracle,
    book_oracle,
    exact_band_oracle,
)

from neot.data.canonical_events import build_event, causal_order_key, gap_event, sort_causal
from neot.data.causal_l2 import (
    BookObservation,
    L2ReconstructionError,
    OrderBookReconstructor,
    fixed_band_summary,
    reconstruct_l2,
)
from neot.data.contracts import (
    CausalEvent,
    Channel,
    ContractError,
    MarketType,
    Provenance,
    QualityFlags,
    ReplayQuality,
    TimeBasis,
)
from neot.features.availability import AvailabilityTracker


def book_event(
    channel: Channel,
    order: int,
    sequence: int,
    payload: dict[str, object],
    *,
    previous: int | None = None,
) -> object:
    return build_event(
        exchange="test",
        market_type=MarketType.PERPETUAL,
        canonical_symbol="BTCUSDT",
        exchange_symbol="BTC-USDT",
        exchange_event_time_ns=order,
        source_order=order,
        source_sequence=sequence,
        previous_source_sequence=previous,
        channel=channel,
        provenance=Provenance("l2", "v1", "book.jsonl", "b" * 64, order),
        payload=payload,  # type: ignore[arg-type]
        quality=QualityFlags(
            snapshot_complete=channel is Channel.BOOK_SNAPSHOT,
            replay_quality=ReplayQuality.PASS,
        ),
    )


def snapshot(order: int = 1, sequence: int = 10) -> object:
    return book_event(
        Channel.BOOK_SNAPSHOT,
        order,
        sequence,
        {"bids": [["100", "2"], ["99", "3"]], "asks": [["101", "4"], ["102", "5"]]},
    )


def test_snapshot_delta_update_delete_matches_independent_oracle() -> None:
    events = [
        snapshot(),
        book_event(
            Channel.BOOK_DELTA,
            2,
            11,
            {
                "updates": [
                    {"side": "bid", "price": "100", "quantity": "7"},
                    {"side": "ask", "price": "102", "quantity": "0"},
                    {"side": "ask", "price": "103", "quantity": "6"},
                ]
            },
            previous=10,
        ),
    ]
    observations = reconstruct_l2(events)  # type: ignore[arg-type]
    final = observations[-1]
    expected_bids, expected_asks = apply_book_oracle(
        {"100": "2", "99": "3"},
        {"101": "4", "102": "5"},
        [("bid", "100", "7"), ("ask", "102", "0"), ("ask", "103", "6")],
    )
    assert final.ready
    assert [(level.price, level.quantity) for level in final.bids or ()] == expected_bids
    assert [(level.price, level.quantity) for level in final.asks or ()] == expected_asks


def test_missing_snapshot_and_sequence_gap_require_new_snapshot() -> None:
    reconstructor = OrderBookReconstructor()
    first_delta = book_event(
        Channel.BOOK_DELTA,
        1,
        1,
        {"side": "bid", "price": 100, "quantity": 2},
    )
    assert reconstructor.observe(first_delta).reason == "missing_snapshot"  # type: ignore[arg-type]
    assert reconstructor.observe(snapshot(2, 10)).ready  # type: ignore[arg-type]
    gap = book_event(
        Channel.BOOK_DELTA,
        3,
        12,
        {"side": "bid", "price": 100, "quantity": 3},
        previous=11,
    )
    after_gap = reconstructor.observe(gap)  # type: ignore[arg-type]
    assert not after_gap.available and after_gap.reason == "sequence_gap"
    still_invalid = book_event(
        Channel.BOOK_DELTA,
        4,
        13,
        {"side": "bid", "price": 100, "quantity": 4},
        previous=12,
    )
    assert reconstructor.observe(still_invalid).reason == "missing_snapshot"  # type: ignore[arg-type]
    assert reconstructor.observe(snapshot(5, 20)).ready  # type: ignore[arg-type]


def test_locked_book_fails_closed_and_streaming_order_is_strict() -> None:
    reconstructor = OrderBookReconstructor()
    reconstructor.observe(snapshot())  # type: ignore[arg-type]
    locked = book_event(
        Channel.BOOK_DELTA,
        2,
        11,
        {"side": "bid", "price": 101, "quantity": 1},
        previous=10,
    )
    observation = reconstructor.observe(locked)  # type: ignore[arg-type]
    assert observation.reason == "locked_book"
    assert observation.bids is None and observation.asks is None
    with pytest.raises(L2ReconstructionError, match="strict causal order"):
        reconstructor.observe(snapshot())  # type: ignore[arg-type]


def test_exact_decimal_band_matches_independent_oracle() -> None:
    event = book_event(
        Channel.BOOK_SNAPSHOT,
        1,
        1,
        {
            "bids": [["100.2", "1"], ["100.0998", "2"], ["100.0997", "3"]],
            "asks": [["100.4", "4"], ["100.5003", "5"], ["100.5004", "6"]],
        },
    )
    observation = reconstruct_l2([event])[0]  # type: ignore[list-item]
    summary = fixed_band_summary(observation, band_bps=10)
    expected = exact_band_oracle(
        [("100.2", "1"), ("100.0998", "2"), ("100.0997", "3")],
        [("100.4", "4"), ("100.5003", "5"), ("100.5004", "6")],
        10,
    )
    assert (
        summary.bid_levels,
        summary.ask_levels,
        summary.bid_quantity,
        summary.ask_quantity,
    ) == expected
    assert summary.notional_imbalance.is_finite()
    assert summary.bid_notional > Decimal(0)


BIDS = (("100", "2"), ("99", "3"))
ASKS = (("101", "4"), ("102", "5"))
DEEPER_BID = (("bid", "98", "1"),)


def to_event(row: BookRow) -> CausalEvent:
    """Express one oracle row as the canonical event a source adapter would publish."""

    basis = TimeBasis.HISTORICAL_EVENT_TIME if row.receive_ns is None else TimeBasis.OBSERVED_TIME
    payload: dict[str, object] = {"updates": [list(update) for update in row.updates]}
    if row.kind == "snapshot":
        payload = {side: [list(x) for x in getattr(row, side)] for side in ("bids", "asks")}
    event = build_event(
        exchange="test",
        market_type=MarketType.PERPETUAL,
        canonical_symbol="BTCUSDT",
        exchange_symbol="BTC-USDT",
        exchange_event_time_ns=row.event_ns,
        receive_time_ns=row.receive_ns,
        source_order=row.order,
        source_sequence=row.sequence,
        previous_source_sequence=row.previous,
        channel=Channel.BOOK_SNAPSHOT if row.kind == "snapshot" else Channel.BOOK_DELTA,
        provenance=Provenance("l2", "v1", "book.jsonl", "b" * 64, row.order, time_basis=basis),
        payload=payload,  # type: ignore[arg-type]
        ready=row.usable,
        quality=QualityFlags(snapshot_complete=row.kind == "snapshot"),
    )
    if row.kind == "reset":
        return replace(
            event,
            payload=None,
            channel_available=False,
            channel_ready=False,
            channel_age_ms=None,
            reset_required=True,
        )
    return gap_event(event, source_order=row.order, reason="gap") if row.kind == "gap" else event


def full(order: int, sequence: int | str | None = None, **changes: object) -> BookRow:
    values: dict[str, object] = {"event_ns": order, "bids": BIDS, "asks": ASKS}
    return BookRow(order, "snapshot", sequence=sequence, **{**values, **changes})  # type: ignore[arg-type]


def step(order: int, sequence: int | str | None = None, **changes: object) -> BookRow:
    values: dict[str, object] = {"event_ns": order, "updates": DEEPER_BID}
    return BookRow(order, "delta", sequence=sequence, **{**values, **changes})  # type: ignore[arg-type]


def replay(*rows: BookRow) -> list[BookObservation]:
    """Reconstruct in both APIs, compare with the independent oracle, and return the books."""

    events = [to_event(row) for row in rows]
    observations = list(reconstruct_l2(events))
    book = OrderBookReconstructor()
    ordered = sorted(events, key=causal_order_key)
    assert [book.observe(event) for event in ordered] == observations
    expected = book_oracle(list(rows))
    assert [observation.ready for observation in observations] == [
        state is not None for state in expected
    ]
    for observation, state in zip(observations, expected, strict=True):
        assert observation.available is observation.ready is not observation.reset_required
        if state is None:
            assert observation.bids is None and observation.asks is None
            assert observation.age_ms is None and not observation.sequence_verified
            continue
        assert [(level.price, level.quantity) for level in observation.bids or ()] == state.bids
        assert [(level.price, level.quantity) for level in observation.asks or ()] == state.asks
        assert observation.sequence_verified is state.proven
    return observations


def reasons(*rows: BookRow) -> list[str]:
    return [observation.reason for observation in replay(*rows)]


def verified(*rows: BookRow) -> list[bool]:
    return [observation.sequence_verified for observation in replay(*rows)]


def test_sequence_hole_without_declared_previous_is_a_gap() -> None:
    assert reasons(full(1, 10), step(2, 11), step(3, 12)) == ["snapshot", "delta", "delta"]
    assert reasons(full(1, 10), step(2, 12), step(3, 13)) == [
        "snapshot",
        "sequence_gap",
        "missing_snapshot",
    ]
    assert reasons(full(1, 10), step(2, 9))[-1] == "sequence_gap"


@pytest.mark.parametrize(
    ("last", "following"), [("10", "500"), (10, "500"), ("10", 500), ("010", "12"), (10, "10")]
)
def test_numeric_text_sequences_are_checked_as_numbers(last: object, following: object) -> None:
    rows = full(1, last), step(2, following)  # type: ignore[arg-type]
    assert reasons(*rows) == ["snapshot", "sequence_gap"]


def test_numeric_text_and_integers_continue_one_chain() -> None:
    assert verified(full(1, "9"), step(2, 10), step(3, "011", previous="10")) == [True] * 3


def test_opaque_sequences_are_verified_only_by_a_declared_previous() -> None:
    assert verified(full(1, "a"), step(2, "b"), step(3, "c", previous="b")) == [True, False, False]
    assert verified(full(1, "a"), step(2, "b", previous="a")) == [True, True]
    assert verified(full(1, 10), step(2, "b")) == [True, False]
    assert reasons(full(1, "a"), step(2, "a")) == ["snapshot", "sequence_gap"]
    assert reasons(full(1, "a"), step(2, "b", previous="z")) == ["snapshot", "sequence_gap"]


def test_an_unproven_link_stays_unverified_until_the_next_snapshot() -> None:
    rows = full(1, 10), step(2), step(3, 500), step(4, 501), full(5, 600), step(6, 601)
    assert verified(*rows) == [True, False, False, False, True, True]
    assert verified(full(1), step(2, 11, previous=10), step(3, 12)) == [False, False, False]


def test_declared_previous_is_checked_even_without_a_current_sequence() -> None:
    assert reasons(full(1, 10), step(2, previous=99)) == ["snapshot", "sequence_gap"]
    assert verified(full(1, 10), step(2, previous=10)) == [True, False]


def test_declared_previous_cannot_justify_a_sequence_moving_back() -> None:
    assert reasons(full(1, 10), step(2, 5, previous=10)) == ["snapshot", "sequence_gap"]
    assert reasons(full(1, 10), step(2, 25, previous=10)) == ["snapshot", "delta"]


@pytest.mark.parametrize("outdated", [10, "11"])
def test_an_older_snapshot_never_rolls_the_book_back(outdated: int | str) -> None:
    rows = full(1, 10), step(2, 11), step(3, 12)
    assert reasons(*rows, full(4, outdated), step(5, 13))[-2:] == [
        "outdated_snapshot",
        "missing_snapshot",
    ]
    # A reset does not make the older state newer; the current sequence or a later one does.
    gap = BookRow(4, "gap", 4, sequence=15)
    assert reasons(*rows, gap, full(5, outdated))[-1] == "outdated_snapshot"
    assert reasons(*rows, gap, full(5, 12))[-1] == "snapshot"


def test_only_a_declared_restart_lets_the_sequence_start_over() -> None:
    before = full(1, 1000), step(2, 1001)
    restarted = full(4, 5), step(5, 6), full(6, 6)
    assert reasons(*before, BookRow(3, "reset", 3), *restarted) == [
        *("snapshot", "delta", "explicit_gap_or_unavailable"),
        *("snapshot", "delta", "snapshot"),
    ]
    # A gap says that events are missing, not that the numbering changed.
    assert reasons(*before, BookRow(3, "gap", 3), *restarted)[3:] == [
        *("outdated_snapshot", "missing_snapshot", "outdated_snapshot"),
    ]


def test_one_absurd_sequence_does_not_block_the_book_after_a_reset() -> None:
    corrupt = full(1, 1000), full(2, 10**15), full(3, 1002)
    assert reasons(*corrupt)[-1] == "outdated_snapshot"
    assert reasons(*corrupt, BookRow(4, "reset", 4), full(5, 1003), step(6, 1004))[-2:] == [
        "snapshot",
        "delta",
    ]


def test_snapshot_and_delta_of_one_nanosecond_follow_their_sequence() -> None:
    rows = step(1, 11, event_ns=5, previous=10), full(2, 10, event_ns=5)
    assert reasons(*rows) == ["snapshot", "delta"]
    tracker = AvailabilityTracker()
    assert [tracker.observe(event).ready for event in sort_causal(map(to_event, rows))] == [
        True,
        True,
    ]


def test_a_late_event_invalidates_the_book_without_undoing_earlier_rows() -> None:
    prefix = full(1, 10, receive_ns=2), step(8, 11, receive_ns=9)
    late = step(12, event_ns=7, receive_ns=28)
    rows = replay(*prefix, late, step(29, 13, receive_ns=30), full(31, 14, receive_ns=32))
    assert [row.reason for row in rows] == [
        "snapshot",
        "delta",
        "late_source_event",
        "missing_snapshot",
        "snapshot",
    ]
    assert rows[:2] == replay(*prefix)
    # The same exchange time is not late.
    assert reasons(*prefix, step(12, event_ns=8, receive_ns=28))[-1] == "delta"
    assert reasons(*prefix, full(12, event_ns=7, receive_ns=28))[-1] == "late_source_event"


def test_a_proven_sequence_outranks_the_clocks_of_two_services() -> None:
    # A REST snapshot is stamped when the response is produced, which can be a few milliseconds
    # after a delta that already continues it was stamped by the stream service.
    snapshot = full(1, 10, event_ns=1005, receive_ns=1100)
    linked = step(2, 12, event_ns=1003, receive_ns=1101, previous=10)
    assert verified(snapshot, linked) == [True, True]
    newer = full(3, 12, event_ns=1002, receive_ns=1102)
    assert reasons(snapshot, linked, newer) == ["snapshot", "delta", "snapshot"]
    # Without a sequence the latest time behind the book decides, not that of the last event.
    unproven = step(3, event_ns=1004, receive_ns=1102)
    assert reasons(snapshot, linked, unproven)[-1] == "late_source_event"


@pytest.mark.parametrize("receive_ns", [None, 20])
def test_a_delta_delivered_twice_is_applied_once(receive_ns: int | None) -> None:
    rows = full(1, 10, receive_ns=receive_ns), step(2, "11", receive_ns=receive_ns, previous=10)
    copy = step(3, 11, receive_ns=receive_ns, previous="10")
    after = step(4, 12, receive_ns=receive_ns)
    observations = replay(*rows, copy, after)
    assert [row.reason for row in observations] == ["snapshot", "delta", "duplicate_delta", "delta"]
    assert observations[2].bids == observations[1].bids
    assert all(row.sequence_verified for row in observations)
    # The same sequence with other content is not a copy, and neither is an unnumbered delta.
    other = replace(copy, updates=(("bid", "98", "2"),))
    assert reasons(*rows, other)[-1] == "sequence_gap"
    assert reasons(*rows, replace(copy, previous=None))[-1] == "sequence_gap"
    assert reasons(full(1), step(2), step(3)) == ["snapshot", "delta", "delta"]


def test_a_snapshot_after_a_gap_may_have_a_slightly_older_exchange_time() -> None:
    rows = (
        full(90, 1, receive_ns=91),
        step(100, 2, receive_ns=101),
        BookRow(104, "gap", 104, 105, sequence=9),
        full(106, 9, event_ns=99, receive_ns=110),
    )
    assert reasons(*rows)[-1] == "snapshot"


def test_a_truly_crossed_book_is_rejected_in_both_channels() -> None:
    assert reasons(full(1, bids=(("102", "1"),), asks=(("101", "1"),))) == ["crossed_book"]
    crossing = step(2, updates=(("bid", "101.5", "1"),))
    assert reasons(full(1), crossing) == ["snapshot", "crossed_book"]


@pytest.mark.parametrize("side", ["bids", "asks"])
def test_an_empty_snapshot_side_makes_the_book_unavailable(side: str) -> None:
    rows = replay(full(1), full(2, **{side: ()}), step(3))
    assert [row.reason for row in rows] == ["snapshot", "empty_book_side", "missing_snapshot"]


def test_a_delta_that_empties_a_side_makes_the_book_unavailable() -> None:
    emptied = step(2, updates=(("ask", "101", "0"), ("ask", "102", "0")))
    assert reasons(full(1), emptied, step(3))[1:] == ["empty_book_side", "missing_snapshot"]


MALFORMED = [
    ("snapshot", {"asks": [["101", "1"]]}),
    ("snapshot", {"bids": [["NaN", "1"]], "asks": [["101", "1"]]}),
    ("snapshot", {"bids": [["100", "Infinity"]], "asks": [["101", "1"]]}),
    ("snapshot", {"bids": [["100", "0"]], "asks": [["101", "1"]]}),
    ("snapshot", {"bids": [["100", "1"], ["100.0", "2"]], "asks": [["101", "1"]]}),
    ("delta", {"updates": [["bid", "99", "-1"]]}),
    ("delta", {"updates": [["bid", "sNaN", "1"]]}),
    ("delta", {"updates": [["bid", "-Infinity", "1"]]}),
    ("delta", {"updates": [["bid", "text", "1"]]}),
    ("delta", {"updates": [["middle", "99", "1"]]}),
    ("delta", {"updates": []}),
]


@pytest.mark.parametrize(("kind", "payload"), MALFORMED)
def test_a_malformed_event_invalidates_the_book_before_raising(
    kind: str, payload: dict[str, object]
) -> None:
    source = to_event(full(2) if kind == "snapshot" else step(2))
    book = OrderBookReconstructor()
    assert book.observe(to_event(full(1))).ready
    with pytest.raises(L2ReconstructionError):
        book.observe(replace(source, payload=payload))
    assert book.observe(to_event(step(3))).reason == "missing_snapshot"
    assert book.observe(to_event(full(4))).ready


def test_an_out_of_order_event_invalidates_the_book_before_raising() -> None:
    book = OrderBookReconstructor()
    book.observe(to_event(full(5)))
    with pytest.raises(L2ReconstructionError, match="strict causal order"):
        book.observe(to_event(step(4)))
    assert book.observe(to_event(step(6))).reason == "missing_snapshot"


@pytest.mark.parametrize("complete", [None, False])
def test_an_incomplete_snapshot_is_not_a_book(complete: bool | None) -> None:
    event = to_event(full(2))
    event = replace(event, quality=QualityFlags(snapshot_complete=complete))
    book = OrderBookReconstructor()
    assert book.observe(to_event(full(1))).ready
    assert book.observe(event).reason == "incomplete_snapshot"
    assert book.observe(to_event(step(3))).reason == "missing_snapshot"


@pytest.mark.parametrize(
    "flags",
    [
        {"row_excluded": True},
        {"replay_quality": ReplayQuality.FAIL},
        {"crossed": True},
        {"locked": True},
    ],
)
@pytest.mark.parametrize("kind", ["snapshot", "delta"])
def test_quality_flags_make_the_book_unavailable(kind: str, flags: dict[str, object]) -> None:
    event = to_event(full(2) if kind == "snapshot" else step(2))
    quality = QualityFlags(snapshot_complete=kind == "snapshot", **flags)  # type: ignore[arg-type]
    rows = reconstruct_l2([to_event(full(1)), replace(event, quality=quality), to_event(step(3))])
    assert [row.reason for row in rows] == ["snapshot", "rejected_by_quality", "missing_snapshot"]


def test_duplicate_source_order_is_rejected_across_book_channels() -> None:
    events = [to_event(full(1, 10)), replace(to_event(step(2, 11)), source_order=1)]
    for reconstruct in (reconstruct_l2, sort_causal):
        with pytest.raises(ContractError, match="duplicate source_order"):
            reconstruct(events)


def test_one_book_cannot_mix_time_units() -> None:
    now_ns = 1_700_000_000_000_000_000
    rows = full(1, event_ns=now_ns // 1_000_000), step(2, event_ns=now_ns)
    with pytest.raises(ContractError, match="coarser unit"):
        reconstruct_l2(map(to_event, rows))


def test_decimal_results_do_not_depend_on_the_ambient_context() -> None:
    row = full(1, bids=(("100.123456", "1.23456789"),), asks=(("100.2", "2"),))
    expected = fixed_band_summary(replay(row)[0], band_bps=10)
    with decimal.localcontext() as context:
        context.prec = 3
        context.traps[decimal.InvalidOperation] = False
        assert fixed_band_summary(replay(row)[0], band_bps=10) == expected
        with pytest.raises(L2ReconstructionError):
            replay(full(1, bids=(("text", "1"),)))
    assert expected.bid_notional == Decimal("100.123456") * Decimal("1.23456789")


def random_rows(rng: random.Random, *, observed: bool) -> list[BookRow]:
    clock = arrival = 10
    sequence = 10
    rows = [full(1, sequence, event_ns=clock, receive_ns=arrival if observed else None)]
    for order in range(2, 26):
        clock += rng.choice([0, 1, 2])
        event_ns = clock - (rng.random() < 0.05) * 3
        arrival = max(arrival, clock) + rng.choice([0, 0, 1])
        previous = sequence if rng.random() < 0.4 else None
        sequence += rng.choices([1, 2, 5], [30, 1, 1])[0]
        named: int | str | None = sequence if rng.random() < 0.6 else f"0{sequence}"
        if rng.random() < 0.04:
            named = rng.choice([None, "opaque"])
        common = {
            "event_ns": event_ns,
            "receive_ns": arrival if observed else None,
            "usable": rng.random() > 0.03,
        }
        kind = rng.random()
        if rows[-1].kind == "delta" and rng.random() < 0.04:
            rows.append(replace(rows[-1], order=order, **common))
        elif kind < 0.02:
            rows.append(BookRow(order, "reset", **{**common, "usable": True}))
            sequence = rng.randrange(10)
        elif kind < 0.05:
            rows.append(BookRow(order, "gap", **{**common, "usable": True}, sequence=named))
        elif kind < 0.3:
            older = sequence - rng.choice([0, 0, 0, 4])
            bids = ((str(rng.choice([97, 99, 99, 101])), "1"), ("96", "2"))
            rows.append(full(order, older, **common, bids=bids))
        else:
            side, prices = rng.choice([("bid", (98, 99, 100, 102)), ("ask", (101, 102, 103))])
            update = (side, str(rng.choice(prices)), rng.choice(["0", "1", "2.5"]))
            rows.append(step(order, named, **common, previous=previous, updates=(update,)))
    return rows


@pytest.mark.parametrize("observed", [False, True])
def test_random_streams_match_the_oracle_and_never_revise_the_past(observed: bool) -> None:
    rng = random.Random(20_240_601)
    seen: set[str] = set()
    for _ in range(150):
        rows = random_rows(rng, observed=observed)
        observations = replay(*rows)
        seen.update(observation.reason for observation in observations)
        cut = rng.choice(rows).known_ns
        prefix = replay(*(row for row in rows if row.known_ns < cut))
        assert observations[: len(prefix)] == prefix
        tracker = AvailabilityTracker()
        ordered = sorted(map(to_event, rows), key=causal_order_key)
        for event, observation in zip(ordered, observations, strict=True):
            # The tracker knows only declared state, so it may be ready without a valid book.
            assert tracker.observe(event).ready or not observation.ready
    expected = {"snapshot", "delta", "sequence_gap", "missing_snapshot", "outdated_snapshot"}
    expected |= {"crossed_book", "locked_book", "explicit_gap_or_unavailable"}
    expected |= {"available_not_ready_requires_snapshot", "duplicate_delta"}
    expected |= {"late_source_event"} if observed else set()
    assert seen >= expected
