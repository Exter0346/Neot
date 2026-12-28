from __future__ import annotations

import decimal
from dataclasses import replace
from itertools import permutations

import pytest
from tests.oracles.causal_reconstruction_oracle import flow_oracle

from neot.data.canonical_events import build_event, gap_event
from neot.data.causal_flow import (
    FlowGap,
    FlowReconstructionError,
    FlowWindow,
    aggregate_flow,
    reconstruct_flow,
)
from neot.data.contracts import (
    CausalEvent,
    Channel,
    ContractError,
    JsonValue,
    MarketType,
    Provenance,
    QualityFlags,
    ReplayQuality,
    SourceSequence,
    TimeBasis,
)


def trade_event(
    *,
    raw_index: int,
    source_order: int,
    sequence: SourceSequence,
    timestamp_ns: int,
    trade_id: str,
    side: str,
    price: float,
    quantity: float,
    previous: SourceSequence = None,
    received_ns: int | None = None,
    market_type: MarketType = MarketType.PERPETUAL,
    multiplier: float | None = None,
    ready: bool = True,
    quality: QualityFlags | None = None,
    channel: Channel = Channel.TRADE,
    remote_path: str = "day.csv",
) -> CausalEvent:
    basis = TimeBasis.HISTORICAL_EVENT_TIME if received_ns is None else TimeBasis.OBSERVED_TIME
    return build_event(
        exchange="test",
        market_type=market_type,
        canonical_symbol="BTCUSDT",
        exchange_symbol="BTC-USDT",
        exchange_event_time_ns=timestamp_ns,
        receive_time_ns=received_ns,
        source_order=source_order,
        source_sequence=sequence,
        previous_source_sequence=previous,
        channel=channel,
        provenance=Provenance(
            "trades",
            "v1",
            remote_path,
            "a" * 64,
            raw_index,
            contract_multiplier=multiplier,
            time_basis=basis,
        ),
        payload={
            "trade_id": trade_id,
            "side": side,
            "price": price,
            "quantity": quantity,
        },
        age_ms=0.0 if received_ns is None else max(0, received_ns - timestamp_ns) / 1_000_000,
        ready=ready,
        quality=quality,
    )


def trade(index: int, at_ns: int, **changes: object) -> CausalEvent:
    """One buy of 1 at 100 whose sequence, order, and ID all equal *index*."""

    values: dict[str, object] = {
        "raw_index": index,
        "source_order": index,
        "sequence": index,
        "timestamp_ns": at_ns,
        "trade_id": str(index),
        "side": "buy",
        "price": 100,
        "quantity": 1,
    }
    return trade_event(**{**values, **changes})  # type: ignore[arg-type]


def outage(index: int, at_ns: int) -> CausalEvent:
    """The feed is reported down, without a sequence and without a declared gap."""

    return replace(
        trade(index, at_ns, sequence=None),
        channel_available=False,
        channel_ready=False,
        channel_age_ms=None,
        payload=None,
    )


def windows(*events: CausalEvent, end_ns: int = 40) -> tuple[FlowWindow, ...]:
    return aggregate_flow(reconstruct_flow(events), start_ns=0, end_ns=end_ns, interval_ns=10)


def masks(*events: CausalEvent, end_ns: int = 40) -> list[tuple[bool, bool]]:
    return [(window.available, window.ready) for window in windows(*events, end_ns=end_ns)]


def test_duplicate_and_out_of_order_trades_match_independent_oracle() -> None:
    rows = [
        dict(
            raw_index=0,
            source_order=20,
            sequence=20,
            timestamp_ns=2_000,
            trade_id="b",
            side="sell",
            price=101.0,
            quantity=2.0,
        ),
        dict(
            raw_index=1,
            source_order=10,
            sequence=10,
            timestamp_ns=1_000,
            trade_id="a",
            side="buy",
            price=100.0,
            quantity=1.0,
        ),
        dict(
            raw_index=2,
            source_order=11,
            sequence=11,
            timestamp_ns=1_000,
            trade_id="a",
            side="buy",
            price=100.0,
            quantity=1.0,
        ),
    ]
    events = [trade_event(**row) for row in rows]  # type: ignore[arg-type]
    result = reconstruct_flow(events)
    oracle_rows = flow_oracle(
        [
            {
                "exchange": "test",
                "symbol": "BTCUSDT",
                "timestamp_ns": row["timestamp_ns"],
                "sequence": row["sequence"],
                "source_order": row["source_order"],
                "trade_id": row["trade_id"],
                "side": row["side"],
                "price": row["price"],
                "quantity": row["quantity"],
            }
            for row in rows
        ]
    )
    assert [trade.trade_id for trade in result.trades] == [row["trade_id"] for row in oracle_rows]
    assert result.exact_duplicates == 1
    assert result.reordered
    assert not reconstruct_flow(sorted(events, key=lambda event: event.source_order)).reordered


@pytest.mark.parametrize(
    "change",
    [
        {"timestamp_ns": 2},
        {"side": "sell"},
        {"price": 101},
        {"quantity": 2},
        {"multiplier": 10.0},
    ],
    ids=lambda change: next(iter(change)),
)
def test_conflicting_duplicate_trade_id_fails_closed(change: dict[str, object]) -> None:
    first = trade(0, 1, trade_id="same")
    conflict = trade(1, 1, **{"trade_id": "same", **change})
    with pytest.raises(FlowReconstructionError, match="conflicting duplicate"):
        reconstruct_flow([first, conflict])


@pytest.mark.parametrize("sequences", [(5, 5), (5, "5"), ("5", "05"), ("tick-a", "tick-a")])
def test_two_trades_cannot_share_one_source_sequence(
    sequences: tuple[SourceSequence, SourceSequence],
) -> None:
    first, second = (
        trade(index, index, sequence=sequence) for index, sequence in enumerate(sequences)
    )
    with pytest.raises(FlowReconstructionError, match="names two trades"):
        reconstruct_flow([first, second])


def test_duplicate_keeps_the_copy_that_became_known_first() -> None:
    first = trade(1, 1, received_ns=5)
    resent = trade(1, 1, received_ns=15, source_order=2, raw_index=2)
    after = trade(2, 16, received_ns=16, source_order=3)
    for rows in permutations([first, resent, after]):
        result = reconstruct_flow(rows)
        assert [item.event for item in result.trades] == [first, after]
        assert result.exact_duplicates == 1 and result.gaps == ()
        counts = [window.trade_count for window in windows(*rows, end_ns=20)]
        assert counts == [1, 1]


def test_copy_under_a_new_sequence_keeps_its_place_in_the_chain() -> None:
    first = trade(1, 0, trade_id="a")
    linked = [first, trade(2, 0, trade_id="a"), trade(3, 1)]
    assert masks(*linked, end_ns=10) == [(True, True)]
    broken = [first, trade(9, 0, previous=8, trade_id="a"), trade(10, 11)]
    assert masks(*broken, end_ns=20) == [(False, False), (True, True)]


def test_streams_bases_channels_and_orders_cannot_be_mixed() -> None:
    first = trade(1, 1)
    cases = {
        "mix canonical streams": trade(2, 2, remote_path="other.csv"),
        "mix time bases": trade(2, 2, received_ns=2),
        "trade events only": trade(2, 2, channel=Channel.LIQUIDATION),
        "duplicate source_order": trade(2, 2, source_order=1),
        "duplicate event_id": replace(trade(2, 2), event_id=first.event_id),
        "mix contract multipliers": trade(2, 2, multiplier=10.0),
    }
    for message, second in cases.items():
        with pytest.raises(FlowReconstructionError, match=message):
            reconstruct_flow([first, second])


def test_flow_windows_keep_unavailable_distinct_from_real_zero() -> None:
    buy = trade(0, 2, trade_id="buy")
    sell = trade(1, 3, trade_id="sell", side="sell", price=102)
    result = windows(sell, buy, end_ns=20)
    assert result[0].available and result[0].signed_quantity == 0
    assert result[0].first_price == 100 and result[0].last_price == 102
    assert result[0].low_price == 100 and result[0].high_price == 102
    assert result[1] == FlowWindow(10, 20, available=False, ready=False)
    assert result[1].trade_count is None and result[1].signed_quantity is None


def test_outage_marker_masks_windows_until_trades_are_accounted_for() -> None:
    before = [trade(1, 1), trade(2, 11)]
    marker = outage(50, 15)
    lost = [*before, marker, trade(9, 25), trade(10, 31)]
    assert masks(*lost) == [(True, False), (False, False), (False, False), (True, True)]
    assert reconstruct_flow(lost).gaps == (FlowGap(11, 15, 25),)
    # The masked window held a good trade, which must not surface as a partial total.
    assert windows(*lost)[1] == FlowWindow(10, 20, available=False, ready=False)

    continued = [*before, marker, trade(3, 25), trade(4, 31)]
    assert masks(*continued) == [(True, False), (False, False), (True, True), (True, True)]
    assert reconstruct_flow(continued).gaps == (FlowGap(11, 15, 15),)


def test_outage_that_never_ends_stays_open() -> None:
    rows = [trade(1, 1), outage(50, 15), outage(51, 22)]
    assert reconstruct_flow(rows).gaps == (FlowGap(1, 15, None),)
    assert masks(*rows) == [(True, False)] + [(False, False)] * 3
    assert reconstruct_flow([outage(50, 15)]).gaps == (FlowGap(None, 15, None),)


def test_declared_gap_marker_restarts_the_chain_at_its_own_sequence() -> None:
    marker = gap_event(trade(12, 15, previous=10), source_order=12, reason="sequence_11_missing")
    rows = [trade(1, 1), marker, trade(13, 25, previous=12)]
    assert masks(*rows, end_ns=30) == [(True, False), (False, False), (True, True)]
    # The same marker listed twice, or next to the trade it was made from, changes nothing.
    template = trade(12, 15)
    repeated = [
        *rows,
        marker,
        gap_event(template, source_order=60, reason="again"),
        replace(template, source_order=61),
    ]
    assert masks(*repeated, end_ns=30) == masks(*rows, end_ns=30)


def test_gap_marker_without_sequence_cannot_be_healed_by_an_older_sequence() -> None:
    marker = replace(outage(50, 15), gap_before=True, reset_required=True)
    rows = [trade(1, 1), marker, trade(2, 25), trade(3, 31)]
    assert masks(*rows) == [(True, False), (False, False), (False, False), (True, True)]


def test_a_venue_may_restart_its_numbering_after_a_declared_reset() -> None:
    gap = replace(outage(50, 15), gap_before=True, reset_required=True)
    restart = replace(gap, gap_before=False)
    before = [trade(1, 1), trade(2, 11)]
    # Sequences start over after any reset; the first complete window attests coverage again.
    renumbered = [trade(60, 25, sequence=1), trade(61, 31, sequence=2), trade(62, 32, sequence=3)]
    for marker in (gap, restart):
        assert masks(*before, marker, *renumbered) == [
            *((True, False), (False, False), (False, False), (True, True)),
        ]
    # Trade IDs start over only when the source declares it. A gap keeps them, because a feed may
    # deliver known trades again after a disconnect.
    known, reused = trade(1, 1), trade(60, 25, sequence=1, trade_id="1", price=200)
    result = reconstruct_flow([known, restart, reused])
    assert [item.price for item in result.trades] == [100, 200] and result.exact_duplicates == 0
    with pytest.raises(FlowReconstructionError, match="conflicting duplicate"):
        reconstruct_flow([known, gap, reused])
    resent = trade(60, 25, sequence=1, trade_id="1", timestamp_ns=1, received_ns=25)
    observed = [replace(known, provenance=resent.provenance, receive_time_ns=1), resent]
    marker = replace(gap, provenance=resent.provenance, receive_time_ns=15)
    assert reconstruct_flow([*observed, marker]).exact_duplicates == 1


def test_one_flow_stream_cannot_mix_time_units() -> None:
    now_ns = 1_700_000_000_000_000_000
    with pytest.raises(ContractError, match="coarser unit"):
        reconstruct_flow([trade(1, now_ns // 1_000_000), trade(2, now_ns)])


def test_declared_previous_sequence_break_is_a_gap() -> None:
    rows = [trade(1, 1), trade(500, 12, previous=499), trade(501, 21, previous=500)]
    result = reconstruct_flow(rows)
    assert result.gaps == (FlowGap(1, 12, 12),)
    assert masks(*rows, end_ns=30) == [(True, False), (False, False), (True, True)]
    assert masks(trade(1, 1), trade(500, 2, previous=499), end_ns=10) == [(False, False)]
    # The declared predecessor is right, but the sequence of the trade itself went backwards.
    assert masks(trade(5, 1), trade(4, 2, previous=5), end_ns=10) == [(False, False)]
    text = [trade(1, 0, sequence="1"), trade(2, 2, sequence="2", previous="01")]
    assert masks(*text, end_ns=10) == [(True, True)]


def test_window_that_closed_before_a_gap_was_known_is_unchanged() -> None:
    prefix = [trade(1, 1), trade(2, 9)]
    for later in (outage(50, 10), trade(500, 10, previous=499)):
        assert windows(*prefix, later)[0] == windows(*prefix)[0]
        assert not windows(*prefix, later)[1].available
        # The span records that trades may be missing since the last good one.
        assert reconstruct_flow([*prefix, later]).gaps[0].last_trade_ns == 9


def test_ready_attests_that_sequences_cover_the_window() -> None:
    # Nothing accounts for the time before the first trade of a record, except at its own instant.
    assert masks(trade(1, 1), trade(2, 9), trade(3, 10), end_ns=20) == [(True, False), (True, True)]
    assert masks(trade(1, 0), trade(2, 9), end_ns=10) == [(True, True)]
    # An unexplained hole and missing sequences leave coverage open without proving a loss.
    assert masks(trade(1, 0), trade(5, 9), end_ns=10) == [(True, False)]
    assert masks(trade(1, 0, sequence=None), end_ns=10) == [(True, False)]
    assert masks(trade(1, 0), trade(2, 9, sequence="x"), end_ns=10) == [(True, False)]
    assert masks(trade(1, 0, sequence="1"), trade(2, 9, sequence="2"), end_ns=10) == [(True, True)]


@pytest.mark.parametrize(
    "change",
    [
        {"quality": QualityFlags(row_excluded=True, replay_quality=ReplayQuality.PASS)},
        {"quality": QualityFlags(replay_quality=ReplayQuality.FAIL)},
        {"ready": False},
    ],
    ids=["row_excluded", "replay_quality_fail", "not_ready"],
)
def test_trade_its_source_does_not_vouch_for_masks_its_window(change: dict[str, object]) -> None:
    rows = [trade(1, 0), trade(2, 11), trade(3, 12, price=1e9, **change), trade(4, 21)]
    result = reconstruct_flow(rows)
    assert [item.trade_id for item in result.trades] == ["1", "2", "4"]
    assert masks(*rows, end_ns=30) == [(True, True), (False, False), (True, True)]


def test_bad_row_does_not_mask_the_next_window_of_an_unsequenced_stream() -> None:
    bad = QualityFlags(row_excluded=True)
    rows = [trade(1, 1, sequence=None, quality=bad), trade(2, 11, sequence=None)]
    assert masks(*rows, end_ns=20) == [(False, False), (True, False)]


def test_late_trade_is_bucketed_when_known_and_revises_nothing() -> None:
    prefix = [trade(1, 1, received_ns=2), trade(2, 8, received_ns=9)]
    late = trade(3, 7, received_ns=28)
    before = windows(*prefix, end_ns=30)
    after = windows(*prefix, late, end_ns=30)
    assert after[:2] == before[:2]
    assert after[2].available and after[2].trade_count == 1


@pytest.mark.parametrize(
    ("market_type", "multiplier", "expected"),
    [
        (MarketType.SPOT, None, 1_000.0),
        (MarketType.PERPETUAL, None, None),
        (MarketType.PERPETUAL, 0.1, 100.0),
        (MarketType.DATED_FUTURE, None, None),
        (MarketType.DATED_FUTURE, 0.1, 100.0),
        (MarketType.INVERSE_PERPETUAL, None, None),
        (MarketType.INVERSE_PERPETUAL, 100.0, 1_000.0),
        (MarketType.UNKNOWN, None, None),
        (MarketType.UNKNOWN, 100.0, None),
    ],
)
def test_notional_needs_an_established_contract_size(
    market_type: MarketType, multiplier: float | None, expected: float | None
) -> None:
    row = trade(1, 0, quantity=10, market_type=market_type, multiplier=multiplier)
    (window,) = windows(row, end_ns=10)
    assert window.available and window.ready
    assert window.total_notional == expected
    assert reconstruct_flow([row]).trades[0].notional == expected
    assert window.total_quantity == 10 and window.vwap == 100


def test_inverse_vwap_divides_quote_value_by_base_quantity() -> None:
    options = {"market_type": MarketType.INVERSE_PERPETUAL, "multiplier": 100.0}
    rows = [trade(1, 0, price=100, **options), trade(2, 1, price=300, quantity=3, **options)]
    (window,) = windows(*rows, end_ns=10)
    # 100 + 300 quote units bought 1 + 1 base units, not the 250 of a linear average.
    assert window.total_notional == 400.0
    assert window.vwap == 200.0


def test_totals_are_exact_on_every_python_version() -> None:
    tenths = [trade(index, index, quantity=0.1) for index in range(10)]
    balanced = [
        trade(1, 1, quantity=0.1),
        trade(2, 2, quantity=0.2),
        trade(3, 3, quantity=0.3, side="sell"),
    ]
    wide = [trade(1, 1, quantity=1234.5, price=2), trade(2, 2, quantity=0.001, price=2)]
    with decimal.localcontext() as context:
        context.prec = 3
        (first,) = windows(*tenths, end_ns=10)
        (second,) = windows(*balanced, end_ns=10)
        (third,) = windows(*wide, end_ns=10)
    # A plain float sum gives 0.9999999999999999 before Python 3.12 and 5.6e-17 for the balance.
    assert first.buy_quantity == first.total_quantity == first.signed_quantity == 1.0
    assert second.signed_quantity == 0.0
    assert (second.buy_quantity, second.sell_quantity, second.total_quantity) == (0.3, 0.3, 0.6)
    assert (third.total_quantity, third.vwap) == (1234.501, 2.0)
    (single,) = windows(trade(1, 1, price=0.1, quantity=3), end_ns=10)
    assert single.vwap == single.high_price == single.low_price == 0.1


@pytest.mark.parametrize(
    ("payload", "message"),
    [
        ({}, "trade_id"),
        ({"trade_id": ""}, "empty"),
        ({"trade_id": 1}, "side"),
        ({"trade_id": 1, "side": "hold"}, "buy or sell"),
        ({"trade_id": 1, "side": "buy", "price": "1"}, "numeric"),
        ({"trade_id": 1, "side": "buy", "price": 0}, "positive"),
    ],
)
def test_malformed_ready_trade_is_rejected(payload: dict[str, JsonValue], message: str) -> None:
    with pytest.raises(FlowReconstructionError, match=message):
        reconstruct_flow([replace(trade(1, 1), payload=payload)])


@pytest.mark.parametrize("bounds", [(-1, 9, 10), (0, 0, 10), (0, 10, 0), (0, 15, 10)])
def test_invalid_window_ranges_are_rejected(bounds: tuple[int, int, int]) -> None:
    start_ns, end_ns, interval_ns = bounds
    with pytest.raises(ValueError, match=r"FLOW (interval|range)"):
        aggregate_flow(
            reconstruct_flow([]), start_ns=start_ns, end_ns=end_ns, interval_ns=interval_ns
        )
