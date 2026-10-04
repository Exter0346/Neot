from __future__ import annotations

from decimal import Decimal

import pytest
from tests.oracles.causal_reconstruction_oracle import apply_book_oracle, exact_band_oracle

from neot.data.canonical_events import build_event
from neot.data.causal_l2 import (
    L2ReconstructionError,
    OrderBookReconstructor,
    fixed_band_summary,
    reconstruct_l2,
)
from neot.data.contracts import (
    Channel,
    MarketType,
    Provenance,
    QualityFlags,
    ReplayQuality,
)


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


def test_crossed_book_fails_closed_and_streaming_order_is_strict() -> None:
    reconstructor = OrderBookReconstructor()
    reconstructor.observe(snapshot())  # type: ignore[arg-type]
    crossed = book_event(
        Channel.BOOK_DELTA,
        2,
        11,
        {"side": "bid", "price": 101, "quantity": 1},
        previous=10,
    )
    observation = reconstructor.observe(crossed)  # type: ignore[arg-type]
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
