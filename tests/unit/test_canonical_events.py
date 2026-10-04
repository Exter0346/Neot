from __future__ import annotations

import itertools

import pytest

from neot.data.canonical_events import (
    build_candle_event,
    build_event,
    build_funding_event,
    deterministic_event_id,
    gap_event,
    sort_causal,
)
from neot.data.contracts import (
    Channel,
    ContractError,
    MarketType,
    Provenance,
    QualityFlags,
    ReplayQuality,
)


def provenance(index: int) -> Provenance:
    return Provenance("synthetic", "v1", "fixture", "b" * 64, index)


def trade(
    timestamp: int,
    order: int,
    sequence: int | str | None,
    *,
    receive_time_ns: int | None = None,
):
    return build_event(
        exchange="test",
        market_type=MarketType.PERPETUAL,
        canonical_symbol="ETHUSDT",
        exchange_symbol="ETH-USDT",
        exchange_event_time_ns=timestamp,
        source_order=order,
        source_sequence=sequence,
        receive_time_ns=receive_time_ns,
        channel=Channel.TRADE,
        provenance=provenance(order),
        payload={"price": 10.0 + order},
    )


def test_order_is_deterministic_for_every_input_permutation() -> None:
    rows = [trade(2, 2, 11), trade(1, 1, 10), trade(1, 0, 9)]
    expected = [row.event_id for row in sort_causal(rows)]
    for permutation in itertools.permutations(rows):
        assert [row.event_id for row in sort_causal(permutation)] == expected


def test_numeric_sequence_precedes_source_order_at_same_timestamp() -> None:
    first = trade(1, 9, 100)
    second = trade(1, 0, 101)
    assert sort_causal([second, first]) == [first, second]


def test_duplicate_event_id_is_rejected() -> None:
    row = trade(1, 0, 1)
    with pytest.raises(ContractError, match="duplicate event_id"):
        sort_causal([row, row])


def test_duplicate_source_sequence_is_rejected_within_stream() -> None:
    first = trade(1, 0, 5)
    second = trade(2, 1, 5)
    with pytest.raises(ContractError, match="duplicate source_sequence"):
        sort_causal([first, second])


def test_event_id_is_reproducible() -> None:
    source = provenance(3)
    first = deterministic_event_id(
        provenance=source,
        channel=Channel.TRADE,
        exchange_event_time_ns=50,
        payload={"quantity": 2.0, "price": 1.0},
    )
    second = deterministic_event_id(
        provenance=source,
        channel=Channel.TRADE,
        exchange_event_time_ns=50,
        payload={"price": 1.0, "quantity": 2.0},
    )
    assert first == second


def test_candle_is_published_only_at_close() -> None:
    values = dict(
        exchange="test",
        market_type=MarketType.PERPETUAL,
        canonical_symbol="BTCUSDT",
        exchange_symbol="BTC-USDT",
        window_start_ns=0,
        window_end_ns=60,
        source_order=0,
        provenance=provenance(0),
        payload={"open": 1.0, "high": 2.0, "low": 0.5, "close": 1.5},
    )
    with pytest.raises(ContractError, match="factual close"):
        build_candle_event(observed_at_ns=59, **values)
    candle = build_candle_event(observed_at_ns=60, **values)
    assert candle.exchange_event_time_ns == 60
    assert candle.channel_ready


def test_gap_event_drops_payload_and_sets_reset() -> None:
    row = build_event(
        exchange="test",
        market_type=MarketType.PERPETUAL,
        canonical_symbol="BTCUSDT",
        exchange_symbol="BTC-USDT",
        exchange_event_time_ns=100,
        source_order=0,
        channel=Channel.BOOK_DELTA,
        provenance=provenance(0),
        payload={"side": "bid", "price": 10.0},
        quality=QualityFlags(replay_quality=ReplayQuality.PASS),
    )
    gap = gap_event(row, source_order=1, reason="missing_sequence")
    assert gap.gap_before and gap.reset_required
    assert not gap.channel_available and gap.payload is None


def test_funding_is_published_at_effective_time() -> None:
    values = dict(
        exchange="test",
        market_type=MarketType.PERPETUAL,
        canonical_symbol="BTCUSDT",
        exchange_symbol="BTC-USDT",
        effective_time_ns=100,
        source_order=0,
        provenance=provenance(0),
        funding_rate=0.0001,
    )
    with pytest.raises(ContractError, match="effective time"):
        build_funding_event(observed_at_ns=99, **values)
    funding = build_funding_event(observed_at_ns=101, **values)
    assert funding.exchange_event_time_ns == 100
    assert funding.receive_time_ns == 101


def test_receive_time_never_changes_causal_order() -> None:
    early_sequence = trade(10, 1, 1, receive_time_ns=1_000)
    late_sequence = trade(10, 2, 2, receive_time_ns=1)
    assert sort_causal([late_sequence, early_sequence]) == [early_sequence, late_sequence]
