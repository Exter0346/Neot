from __future__ import annotations

import pytest
from tests.oracles.causal_reconstruction_oracle import flow_oracle

from neot.data.canonical_events import build_event
from neot.data.causal_flow import FlowReconstructionError, aggregate_flow, reconstruct_flow
from neot.data.contracts import Channel, MarketType, Provenance


def trade_event(
    *,
    raw_index: int,
    source_order: int,
    sequence: int,
    timestamp_ns: int,
    trade_id: str,
    side: str,
    price: float,
    quantity: float,
) -> object:
    return build_event(
        exchange="test",
        market_type=MarketType.PERPETUAL,
        canonical_symbol="BTCUSDT",
        exchange_symbol="BTC-USDT",
        exchange_event_time_ns=timestamp_ns,
        source_order=source_order,
        source_sequence=sequence,
        channel=Channel.TRADE,
        provenance=Provenance("trades", "v1", "day.csv", "a" * 64, raw_index),
        payload={
            "trade_id": trade_id,
            "side": side,
            "price": price,
            "quantity": quantity,
        },
    )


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
    events = [trade_event(**row) for row in rows]
    result = reconstruct_flow(events)  # type: ignore[arg-type]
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


def test_conflicting_duplicate_trade_id_fails_closed() -> None:
    first = trade_event(
        raw_index=0,
        source_order=0,
        sequence=0,
        timestamp_ns=1,
        trade_id="same",
        side="buy",
        price=100,
        quantity=1,
    )
    conflict = trade_event(
        raw_index=1,
        source_order=1,
        sequence=1,
        timestamp_ns=1,
        trade_id="same",
        side="buy",
        price=100,
        quantity=2,
    )
    with pytest.raises(FlowReconstructionError, match="conflicting duplicate"):
        reconstruct_flow([first, conflict])  # type: ignore[list-item]


def test_flow_windows_keep_unavailable_distinct_from_real_zero() -> None:
    buy = trade_event(
        raw_index=0,
        source_order=0,
        sequence=0,
        timestamp_ns=2,
        trade_id="buy",
        side="buy",
        price=100,
        quantity=1,
    )
    sell = trade_event(
        raw_index=1,
        source_order=1,
        sequence=1,
        timestamp_ns=3,
        trade_id="sell",
        side="sell",
        price=102,
        quantity=1,
    )
    windows = aggregate_flow(
        reconstruct_flow([sell, buy]),  # type: ignore[list-item]
        start_ns=0,
        end_ns=20,
        interval_ns=10,
    )
    assert windows[0].available and windows[0].signed_quantity == 0
    assert windows[0].first_price == 100 and windows[0].last_price == 102
    assert not windows[1].available
    assert windows[1].trade_count is None and windows[1].signed_quantity is None
