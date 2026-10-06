"""Causal trade deduplication and fixed-window FLOW reconstruction.

The module consumes canonical :class:`~neot.data.contracts.CausalEvent` rows.
It deliberately does not parse exchange archives or materialize a particular
corpus.  Exchange adapters must map their trade-side semantics to aggressor
``buy``/``sell`` before constructing the canonical event.
"""

from __future__ import annotations

import math
from collections.abc import Iterable
from dataclasses import dataclass
from itertools import pairwise

from neot.data.canonical_events import causal_order_key, stream_key
from neot.data.contracts import CausalEvent, Channel, ContractError, TimeBasis


class FlowReconstructionError(ContractError):
    """Raised when canonical trade identities or values conflict."""


@dataclass(frozen=True, slots=True)
class FlowTrade:
    """Validated executable trade observation in canonical event order."""

    event: CausalEvent
    trade_id: str
    side: str
    price: float
    quantity: float
    notional: float


@dataclass(frozen=True, slots=True)
class FlowReconstruction:
    """Deterministic reconstruction result and data-quality counters."""

    trades: tuple[FlowTrade, ...]
    input_events: int
    exact_duplicates: int
    reordered: bool


@dataclass(frozen=True, slots=True)
class FlowWindow:
    """One right-open causal FLOW window.

    Missing windows expose ``None`` rather than numeric zero.  A real zero,
    such as zero signed quantity in a balanced window, remains distinguishable
    because ``available`` is true.
    """

    start_ns: int
    end_ns: int
    available: bool
    trade_count: int | None
    buy_count: int | None
    sell_count: int | None
    buy_quantity: float | None
    sell_quantity: float | None
    signed_quantity: float | None
    total_quantity: float | None
    total_notional: float | None
    vwap: float | None
    first_price: float | None
    last_price: float | None
    high_price: float | None
    low_price: float | None


def _finite_positive(value: object, name: str) -> float:
    if not isinstance(value, (int, float)) or isinstance(value, bool):
        raise FlowReconstructionError(f"trade {name} must be numeric")
    result = float(value)
    if not math.isfinite(result) or result <= 0:
        raise FlowReconstructionError(f"trade {name} must be finite and positive")
    return result


def _trade_from_event(event: CausalEvent) -> FlowTrade:
    if event.channel is not Channel.TRADE:
        raise FlowReconstructionError("causal FLOW accepts trade events only")
    if not event.channel_available or not event.channel_ready or event.payload is None:
        raise FlowReconstructionError("trade event must be available, ready, and populated")
    raw_trade_id = event.payload.get("trade_id")
    if not isinstance(raw_trade_id, (str, int)) or isinstance(raw_trade_id, bool):
        raise FlowReconstructionError("trade payload requires string/integer trade_id")
    trade_id = str(raw_trade_id)
    if not trade_id:
        raise FlowReconstructionError("trade_id cannot be empty")
    raw_side = event.payload.get("side")
    if not isinstance(raw_side, str):
        raise FlowReconstructionError("trade payload requires aggressor side")
    side = raw_side.lower()
    if side not in {"buy", "sell"}:
        raise FlowReconstructionError("trade side must be buy or sell")
    price = _finite_positive(event.payload.get("price"), "price")
    quantity_value = event.payload.get("quantity", event.payload.get("size"))
    quantity = _finite_positive(quantity_value, "quantity")
    multiplier = event.provenance.contract_multiplier or 1.0
    return FlowTrade(
        event=event,
        trade_id=trade_id,
        side=side,
        price=price,
        quantity=quantity,
        notional=price * quantity * multiplier,
    )


def _trade_identity(trade: FlowTrade) -> tuple[tuple[str, ...], str]:
    return stream_key(trade.event), trade.trade_id


def _economic_fingerprint(trade: FlowTrade) -> tuple[object, ...]:
    return (
        trade.event.exchange_event_time_ns,
        trade.side,
        trade.price,
        trade.quantity,
        trade.event.provenance.contract_multiplier,
    )


def reconstruct_flow(events: Iterable[CausalEvent]) -> FlowReconstruction:
    """Deduplicate and deterministically order a finite historical trade set.

    Exact duplicate trade IDs are retained once.  A duplicate ID carrying a
    different timestamp, side, price, quantity, or multiplier is rejected.
    Input order is irrelevant; receive time is never used for ordering.
    """

    rows = list(events)
    unique: dict[tuple[tuple[str, ...], str], FlowTrade] = {}
    duplicates = 0
    expected_stream: tuple[str, ...] | None = None
    expected_basis: TimeBasis | None = None
    for event in rows:
        trade = _trade_from_event(event)
        if expected_basis is None:
            expected_basis = event.provenance.time_basis
        elif expected_basis is not event.provenance.time_basis:
            raise FlowReconstructionError("one FLOW stream cannot mix time bases")
        current_stream = stream_key(event)
        if expected_stream is None:
            expected_stream = current_stream
        elif current_stream != expected_stream:
            raise FlowReconstructionError("one FLOW reconstruction cannot mix canonical streams")
        identity = _trade_identity(trade)
        prior = unique.get(identity)
        if prior is None:
            unique[identity] = trade
            continue
        if _economic_fingerprint(prior) != _economic_fingerprint(trade):
            raise FlowReconstructionError(f"conflicting duplicate trade_id {trade.trade_id!r}")
        if causal_order_key(trade.event) < causal_order_key(prior.event):
            unique[identity] = trade
        duplicates += 1

    trades = sorted(unique.values(), key=lambda trade: causal_order_key(trade.event))
    if expected_basis is TimeBasis.OBSERVED_TIME and any(
        right.event.exchange_event_time_ns < left.event.exchange_event_time_ns
        for left, right in pairwise(trades)
    ):
        raise FlowReconstructionError("late trade source event cannot revise accepted state")
    event_ids: set[str] = set()
    source_orders: set[tuple[tuple[str, ...], int]] = set()
    for trade in trades:
        if trade.event.event_id in event_ids:
            raise FlowReconstructionError("duplicate event_id after trade deduplication")
        event_ids.add(trade.event.event_id)
        order_identity = (stream_key(trade.event), trade.event.source_order)
        if order_identity in source_orders:
            raise FlowReconstructionError("duplicate source_order after trade deduplication")
        source_orders.add(order_identity)
    original_unique_order = [trade.event.event_id for trade in unique.values()]
    sorted_order = [trade.event.event_id for trade in trades]
    return FlowReconstruction(
        trades=tuple(trades),
        input_events=len(rows),
        exact_duplicates=duplicates,
        reordered=original_unique_order != sorted_order,
    )


def aggregate_flow(
    reconstruction: FlowReconstruction,
    *,
    start_ns: int,
    end_ns: int,
    interval_ns: int,
) -> tuple[FlowWindow, ...]:
    """Aggregate trades into deterministic ``[start, end)`` windows."""

    if start_ns < 0 or end_ns <= start_ns or interval_ns <= 0:
        raise ValueError("invalid causal FLOW interval")
    if (end_ns - start_ns) % interval_ns:
        raise ValueError("FLOW range must be divisible by interval_ns")
    buckets: list[list[FlowTrade]] = [[] for _ in range((end_ns - start_ns) // interval_ns)]
    for trade in reconstruction.trades:
        timestamp = trade.event.knowledge_time_ns
        if start_ns <= timestamp < end_ns:
            buckets[(timestamp - start_ns) // interval_ns].append(trade)

    windows: list[FlowWindow] = []
    for index, trades in enumerate(buckets):
        window_start = start_ns + index * interval_ns
        window_end = window_start + interval_ns
        if not trades:
            windows.append(
                FlowWindow(
                    window_start,
                    window_end,
                    False,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                )
            )
            continue
        buy = [trade for trade in trades if trade.side == "buy"]
        sell = [trade for trade in trades if trade.side == "sell"]
        buy_quantity = sum(trade.quantity for trade in buy)
        sell_quantity = sum(trade.quantity for trade in sell)
        total_quantity = buy_quantity + sell_quantity
        total_notional = sum(trade.notional for trade in trades)
        prices = [trade.price for trade in trades]
        multiplier = trades[0].event.provenance.contract_multiplier or 1.0
        price_quantity = sum(trade.price * trade.quantity * multiplier for trade in trades)
        weighted_quantity = sum(trade.quantity * multiplier for trade in trades)
        windows.append(
            FlowWindow(
                start_ns=window_start,
                end_ns=window_end,
                available=True,
                trade_count=len(trades),
                buy_count=len(buy),
                sell_count=len(sell),
                buy_quantity=buy_quantity,
                sell_quantity=sell_quantity,
                signed_quantity=buy_quantity - sell_quantity,
                total_quantity=total_quantity,
                total_notional=total_notional,
                vwap=price_quantity / weighted_quantity,
                first_price=trades[0].price,
                last_price=trades[-1].price,
                high_price=max(prices),
                low_price=min(prices),
            )
        )
    return tuple(windows)


__all__ = [
    "FlowReconstruction",
    "FlowReconstructionError",
    "FlowTrade",
    "FlowWindow",
    "aggregate_flow",
    "reconstruct_flow",
]
