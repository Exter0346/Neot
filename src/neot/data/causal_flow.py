"""Causal trade deduplication and fixed-window FLOW reconstruction.

The module consumes canonical :class:`~neot.data.contracts.CausalEvent` rows.
It deliberately does not parse exchange archives or materialize a particular
corpus.  Exchange adapters must map their trade-side semantics to aggressor
``buy``/``sell`` before constructing the canonical event.
"""

from __future__ import annotations

import math
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from decimal import Context, Decimal

from neot.data.canonical_events import causal_order_key, normalize_sequence, stream_key
from neot.data.contracts import (
    CausalEvent,
    Channel,
    ContractError,
    MarketType,
    SourceSequence,
    require_one_time_unit,
)

# Totals are decimal sums on a private context, so they do not depend on the Python version, the
# order of addition, or the caller's decimal context.
_EXACT = Context(prec=80)


class FlowReconstructionError(ContractError):
    """Raised when canonical trade identities or values conflict."""


@dataclass(frozen=True, slots=True)
class FlowTrade:
    """Validated executable trade observation in canonical event order.

    ``notional`` is in quote currency, or ``None`` when the event does not
    establish the contract size.  ``linked`` is true only when the source
    sequence proves that nothing is missing directly before this trade.
    """

    event: CausalEvent
    trade_id: str
    side: str
    price: float
    quantity: float
    notional: float | None
    linked: bool = False


@dataclass(frozen=True, slots=True)
class FlowGap:
    """Closed span of knowledge time in which trades are not accounted for.

    ``start_ns`` is when the problem became known and ``end_ns`` is when trades
    were accounted for again, or ``None`` if that never happened.  Trades may be
    missing from ``last_trade_ns`` (the last good trade before the span) onward,
    but a window that closed before ``start_ns`` could not have known that.
    """

    last_trade_ns: int | None
    start_ns: int
    end_ns: int | None


@dataclass(frozen=True, slots=True)
class FlowReconstruction:
    """Deterministic reconstruction result and data-quality counters."""

    trades: tuple[FlowTrade, ...]
    input_events: int
    exact_duplicates: int
    reordered: bool
    gaps: tuple[FlowGap, ...] = ()


@dataclass(frozen=True, slots=True)
class FlowWindow:
    """One right-open causal FLOW window.

    Missing windows expose ``None`` rather than numeric zero.  A real zero,
    such as zero signed quantity in a balanced window, remains distinguishable
    because ``available`` is true.

    ``ready`` additionally attests coverage: source sequences link every trade
    in the window to the one before it.  A loss after the last trade cannot be
    known at ``end_ns`` and is never attested.  ``total_notional`` stays ``None``
    in an available window when the contract size is not established.
    """

    start_ns: int
    end_ns: int
    available: bool
    ready: bool
    trade_count: int | None = None
    buy_count: int | None = None
    sell_count: int | None = None
    buy_quantity: float | None = None
    sell_quantity: float | None = None
    signed_quantity: float | None = None
    total_quantity: float | None = None
    total_notional: float | None = None
    vwap: float | None = None
    first_price: float | None = None
    last_price: float | None = None
    high_price: float | None = None
    low_price: float | None = None


def _finite_positive(value: object, name: str) -> float:
    if not isinstance(value, (int, float)) or isinstance(value, bool):
        raise FlowReconstructionError(f"trade {name} must be numeric")
    result = float(value)
    if not math.isfinite(result) or result <= 0:
        raise FlowReconstructionError(f"trade {name} must be finite and positive")
    return result


def _exact_sum(values: Iterable[float]) -> Decimal:
    total = Decimal(0)
    for value in values:
        total = _EXACT.add(total, Decimal(str(value)))
    return total


def _notional(event: CausalEvent, price: float, quantity: float) -> float | None:
    """Return quote-currency value, or ``None`` if the contract size is not established."""

    multiplier = event.provenance.contract_multiplier
    if event.market_type is MarketType.UNKNOWN:
        return None
    if multiplier is None:
        if event.market_type is not MarketType.SPOT:
            return None
        multiplier = 1.0
    size = _EXACT.multiply(Decimal(str(quantity)), Decimal(str(multiplier)))
    if event.market_type is MarketType.INVERSE_PERPETUAL:
        return float(size)
    return float(_EXACT.multiply(size, Decimal(str(price))))


def _vwap(trades: Sequence[FlowTrade]) -> float:
    """Return quote value traded per unit of base quantity; the multiplier cancels out."""

    quote = base = Decimal(0)
    for trade in trades:
        price, quantity = Decimal(str(trade.price)), Decimal(str(trade.quantity))
        if trade.event.market_type is MarketType.INVERSE_PERPETUAL:
            quote = _EXACT.add(quote, quantity)
            base = _EXACT.add(base, _EXACT.divide(quantity, price))
        else:
            quote = _EXACT.add(quote, _EXACT.multiply(price, quantity))
            base = _EXACT.add(base, quantity)
    return float(_EXACT.divide(quote, base))


def _trade_from_event(event: CausalEvent, *, linked: bool) -> FlowTrade:
    if event.payload is None:
        raise FlowReconstructionError("ready trade event must be populated")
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
    return FlowTrade(
        event=event,
        trade_id=trade_id,
        side=side,
        price=price,
        quantity=quantity,
        notional=_notional(event, price, quantity),
        linked=linked,
    )


def _economic_fingerprint(trade: FlowTrade) -> tuple[object, ...]:
    return (
        trade.event.exchange_event_time_ns,
        trade.side,
        trade.price,
        trade.quantity,
        trade.event.provenance.contract_multiplier,
    )


def _continues(last: SourceSequence, event: CausalEvent) -> bool | None:
    """Return whether the event directly follows ``last``, or ``None`` if nothing proves it."""

    if last is None:
        return None
    declared = normalize_sequence(event.previous_source_sequence)
    if declared is not None and declared != last:
        return False
    current = normalize_sequence(event.source_sequence)
    if isinstance(last, int) and isinstance(current, int):
        if declared is not None:
            return current > last
        return True if current == last + 1 else None
    return None if declared is None else True


def _validate_stream(event: CausalEvent, reference: CausalEvent) -> None:
    if event.channel is not Channel.TRADE:
        raise FlowReconstructionError("causal FLOW accepts trade events only")
    if event.provenance.time_basis is not reference.provenance.time_basis:
        raise FlowReconstructionError("one FLOW stream cannot mix time bases")
    if stream_key(event) != stream_key(reference):
        raise FlowReconstructionError("one FLOW reconstruction cannot mix canonical streams")


def reconstruct_flow(events: Iterable[CausalEvent]) -> FlowReconstruction:
    """Deduplicate and deterministically order a finite historical trade set.

    Exact duplicate trade IDs are retained once, as the copy that became known
    first.  A duplicate ID carrying a different timestamp, side, price, quantity,
    or multiplier is rejected, and so are two trades that share one source
    sequence and a contract multiplier that changes within the stream.
    Input order is irrelevant; trades are ordered by knowledge time, which includes
    receive time only for observed-time streams.  A late trade is therefore kept
    where it became known and revises nothing.

    A ``reset_required`` event lets later trades reuse the sequences seen before
    it.  Without ``gap_before`` it declares that the source starts its numbering
    over, so later trades may reuse trade IDs as well.

    Unavailable, unready, excluded, and failed events are accepted but never
    consumed.  They open a :class:`FlowGap`, and so does a declared previous
    sequence that is not the last one seen.
    """

    rows = list(events)
    require_one_time_unit((event.knowledge_time_ns for event in rows), "FLOW stream")
    ordered = sorted(rows, key=causal_order_key)
    trades: list[FlowTrade] = []
    gaps: list[FlowGap] = []
    retained: list[CausalEvent] = []
    marker_ids: set[str] = set()
    accepted: dict[str, FlowTrade] = {}
    sequence_owners: dict[SourceSequence, str] = {}
    duplicates = 0
    last_sequence: SourceSequence = None
    last_trade_ns: int | None = None
    opened_ns: int | None = None  # start of a gap that no usable trade has closed yet
    marked_ns = 0  # latest unusable event inside that gap
    silent = False  # the feed was down, as opposed to delivering a bad row
    for event in ordered:
        _validate_stream(event, ordered[0])
        now_ns = event.knowledge_time_ns
        sequence = normalize_sequence(event.source_sequence)
        if not event.channel_ready or event.rejected_by_quality:
            if event.event_id in marker_ids:
                continue
            marker_ids.add(event.event_id)
            retained.append(event)
            opened_ns = now_ns if opened_ns is None else opened_ns
            marked_ns = now_ns
            silent = silent or not event.channel_ready
            if event.reset_required:
                sequence_owners.clear()
                if not event.gap_before:
                    accepted.clear()
            if event.reset_required or sequence is not None:
                last_sequence = sequence
            continue

        continues = _continues(last_sequence, event)
        trade = _trade_from_event(event, linked=continues is True)
        owner = sequence_owners.get(sequence)
        if owner is not None and owner != trade.trade_id:
            raise FlowReconstructionError(f"source_sequence {sequence!r} names two trades")
        if sequence is not None:
            sequence_owners[sequence] = trade.trade_id
        first = accepted.get(trade.trade_id)
        if first is not None:
            if _economic_fingerprint(first) != _economic_fingerprint(trade):
                raise FlowReconstructionError(f"conflicting duplicate trade_id {trade.trade_id!r}")
            duplicates += 1
            # A copy sent under a new sequence still takes a place in the chain.
            if sequence is not None and owner is None and continues is not None:
                last_sequence = sequence
                if not continues:
                    gaps.append(FlowGap(last_trade_ns, now_ns, now_ns))
            continue

        if opened_ns is not None:
            lost_until_now = continues is False or (silent and continues is None)
            gaps.append(FlowGap(last_trade_ns, opened_ns, now_ns if lost_until_now else marked_ns))
            opened_ns, silent = None, False
        elif continues is False:
            gaps.append(FlowGap(last_trade_ns, now_ns, now_ns))
        accepted[trade.trade_id] = trade
        trades.append(trade)
        retained.append(event)
        last_sequence = sequence
        last_trade_ns = now_ns
    if opened_ns is not None:
        gaps.append(FlowGap(last_trade_ns, opened_ns, None if silent else marked_ns))

    if len({event.event_id for event in retained}) != len(retained):
        raise FlowReconstructionError("duplicate event_id after trade deduplication")
    if len({event.source_order for event in retained}) != len(retained):
        raise FlowReconstructionError("duplicate source_order after trade deduplication")
    if len({trade.event.provenance.contract_multiplier for trade in trades}) > 1:
        raise FlowReconstructionError("one FLOW stream cannot mix contract multipliers")
    return FlowReconstruction(
        trades=tuple(trades),
        input_events=len(rows),
        exact_duplicates=duplicates,
        reordered=ordered != rows,
        gaps=tuple(gaps),
    )


def aggregate_flow(
    reconstruction: FlowReconstruction,
    *,
    start_ns: int,
    end_ns: int,
    interval_ns: int,
) -> tuple[FlowWindow, ...]:
    """Aggregate trades into deterministic ``[start, end)`` windows.

    A window that touches a :class:`FlowGap` is unavailable even if it also holds
    good trades.  A window that closed before the gap became known is unchanged.
    """

    if start_ns < 0 or end_ns <= start_ns or interval_ns <= 0:
        raise ValueError("invalid causal FLOW interval")
    if (end_ns - start_ns) % interval_ns:
        raise ValueError("FLOW range must be divisible by interval_ns")
    buckets: list[list[FlowTrade]] = [[] for _ in range((end_ns - start_ns) // interval_ns)]
    for trade in reconstruction.trades:
        timestamp = trade.event.knowledge_time_ns
        if start_ns <= timestamp < end_ns:
            buckets[(timestamp - start_ns) // interval_ns].append(trade)
    unaccounted: set[int] = set()
    for gap in reconstruction.gaps:
        gap_end_ns = end_ns - 1 if gap.end_ns is None else min(gap.end_ns, end_ns - 1)
        first_index = max(0, (gap.start_ns - start_ns) // interval_ns)
        unaccounted.update(range(first_index, (gap_end_ns - start_ns) // interval_ns + 1))

    windows: list[FlowWindow] = []
    for index, trades in enumerate(buckets):
        window_start = start_ns + index * interval_ns
        window_end = window_start + interval_ns
        if not trades or index in unaccounted:
            windows.append(FlowWindow(window_start, window_end, available=False, ready=False))
            continue
        buy = [trade.quantity for trade in trades if trade.side == "buy"]
        sell = [trade.quantity for trade in trades if trade.side == "sell"]
        buy_quantity = _exact_sum(buy)
        sell_quantity = _exact_sum(sell)
        notionals = [trade.notional for trade in trades if trade.notional is not None]
        prices = [trade.price for trade in trades]
        # Nothing precedes the first trade of a sequenced record, so that trade attests coverage
        # only from its own time onward.
        opens_record = (
            trades[0] is reconstruction.trades[0]
            and trades[0].event.source_sequence is not None
            and trades[0].event.knowledge_time_ns == window_start
        )
        windows.append(
            FlowWindow(
                start_ns=window_start,
                end_ns=window_end,
                available=True,
                ready=(trades[0].linked or opens_record)
                and all(trade.linked for trade in trades[1:]),
                trade_count=len(trades),
                buy_count=len(buy),
                sell_count=len(sell),
                buy_quantity=float(buy_quantity),
                sell_quantity=float(sell_quantity),
                signed_quantity=float(_EXACT.subtract(buy_quantity, sell_quantity)),
                total_quantity=float(_EXACT.add(buy_quantity, sell_quantity)),
                total_notional=(
                    float(_exact_sum(notionals)) if len(notionals) == len(trades) else None
                ),
                vwap=_vwap(trades),
                first_price=trades[0].price,
                last_price=trades[-1].price,
                high_price=max(prices),
                low_price=min(prices),
            )
        )
    return tuple(windows)


__all__ = [
    "FlowGap",
    "FlowReconstruction",
    "FlowReconstructionError",
    "FlowTrade",
    "FlowWindow",
    "aggregate_flow",
    "reconstruct_flow",
]
