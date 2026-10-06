"""Fail-closed causal L2 snapshot/delta reconstruction.

The order book is unavailable until a complete snapshot is observed.  Any
explicit gap, sequence discontinuity, empty side, or crossed/locked state
invalidates it until another complete valid snapshot arrives.
"""

from __future__ import annotations

import math
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation

from neot.data.contracts import CausalEvent, Channel, ContractError, JsonValue, TimeBasis


class L2ReconstructionError(ContractError):
    """Raised for malformed or causally inconsistent L2 input."""


@dataclass(frozen=True, slots=True, order=True)
class BookLevel:
    price: Decimal
    quantity: Decimal


@dataclass(frozen=True, slots=True)
class BookObservation:
    """Immutable order-book observation with explicit availability state."""

    event_id: str
    event_time_ns: int
    knowledge_time_ns: int
    age_ms: float | None
    available: bool
    ready: bool
    reset_required: bool
    reason: str
    source_sequence: int | str | None
    sequence_verified: bool
    bids: tuple[BookLevel, ...] | None
    asks: tuple[BookLevel, ...] | None

    @property
    def best_bid(self) -> Decimal | None:
        return None if self.bids is None else self.bids[0].price

    @property
    def best_ask(self) -> Decimal | None:
        return None if self.asks is None else self.asks[0].price


@dataclass(frozen=True, slots=True)
class BandSummary:
    band_bps: int
    bid_levels: int
    ask_levels: int
    bid_quantity: Decimal
    ask_quantity: Decimal
    bid_notional: Decimal
    ask_notional: Decimal
    notional_imbalance: Decimal


def _sequence_key(value: int | str | None) -> tuple[int, int, str]:
    if value is None:
        return 2, 0, ""
    if isinstance(value, int):
        return 0, value, ""
    try:
        return 0, int(value), ""
    except ValueError:
        return 1, 0, value


def _book_stream_key(event: CausalEvent) -> tuple[str, ...]:
    return (
        event.exchange,
        event.market_type.value,
        event.canonical_symbol,
        event.provenance.source_id,
        event.provenance.revision,
        event.provenance.remote_path,
        event.provenance.time_basis.value,
    )


def _book_order_key(event: CausalEvent) -> tuple[object, ...]:
    return (
        event.knowledge_time_ns,
        *_book_stream_key(event),
        *_sequence_key(event.source_sequence),
        event.source_order,
        event.event_id,
    )


def _decimal(value: object, name: str, *, allow_zero: bool) -> Decimal:
    if isinstance(value, bool) or not isinstance(value, (str, int, float, Decimal)):
        raise L2ReconstructionError(f"{name} must be numeric")
    try:
        result = Decimal(str(value))
    except InvalidOperation as error:
        raise L2ReconstructionError(f"{name} is not a valid decimal") from error
    minimum_ok = result >= 0 if allow_zero else result > 0
    if not result.is_finite() or not minimum_ok:
        qualifier = "non-negative" if allow_zero else "positive"
        raise L2ReconstructionError(f"{name} must be finite and {qualifier}")
    return result


def _parse_level(value: object, *, allow_zero: bool) -> BookLevel:
    if not isinstance(value, Sequence) or isinstance(value, (str, bytes)) or len(value) != 2:
        raise L2ReconstructionError("book level must be [price, quantity]")
    return BookLevel(
        price=_decimal(value[0], "level price", allow_zero=False),
        quantity=_decimal(value[1], "level quantity", allow_zero=allow_zero),
    )


def _parse_snapshot_side(value: JsonValue | None, side: str) -> dict[Decimal, Decimal]:
    if not isinstance(value, list) or not value:
        raise L2ReconstructionError(f"snapshot {side} must be a non-empty array")
    result: dict[Decimal, Decimal] = {}
    for raw_level in value:
        level = _parse_level(raw_level, allow_zero=False)
        if level.price in result:
            raise L2ReconstructionError(f"duplicate {side} price in snapshot")
        result[level.price] = level.quantity
    return result


def _mapping_update(value: Mapping[str, object]) -> tuple[str, BookLevel]:
    side = value.get("side")
    if not isinstance(side, str) or side.lower() not in {"bid", "ask"}:
        raise L2ReconstructionError("delta update side must be bid or ask")
    return side.lower(), BookLevel(
        price=_decimal(value.get("price"), "delta price", allow_zero=False),
        quantity=_decimal(value.get("quantity"), "delta quantity", allow_zero=True),
    )


def _parse_updates(payload: Mapping[str, JsonValue]) -> tuple[tuple[str, BookLevel], ...]:
    raw_updates = payload.get("updates")
    if raw_updates is None:
        return (_mapping_update(payload),)
    if not isinstance(raw_updates, list) or not raw_updates:
        raise L2ReconstructionError("delta updates must be a non-empty array")
    result: list[tuple[str, BookLevel]] = []
    for value in raw_updates:
        if isinstance(value, Mapping):
            result.append(_mapping_update(value))
            continue
        if not isinstance(value, list) or len(value) != 3:
            raise L2ReconstructionError("delta update must be object or [side, price, quantity]")
        side = value[0]
        if not isinstance(side, str):
            raise L2ReconstructionError("delta update side must be text")
        result.append(_mapping_update({"side": side, "price": value[1], "quantity": value[2]}))
    return tuple(result)


def _sequence_matches(previous: object, current: object, declared_previous: object) -> bool:
    if previous is None or current is None:
        return True
    if declared_previous is not None:
        return declared_previous == previous
    if isinstance(previous, int) and isinstance(current, int):
        return current == previous + 1
    return current != previous


class OrderBookReconstructor:
    """Stateful strict L2 reconstruction for one canonical stream."""

    def __init__(self) -> None:
        self._bids: dict[Decimal, Decimal] = {}
        self._asks: dict[Decimal, Decimal] = {}
        self._available = False
        self._reset_required = True
        self._last_order: tuple[object, ...] | None = None
        self._last_sequence: int | str | None = None
        self._stream_identity: tuple[str, ...] | None = None
        self._last_source_time_ns: int | None = None

    def _unavailable(self, event: CausalEvent, reason: str) -> BookObservation:
        self._bids.clear()
        self._asks.clear()
        self._available = False
        self._reset_required = True
        self._last_sequence = event.source_sequence
        return BookObservation(
            event_id=event.event_id,
            event_time_ns=event.exchange_event_time_ns,
            knowledge_time_ns=event.knowledge_time_ns,
            age_ms=event.channel_age_ms if self._available else None,
            available=False,
            ready=False,
            reset_required=True,
            reason=reason,
            source_sequence=event.source_sequence,
            sequence_verified=event.source_sequence is not None,
            bids=None,
            asks=None,
        )

    def _current(self, event: CausalEvent, *, verified: bool, reason: str) -> BookObservation:
        bids = tuple(
            BookLevel(price, quantity)
            for price, quantity in sorted(self._bids.items(), reverse=True)
        )
        asks = tuple(BookLevel(price, quantity) for price, quantity in sorted(self._asks.items()))
        return BookObservation(
            event_id=event.event_id,
            event_time_ns=event.exchange_event_time_ns,
            knowledge_time_ns=event.knowledge_time_ns,
            age_ms=event.channel_age_ms if self._available else None,
            available=True,
            ready=True,
            reset_required=False,
            reason=reason,
            source_sequence=event.source_sequence,
            sequence_verified=verified,
            bids=bids,
            asks=asks,
        )

    @staticmethod
    def _valid_shape(
        bids: Mapping[Decimal, Decimal], asks: Mapping[Decimal, Decimal]
    ) -> str | None:
        if not bids or not asks:
            return "empty_book_side"
        best_bid = max(bids)
        best_ask = min(asks)
        if best_bid > best_ask:
            return "crossed_book"
        if best_bid == best_ask:
            return "locked_book"
        return None

    def observe(self, event: CausalEvent) -> BookObservation:
        """Apply one already ordered canonical snapshot or delta."""

        if event.channel not in {Channel.BOOK_SNAPSHOT, Channel.BOOK_DELTA}:
            raise L2ReconstructionError("order-book reconstructor accepts L2 events only")
        identity = _book_stream_key(event)
        if self._stream_identity is not None and identity != self._stream_identity:
            raise L2ReconstructionError("incremental book cannot mix canonical streams")
        if (
            event.provenance.time_basis is TimeBasis.OBSERVED_TIME
            and event.channel_available
            and self._last_source_time_ns is not None
            and event.exchange_event_time_ns < self._last_source_time_ns
        ):
            raise L2ReconstructionError("late L2 source event cannot revise accepted state")
        order = _book_order_key(event)
        if self._last_order is not None and order <= self._last_order:
            raise L2ReconstructionError("L2 events must be observed in strict causal order")
        self._stream_identity = identity
        self._last_order = order
        if event.channel_available:
            self._last_source_time_ns = event.exchange_event_time_ns

        if event.gap_before or event.reset_required or not event.channel_available:
            return self._unavailable(event, "explicit_gap_or_unavailable")
        if not event.channel_ready:
            return self._unavailable(event, "available_not_ready_requires_snapshot")
        if event.payload is None:
            raise L2ReconstructionError("available L2 event requires payload")

        if event.channel is Channel.BOOK_SNAPSHOT:
            if event.quality.snapshot_complete is not True or not event.channel_ready:
                return self._unavailable(event, "incomplete_snapshot")
            bids = _parse_snapshot_side(event.payload.get("bids"), "bids")
            asks = _parse_snapshot_side(event.payload.get("asks"), "asks")
            invalid = self._valid_shape(bids, asks)
            if invalid is not None:
                return self._unavailable(event, invalid)
            self._bids = bids
            self._asks = asks
            self._available = True
            self._reset_required = False
            self._last_sequence = event.source_sequence
            return self._current(
                event,
                verified=event.source_sequence is not None,
                reason="snapshot",
            )

        if not self._available or self._reset_required:
            return self._unavailable(event, "missing_snapshot")
        if not _sequence_matches(
            self._last_sequence,
            event.source_sequence,
            event.previous_source_sequence,
        ):
            return self._unavailable(event, "sequence_gap")

        next_bids = self._bids.copy()
        next_asks = self._asks.copy()
        for side, level in _parse_updates(event.payload):
            levels = next_bids if side == "bid" else next_asks
            if level.quantity == 0:
                levels.pop(level.price, None)
            else:
                levels[level.price] = level.quantity
        invalid = self._valid_shape(next_bids, next_asks)
        if invalid is not None:
            return self._unavailable(event, invalid)
        self._bids = next_bids
        self._asks = next_asks
        verified = self._last_sequence is not None and event.source_sequence is not None
        self._last_sequence = event.source_sequence
        return self._current(event, verified=verified, reason="delta")


def reconstruct_l2(events: Iterable[CausalEvent]) -> tuple[BookObservation, ...]:
    """Sort a finite historical stream and replay it through the strict book."""

    rows = list(events)
    identities = {_book_stream_key(event) for event in rows}
    if len(identities) > 1:
        raise L2ReconstructionError("one L2 reconstruction cannot mix canonical streams")
    event_ids = [event.event_id for event in rows]
    source_orders = [event.source_order for event in rows]
    if len(event_ids) != len(set(event_ids)):
        raise L2ReconstructionError("duplicate event_id in L2 stream")
    if len(source_orders) != len(set(source_orders)):
        raise L2ReconstructionError("duplicate source_order in L2 stream")
    ordered = sorted(rows, key=_book_order_key)
    reconstructor = OrderBookReconstructor()
    return tuple(reconstructor.observe(event) for event in ordered)


def fixed_band_summary(observation: BookObservation, *, band_bps: int) -> BandSummary:
    """Return exact side-best-relative depth within an inclusive bps band."""

    if band_bps <= 0:
        raise ValueError("band_bps must be positive")
    if not observation.ready or observation.bids is None or observation.asks is None:
        raise L2ReconstructionError("band summary requires a ready order book")
    best_bid = observation.bids[0].price
    best_ask = observation.asks[0].price
    denominator = best_bid + best_ask
    bid_levels = tuple(
        level
        for level in observation.bids
        if Decimal(20_000) * (best_bid - level.price) <= Decimal(band_bps) * denominator
    )
    ask_levels = tuple(
        level
        for level in observation.asks
        if Decimal(20_000) * (level.price - best_ask) <= Decimal(band_bps) * denominator
    )
    bid_quantity = sum((level.quantity for level in bid_levels), Decimal(0))
    ask_quantity = sum((level.quantity for level in ask_levels), Decimal(0))
    bid_notional = sum((level.price * level.quantity for level in bid_levels), Decimal(0))
    ask_notional = sum((level.price * level.quantity for level in ask_levels), Decimal(0))
    total = bid_notional + ask_notional
    if not total.is_finite() or total <= 0 or not math.isfinite(float(total)):
        raise L2ReconstructionError("band notional must be finite and positive")
    return BandSummary(
        band_bps=band_bps,
        bid_levels=len(bid_levels),
        ask_levels=len(ask_levels),
        bid_quantity=bid_quantity,
        ask_quantity=ask_quantity,
        bid_notional=bid_notional,
        ask_notional=ask_notional,
        notional_imbalance=(bid_notional - ask_notional) / total,
    )


__all__ = [
    "BandSummary",
    "BookLevel",
    "BookObservation",
    "L2ReconstructionError",
    "OrderBookReconstructor",
    "fixed_band_summary",
    "reconstruct_l2",
]
