"""Fail-closed causal L2 snapshot/delta reconstruction.

The order book is unavailable until a complete snapshot is observed.  Any
explicit gap, sequence discontinuity, late or outdated event, empty side, or
crossed/locked state invalidates it until another complete valid snapshot arrives.

A malformed event raises, but it invalidates the book first: no event of the
stream can be refused and leave the previous book ready.
"""

from __future__ import annotations

import math
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from decimal import Context, Decimal, InvalidOperation, localcontext

from neot.data.canonical_events import causal_order_key, normalize_sequence, state_key
from neot.data.contracts import (
    ORDER_BOOK_CHANNELS,
    CausalEvent,
    Channel,
    ContractError,
    JsonValue,
    TimeBasis,
    require_one_time_unit,
)

# Fixed precision, so a summary does not depend on the decimal context of the caller. Nothing
# traps: an overflow ends as a non-finite total, which is rejected.
_BAND_CONTEXT = Context(prec=64, traps=[])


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


def _book_stream_key(event: CausalEvent) -> tuple[str, ...]:
    return (*state_key(event), event.provenance.time_basis.value)


def _decimal(value: object, name: str, *, allow_zero: bool) -> Decimal:
    if isinstance(value, bool) or not isinstance(value, (str, int, float, Decimal)):
        raise L2ReconstructionError(f"{name} must be numeric")
    try:
        result = Decimal(str(value))
    except InvalidOperation as error:
        raise L2ReconstructionError(f"{name} is not a valid decimal") from error
    if not result.is_finite() or result < 0 or (result == 0 and not allow_zero):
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
    if not isinstance(value, list):
        raise L2ReconstructionError(f"snapshot {side} must be an array")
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


def _follows(previous: int | str | None, event: CausalEvent) -> bool | None:
    """Tell whether a delta directly follows ``previous``; ``None`` means it cannot be proven."""

    current = normalize_sequence(event.source_sequence)
    declared = normalize_sequence(event.previous_source_sequence)
    if previous is None:
        return None
    if declared is not None and declared != previous:
        return False
    if current is None:
        return None
    if isinstance(previous, int) and isinstance(current, int):
        return current > previous if declared is not None else current == previous + 1
    if current == previous:
        return False
    return True if declared is not None else None


class OrderBookReconstructor:
    """Stateful strict L2 reconstruction for one canonical stream.

    ``sequence_verified`` means that every delta since the snapshot was proven to follow its
    predecessor. One unproven delta makes it false until the next complete valid snapshot.

    A numbered snapshot below the highest applied sequence is outdated, also after a gap. Only an
    event with ``reset_required`` and without ``gap_before`` lifts that floor: it declares that the
    source starts its numbering over. A gap declares only that events are missing.
    """

    def __init__(self) -> None:
        self._bids: dict[Decimal, Decimal] = {}
        self._asks: dict[Decimal, Decimal] = {}
        self._available = False
        self._last_order: tuple[object, ...] | None = None
        self._last_sequence: int | str | None = None
        self._sequence_verified = False
        self._highest_applied_sequence: int | None = None
        self._stream_identity: tuple[str, ...] | None = None
        self._last_source_time_ns: int | None = None
        self._last_delta: CausalEvent | None = None

    def _invalidate(self) -> None:
        self._bids = {}
        self._asks = {}
        self._available = False
        self._last_sequence = None
        self._sequence_verified = False
        self._last_source_time_ns = None
        self._last_delta = None

    def _is_late(self, event: CausalEvent) -> bool:
        """Tell whether an observed event is older than the book by exchange time."""

        return (
            event.provenance.time_basis is TimeBasis.OBSERVED_TIME
            and self._last_source_time_ns is not None
            and event.exchange_event_time_ns < self._last_source_time_ns
        )

    def _repeats_last_delta(self, event: CausalEvent) -> bool:
        """Tell whether a delta is the last applied one, delivered again.

        Quantities are absolute, so applying it twice cannot change the book, and the next delta
        still has to follow the same sequence.
        """

        last = self._last_delta
        return (
            last is not None
            and self._last_sequence is not None
            and normalize_sequence(event.source_sequence) == self._last_sequence
            and normalize_sequence(event.previous_source_sequence)
            == normalize_sequence(last.previous_source_sequence)
            and event.payload == last.payload
        )

    def _unavailable(self, event: CausalEvent, reason: str) -> BookObservation:
        self._invalidate()
        return BookObservation(
            event_id=event.event_id,
            event_time_ns=event.exchange_event_time_ns,
            knowledge_time_ns=event.knowledge_time_ns,
            age_ms=None,
            available=False,
            ready=False,
            reset_required=True,
            reason=reason,
            source_sequence=event.source_sequence,
            sequence_verified=False,
            bids=None,
            asks=None,
        )

    def _apply(
        self,
        event: CausalEvent,
        bids: dict[Decimal, Decimal],
        asks: dict[Decimal, Decimal],
        *,
        verified: bool,
        reason: str,
    ) -> BookObservation:
        invalid = self._valid_shape(bids, asks)
        if invalid is not None:
            return self._unavailable(event, invalid)
        self._bids = bids
        self._asks = asks
        self._available = True
        self._last_sequence = normalize_sequence(event.source_sequence)
        self._sequence_verified = verified
        if isinstance(self._last_sequence, int):
            self._highest_applied_sequence = self._last_sequence
        self._last_source_time_ns = max(
            event.exchange_event_time_ns, self._last_source_time_ns or 0
        )
        self._last_delta = event if event.channel is Channel.BOOK_DELTA else None
        return self._current(event, reason=reason)

    def _current(self, event: CausalEvent, *, reason: str) -> BookObservation:
        bids = tuple(
            BookLevel(price, quantity)
            for price, quantity in sorted(self._bids.items(), reverse=True)
        )
        asks = tuple(BookLevel(price, quantity) for price, quantity in sorted(self._asks.items()))
        return BookObservation(
            event_id=event.event_id,
            event_time_ns=event.exchange_event_time_ns,
            knowledge_time_ns=event.knowledge_time_ns,
            age_ms=event.channel_age_ms,
            available=True,
            ready=True,
            reset_required=False,
            reason=reason,
            source_sequence=event.source_sequence,
            sequence_verified=self._sequence_verified,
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
        """Apply one already ordered canonical snapshot or delta.

        An event of another channel or stream raises and leaves the book as it was. An
        out-of-order or malformed event of this stream raises after invalidating the book.
        """

        if event.channel not in ORDER_BOOK_CHANNELS:
            raise L2ReconstructionError("order-book reconstructor accepts L2 events only")
        identity = _book_stream_key(event)
        if self._stream_identity is not None and identity != self._stream_identity:
            raise L2ReconstructionError("incremental book cannot mix canonical streams")
        order = causal_order_key(event)
        if self._last_order is not None and order <= self._last_order:
            self._invalidate()
            raise L2ReconstructionError("L2 events must be observed in strict causal order")
        self._stream_identity = identity
        self._last_order = order

        if event.reset_required and not event.gap_before:
            self._highest_applied_sequence = None
        if event.gap_before or event.reset_required or not event.channel_available:
            return self._unavailable(event, "explicit_gap_or_unavailable")
        if not event.channel_ready or event.payload is None:
            return self._unavailable(event, "available_not_ready_requires_snapshot")
        if event.rejected_by_quality:
            return self._unavailable(event, "rejected_by_quality")
        try:
            if event.channel is Channel.BOOK_SNAPSHOT:
                return self._observe_snapshot(event, event.payload)
            return self._observe_delta(event, event.payload)
        except L2ReconstructionError:
            self._invalidate()
            raise

    def _observe_snapshot(
        self, event: CausalEvent, payload: Mapping[str, JsonValue]
    ) -> BookObservation:
        if event.quality.snapshot_complete is not True:
            return self._unavailable(event, "incomplete_snapshot")
        sequence = normalize_sequence(event.source_sequence)
        if (
            isinstance(sequence, int)
            and self._highest_applied_sequence is not None
            and sequence < self._highest_applied_sequence
        ):
            return self._unavailable(event, "outdated_snapshot")
        numbered = isinstance(sequence, int) and isinstance(self._last_sequence, int)
        if not numbered and self._is_late(event):
            return self._unavailable(event, "late_source_event")
        return self._apply(
            event,
            _parse_snapshot_side(payload.get("bids"), "bids"),
            _parse_snapshot_side(payload.get("asks"), "asks"),
            verified=sequence is not None,
            reason="snapshot",
        )

    def _observe_delta(
        self, event: CausalEvent, payload: Mapping[str, JsonValue]
    ) -> BookObservation:
        if not self._available:
            return self._unavailable(event, "missing_snapshot")
        if self._repeats_last_delta(event):
            return self._current(event, reason="duplicate_delta")
        follows = _follows(self._last_sequence, event)
        if follows is False:
            return self._unavailable(event, "sequence_gap")
        # The sequence is the exchange's own order. Exchange times come from the service that sent
        # each message, so they decide only where no sequence does.
        if follows is None and self._is_late(event):
            return self._unavailable(event, "late_source_event")
        bids = self._bids.copy()
        asks = self._asks.copy()
        for side, level in _parse_updates(payload):
            levels = bids if side == "bid" else asks
            if level.quantity == 0:
                levels.pop(level.price, None)
            else:
                levels[level.price] = level.quantity
        return self._apply(
            event,
            bids,
            asks,
            verified=self._sequence_verified and follows is True,
            reason="delta",
        )


def reconstruct_l2(events: Iterable[CausalEvent]) -> tuple[BookObservation, ...]:
    """Sort a finite historical stream and replay it through the strict book."""

    rows = list(events)
    require_one_time_unit((event.knowledge_time_ns for event in rows), "L2 stream")
    identities = {_book_stream_key(event) for event in rows}
    if len(identities) > 1:
        raise L2ReconstructionError("one L2 reconstruction cannot mix canonical streams")
    event_ids = [event.event_id for event in rows]
    source_orders = [event.source_order for event in rows]
    if len(event_ids) != len(set(event_ids)):
        raise L2ReconstructionError("duplicate event_id in L2 stream")
    if len(source_orders) != len(set(source_orders)):
        raise L2ReconstructionError("duplicate source_order in L2 stream")
    ordered = sorted(rows, key=causal_order_key)
    reconstructor = OrderBookReconstructor()
    return tuple(reconstructor.observe(event) for event in ordered)


def fixed_band_summary(observation: BookObservation, *, band_bps: int) -> BandSummary:
    """Return side-best-relative depth within an inclusive bps band.

    Sums and products are exact up to 64 significant digits.
    """

    if band_bps <= 0:
        raise ValueError("band_bps must be positive")
    if not observation.ready or observation.bids is None or observation.asks is None:
        raise L2ReconstructionError("band summary requires a ready order book")
    with localcontext(_BAND_CONTEXT):
        return _band_summary(observation.bids, observation.asks, band_bps)


def _band_summary(
    bids: tuple[BookLevel, ...], asks: tuple[BookLevel, ...], band_bps: int
) -> BandSummary:
    best_bid = bids[0].price
    best_ask = asks[0].price
    denominator = best_bid + best_ask
    bid_levels = tuple(
        level
        for level in bids
        if Decimal(20_000) * (best_bid - level.price) <= Decimal(band_bps) * denominator
    )
    ask_levels = tuple(
        level
        for level in asks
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
