"""Deterministic causal event construction and ordering."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Iterable, Mapping
from dataclasses import replace

from neot.data.contracts import (
    MAX_CLOCK_SKEW_NS,
    ORDER_BOOK_CHANNELS,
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
    elapsed_ms,
    json_object,
    require_int,
    require_one_time_unit,
)

_NUMERIC_SEQUENCE = re.compile(r"-?[0-9]+")


def normalize_sequence(value: SourceSequence) -> SourceSequence:
    """Return the integer behind a decimal string; other text stays opaque.

    Ordering, duplicate detection, and gap detection all compare this form, so ``5``, ``"5"``,
    and ``"05"`` are one sequence everywhere.
    """

    if isinstance(value, str) and _NUMERIC_SEQUENCE.fullmatch(value):
        try:
            return int(value)
        except ValueError as error:
            raise ContractError("source sequence has too many digits") from error
    return value


def _sequence_key(value: SourceSequence) -> tuple[int, int, str]:
    normalized = normalize_sequence(value)
    if normalized is None:
        return 2, 0, ""
    if isinstance(normalized, int):
        return 0, normalized, ""
    return 1, 0, normalized


def _identity(event: CausalEvent, channel: str) -> tuple[str, ...]:
    return (
        event.exchange,
        event.market_type.value,
        event.canonical_symbol,
        channel,
        event.provenance.source_id,
        event.provenance.revision,
        event.provenance.remote_path,
    )


def stream_key(event: CausalEvent) -> tuple[str, ...]:
    """Return the per-channel identity of one source stream."""

    return _identity(event, event.channel.value)


def state_key(event: CausalEvent) -> tuple[str, ...]:
    """Return the identity of the market state an event updates.

    Snapshots and deltas of one book update the same state. They share one order and one
    ``source_order`` numbering; every other channel is a state of its own.
    """

    book = event.channel in ORDER_BOOK_CHANNELS
    return _identity(event, "order_book" if book else event.channel.value)


def causal_order_key(event: CausalEvent) -> tuple[object, ...]:
    """Order by the explicit historical or observed knowledge clock, then source identity."""

    return (
        event.knowledge_time_ns,
        *state_key(event),
        *_sequence_key(event.source_sequence),
        event.source_order,
        event.event_id,
    )


def sort_causal(events: Iterable[CausalEvent]) -> list[CausalEvent]:
    """Validate event identities and return a deterministic causal order.

    An unavailable event may repeat the sequence of an available one: a gap marker names the
    message that revealed the gap, it does not carry that message.
    """

    rows = list(events)
    require_one_time_unit((event.knowledge_time_ns for event in rows), "causal stream")
    ids = [event.event_id for event in rows]
    if len(ids) != len(set(ids)):
        raise ContractError("duplicate event_id in causal stream")
    rows.sort(key=causal_order_key)
    time_bases: dict[tuple[str, ...], TimeBasis] = {}
    seen_orders: set[tuple[tuple[str, ...], int]] = set()
    seen_sequences: set[tuple[tuple[str, ...], SourceSequence]] = set()
    for event in rows:
        key = state_key(event)
        previous_basis = time_bases.setdefault(key, event.provenance.time_basis)
        if event.provenance.time_basis is not previous_basis:
            raise ContractError("one logical stream cannot mix time bases")
        order_identity = (key, event.source_order)
        if order_identity in seen_orders:
            raise ContractError("duplicate source_order within a causal stream")
        seen_orders.add(order_identity)
        if event.source_sequence is not None and event.channel_available:
            identity = (stream_key(event), normalize_sequence(event.source_sequence))
            if identity in seen_sequences:
                raise ContractError("duplicate source_sequence within a causal stream")
            seen_sequences.add(identity)
    return rows


def validate_consumed_streams(events: Iterable[CausalEvent], channels: frozenset[Channel]) -> None:
    """Reject ambiguous state sources and incompatible clocks per consumed instrument.

    Separate channels may use separate paths, but each instrument/channel has exactly
    one source/revision/path. Consumers have no implicit source-selection policy.
    """
    sources: dict[tuple[str, ...], tuple[str, ...]] = {}
    clocks: dict[tuple[str, ...], TimeBasis] = {}
    for event in events:
        if event.channel not in channels:
            continue
        instrument = (event.exchange, event.market_type.value, event.canonical_symbol)
        key = (*instrument, event.channel.value)
        source = (
            event.provenance.source_id,
            event.provenance.revision,
            event.provenance.remote_path,
        )
        if sources.setdefault(key, source) != source:
            raise ContractError("ambiguous consumed instrument/channel source")
        if (
            clocks.setdefault(instrument, event.provenance.time_basis)
            is not event.provenance.time_basis
        ):
            raise ContractError("consumed instrument channels cannot mix time bases")


def _knowledge_time_ns(
    basis: TimeBasis, exchange_event_time_ns: int, receive_time_ns: int | None
) -> int:
    event_time_ns = require_int(exchange_event_time_ns, "exchange_event_time_ns")
    if basis is not TimeBasis.OBSERVED_TIME:
        return event_time_ns
    if receive_time_ns is None:
        raise ContractError("observed_time event requires receive_time_ns")
    return max(event_time_ns, require_int(receive_time_ns, "receive_time_ns"))


def require_clock_skew(max_clock_skew_ns: int) -> None:
    """Reject a skew bound that the contract itself would override."""

    if not 0 <= require_int(max_clock_skew_ns, "max_clock_skew_ns") <= MAX_CLOCK_SKEW_NS:
        raise ContractError(f"max_clock_skew_ns must be within [0, {MAX_CLOCK_SKEW_NS}]")


def deterministic_event_id(
    *,
    exchange: str,
    market_type: MarketType,
    canonical_symbol: str,
    exchange_symbol: str,
    provenance: Provenance,
    channel: Channel,
    exchange_event_time_ns: int,
    source_order: int,
    payload: Mapping[str, JsonValue] | None,
    receive_time_ns: int | None = None,
) -> str:
    """Hash the instrument, source row, publication time, and content of an event.

    An event without a payload has no content of its own, so its ``source_order`` identifies it.
    The order of an event with a payload is not part of its identity: ingesting one source row
    twice yields one ID.
    """

    material = {
        "exchange": exchange,
        "market_type": market_type,
        "canonical_symbol": canonical_symbol,
        "exchange_symbol": exchange_symbol,
        "time_basis": provenance.time_basis.value,
        "knowledge_time_ns": _knowledge_time_ns(
            provenance.time_basis, exchange_event_time_ns, receive_time_ns
        ),
        "source_id": provenance.source_id,
        "source_revision": provenance.revision,
        "source_remote_path": provenance.remote_path,
        "source_sha256": provenance.sha256,
        "raw_row_index": provenance.raw_row_index,
        "channel": channel,
        "exchange_event_time_ns": exchange_event_time_ns,
        "payload": payload,
        "marker_source_order": require_int(source_order, "source_order")
        if payload is None
        else None,
    }
    try:
        encoded = json.dumps(
            material,
            ensure_ascii=False,
            allow_nan=False,
            separators=(",", ":"),
            sort_keys=True,
        ).encode("utf-8")
    except ValueError as error:
        raise ContractError("event content has no canonical JSON form") from error
    return hashlib.sha256(encoded).hexdigest()


def build_event(
    *,
    exchange: str,
    market_type: MarketType,
    canonical_symbol: str,
    exchange_symbol: str,
    exchange_event_time_ns: int,
    source_order: int,
    channel: Channel,
    provenance: Provenance,
    payload: Mapping[str, JsonValue] | None,
    available: bool = True,
    ready: bool = True,
    age_ms: float | None = None,
    gap_before: bool = False,
    reset_required: bool = False,
    quality: QualityFlags | None = None,
    source_time_ns: int | None = None,
    receive_time_ns: int | None = None,
    source_sequence: SourceSequence = None,
    previous_source_sequence: SourceSequence = None,
    max_clock_skew_ns: int = MAX_CLOCK_SKEW_NS,
) -> CausalEvent:
    """Build one event with a deterministic ID and its own copy of the payload.

    ``age_ms=None`` declares the measured delay between the exchange event and its knowledge
    time, which is zero in historical-event-time mode. Pass a larger age when the source reports
    one. ``max_clock_skew_ns`` can tighten the bound of the contract; a wider one is an error.

    ``reset_required`` without ``gap_before`` says more than a gap: the source starts its sequence
    numbers and trade IDs over, so earlier ones no longer constrain what follows.
    """

    require_clock_skew(max_clock_skew_ns)
    clean_payload = None if payload is None else json_object(payload, "payload")
    event_id = deterministic_event_id(
        exchange=exchange,
        market_type=market_type,
        canonical_symbol=canonical_symbol,
        exchange_symbol=exchange_symbol,
        provenance=provenance,
        channel=channel,
        exchange_event_time_ns=exchange_event_time_ns,
        source_order=source_order,
        payload=clean_payload,
        receive_time_ns=receive_time_ns,
    )
    if available and age_ms is None:
        age_ms = elapsed_ms(
            exchange_event_time_ns,
            _knowledge_time_ns(provenance.time_basis, exchange_event_time_ns, receive_time_ns),
        )
    event = CausalEvent(
        event_id=event_id,
        exchange=exchange,
        market_type=market_type,
        canonical_symbol=canonical_symbol,
        exchange_symbol=exchange_symbol,
        exchange_event_time_ns=exchange_event_time_ns,
        source_order=source_order,
        channel=channel,
        channel_available=available,
        channel_ready=ready,
        channel_age_ms=age_ms,
        gap_before=gap_before,
        reset_required=reset_required,
        quality=quality or QualityFlags(replay_quality=ReplayQuality.PASS),
        provenance=provenance,
        payload=clean_payload,
        source_time_ns=source_time_ns,
        receive_time_ns=receive_time_ns,
        source_sequence=source_sequence,
        previous_source_sequence=previous_source_sequence,
    )
    if (
        provenance.time_basis is TimeBasis.OBSERVED_TIME
        and receive_time_ns is not None
        and exchange_event_time_ns - receive_time_ns > max_clock_skew_ns
    ):
        raise ContractError("receive_time_ns precedes the exchange event beyond clock skew")
    return event


def gap_event(template: CausalEvent, *, source_order: int, reason: str) -> CausalEvent:
    """Emit an explicit unavailable/reset marker without retaining stale payload."""

    quality = replace(
        template.quality,
        snapshot_complete=False,
        replay_quality=ReplayQuality.DEGRADED,
        notes=(*template.quality.notes, reason),
    )
    return build_event(
        exchange=template.exchange,
        market_type=template.market_type,
        canonical_symbol=template.canonical_symbol,
        exchange_symbol=template.exchange_symbol,
        exchange_event_time_ns=template.exchange_event_time_ns,
        source_order=source_order,
        channel=template.channel,
        provenance=template.provenance,
        payload=None,
        available=False,
        ready=False,
        age_ms=None,
        gap_before=True,
        reset_required=True,
        quality=quality,
        source_time_ns=template.source_time_ns,
        receive_time_ns=template.receive_time_ns,
        source_sequence=template.source_sequence,
        previous_source_sequence=template.previous_source_sequence,
    )


def build_candle_event(
    *,
    exchange: str,
    market_type: MarketType,
    canonical_symbol: str,
    exchange_symbol: str,
    window_start_ns: int,
    window_end_ns: int,
    observed_at_ns: int,
    source_order: int,
    provenance: Provenance,
    payload: Mapping[str, JsonValue],
) -> CausalEvent:
    """Publish a candle at close, never at its open timestamp."""

    if observed_at_ns < window_end_ns:
        raise ContractError("candle is not available before its factual close")
    complete_payload = dict(payload)
    complete_payload["window_start_ns"] = window_start_ns
    complete_payload["window_end_ns"] = window_end_ns
    return build_event(
        exchange=exchange,
        market_type=market_type,
        canonical_symbol=canonical_symbol,
        exchange_symbol=exchange_symbol,
        exchange_event_time_ns=window_end_ns,
        source_time_ns=window_end_ns,
        receive_time_ns=observed_at_ns,
        source_order=source_order,
        channel=Channel.CANDLE,
        provenance=provenance,
        payload=complete_payload,
        quality=QualityFlags(snapshot_complete=True, replay_quality=ReplayQuality.PASS),
    )


def build_funding_event(
    *,
    exchange: str,
    market_type: MarketType,
    canonical_symbol: str,
    exchange_symbol: str,
    effective_time_ns: int,
    observed_at_ns: int,
    source_order: int,
    provenance: Provenance,
    funding_rate: float,
) -> CausalEvent:
    """Publish realized funding at its effective time, never before it."""

    if observed_at_ns < effective_time_ns:
        raise ContractError("funding is not available before its effective time")
    return build_event(
        exchange=exchange,
        market_type=market_type,
        canonical_symbol=canonical_symbol,
        exchange_symbol=exchange_symbol,
        exchange_event_time_ns=effective_time_ns,
        source_time_ns=effective_time_ns,
        receive_time_ns=observed_at_ns,
        source_order=source_order,
        channel=Channel.FUNDING,
        provenance=provenance,
        payload={"funding_rate": funding_rate, "effective_time_ns": effective_time_ns},
        quality=QualityFlags(replay_quality=ReplayQuality.PASS),
    )


__all__ = [
    "build_candle_event",
    "build_event",
    "build_funding_event",
    "causal_order_key",
    "deterministic_event_id",
    "gap_event",
    "normalize_sequence",
    "sort_causal",
    "state_key",
    "stream_key",
    "validate_consumed_streams",
]
