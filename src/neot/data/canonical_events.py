"""Deterministic causal event construction and ordering."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterable, Mapping
from dataclasses import replace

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


def _sequence_key(value: SourceSequence) -> tuple[int, int, str]:
    if value is None:
        return 2, 0, ""
    if isinstance(value, int):
        return 0, value, ""
    try:
        return 0, int(value), ""
    except ValueError:
        return 1, 0, value


def stream_key(event: CausalEvent) -> tuple[str, ...]:
    """Return the identity within which source sequences are comparable."""

    return (
        event.exchange,
        event.market_type.value,
        event.canonical_symbol,
        event.channel.value,
        event.provenance.source_id,
        event.provenance.revision,
        event.provenance.remote_path,
    )


def causal_order_key(event: CausalEvent) -> tuple[object, ...]:
    """Order by the explicit historical or observed knowledge clock, then source identity."""

    return (
        event.knowledge_time_ns,
        *stream_key(event),
        *_sequence_key(event.source_sequence),
        event.source_order,
        event.event_id,
    )


def sort_causal(events: Iterable[CausalEvent]) -> list[CausalEvent]:
    """Validate event identities and return a deterministic causal order."""

    rows = list(events)
    ids = [event.event_id for event in rows]
    if len(ids) != len(set(ids)):
        raise ContractError("duplicate event_id in causal stream")
    rows.sort(key=causal_order_key)
    time_bases: dict[tuple[str, ...], TimeBasis] = {}
    seen_orders: set[tuple[tuple[str, ...], int]] = set()
    seen_sequences: set[tuple[tuple[str, ...], SourceSequence]] = set()
    for event in rows:
        key = stream_key(event)
        previous_basis = time_bases.setdefault(key, event.provenance.time_basis)
        if event.provenance.time_basis is not previous_basis:
            raise ContractError("one logical stream cannot mix time bases")
        order_identity = (key, event.source_order)
        if order_identity in seen_orders:
            raise ContractError("duplicate source_order within a causal stream")
        seen_orders.add(order_identity)
        if event.source_sequence is not None:
            identity = (key, event.source_sequence)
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


def deterministic_event_id(
    *,
    provenance: Provenance,
    channel: Channel,
    exchange_event_time_ns: int,
    payload: Mapping[str, JsonValue] | None,
    receive_time_ns: int | None = None,
) -> str:
    observed = provenance.time_basis is TimeBasis.OBSERVED_TIME
    if observed and receive_time_ns is None:
        raise ContractError("observed_time event requires receive_time_ns")
    material = {
        "time_basis": provenance.time_basis.value,
        "knowledge_time_ns": max(exchange_event_time_ns, receive_time_ns)
        if observed and receive_time_ns is not None
        else exchange_event_time_ns,
        "source_id": provenance.source_id,
        "source_revision": provenance.revision,
        "source_remote_path": provenance.remote_path,
        "source_sha256": provenance.sha256,
        "raw_row_index": provenance.raw_row_index,
        "channel": channel.value,
        "exchange_event_time_ns": exchange_event_time_ns,
        "payload": payload,
    }
    encoded = json.dumps(
        material,
        ensure_ascii=False,
        allow_nan=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")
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
    age_ms: float | None = 0.0,
    gap_before: bool = False,
    reset_required: bool = False,
    quality: QualityFlags | None = None,
    source_time_ns: int | None = None,
    receive_time_ns: int | None = None,
    source_sequence: SourceSequence = None,
    previous_source_sequence: SourceSequence = None,
) -> CausalEvent:
    clean_payload = None if payload is None else dict(payload)
    event_id = deterministic_event_id(
        provenance=provenance,
        channel=channel,
        exchange_event_time_ns=exchange_event_time_ns,
        payload=clean_payload,
        receive_time_ns=receive_time_ns,
    )
    return CausalEvent(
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
    "sort_causal",
    "stream_key",
    "validate_consumed_streams",
]
