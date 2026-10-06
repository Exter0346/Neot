"""Typed causal market-data contracts.

The contract intentionally separates transport availability from feature
readiness. Missing values are represented by ``None`` and explicit masks;
numeric zero is never a missing-value sentinel.
"""

from __future__ import annotations

import math
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from typing import TypeAlias

SCHEMA_VERSION = "neot_causal_market/v2"

JsonScalar: TypeAlias = bool | int | float | str | None
JsonValue: TypeAlias = JsonScalar | list["JsonValue"] | dict[str, "JsonValue"]
SourceSequence: TypeAlias = int | str | None


class ContractError(ValueError):
    """Raised when an event violates the causal data contract."""


class MarketType(StrEnum):
    SPOT = "spot"
    PERPETUAL = "perpetual"
    DATED_FUTURE = "dated_future"
    INVERSE_PERPETUAL = "inverse_perpetual"
    UNKNOWN = "unknown"


class TimeBasis(StrEnum):
    HISTORICAL_EVENT_TIME = "historical_event_time"
    OBSERVED_TIME = "observed_time"


class Channel(StrEnum):
    TRADE = "trade"
    BOOK_SNAPSHOT = "book_snapshot"
    BOOK_DELTA = "book_delta"
    BOOK_TICKER = "book_ticker"
    ORDER_EVENT = "order_event"
    FUNDING = "funding"
    OPEN_INTEREST = "open_interest"
    LIQUIDATION = "liquidation"
    MARK_PRICE = "mark_price"
    INDEX_PRICE = "index_price"
    PREMIUM = "premium"
    LONG_SHORT_RATIO = "long_short_ratio"
    TAKER_RATIO = "taker_ratio"
    CANDLE = "candle"
    MARKET_STATE = "market_state"


class ReplayQuality(StrEnum):
    PASS = "pass"
    CANONICALIZED = "canonicalized"
    DEGRADED = "degraded"
    FAIL = "fail"
    NOT_APPLICABLE = "not_applicable"


_SYMBOL = re.compile(r"^[A-Z0-9]+$")
_SHA256 = re.compile(r"^[a-f0-9]{64}$")


def _validate_json(value: JsonValue, path: str = "payload") -> None:
    if value is None or isinstance(value, (str, bool, int)):
        return
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ContractError(f"{path} contains a non-finite number")
        return
    if isinstance(value, list):
        for index, item in enumerate(value):
            _validate_json(item, f"{path}[{index}]")
        return
    if isinstance(value, dict):
        for key, item in value.items():
            if not isinstance(key, str):
                raise ContractError(f"{path} contains a non-string key")
            _validate_json(item, f"{path}.{key}")
        return
    raise ContractError(f"{path} contains unsupported type {type(value).__name__}")


def _json_object(value: object, name: str) -> dict[str, JsonValue]:
    if not isinstance(value, Mapping):
        raise ContractError(f"{name} must be an object")
    result: dict[str, JsonValue] = {}
    for key, item in value.items():
        if not isinstance(key, str):
            raise ContractError(f"{name} keys must be strings")
        result[key] = _coerce_json(item, f"{name}.{key}")
    return result


def _coerce_json(value: object, path: str) -> JsonValue:
    if value is None or isinstance(value, (str, bool, int)):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ContractError(f"{path} contains a non-finite number")
        return value
    if isinstance(value, Mapping):
        return _json_object(value, path)
    if isinstance(value, Sequence) and not isinstance(value, (str, bytes, bytearray)):
        return [_coerce_json(item, f"{path}[{index}]") for index, item in enumerate(value)]
    raise ContractError(f"{path} contains unsupported type {type(value).__name__}")


@dataclass(frozen=True, slots=True)
class QualityFlags:
    snapshot_complete: bool | None = None
    replay_quality: ReplayQuality = ReplayQuality.NOT_APPLICABLE
    crossed: bool | None = None
    locked: bool | None = None
    row_excluded: bool = False
    missing_update_rate: float | None = None
    missing_delete_rate: float | None = None
    clock_drift_ms: float | None = None
    notes: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        for name, value in (
            ("missing_update_rate", self.missing_update_rate),
            ("missing_delete_rate", self.missing_delete_rate),
        ):
            if value is not None and (not math.isfinite(value) or not 0 <= value <= 1):
                raise ContractError(f"{name} must be finite and within [0, 1]")
        if self.clock_drift_ms is not None and not math.isfinite(self.clock_drift_ms):
            raise ContractError("clock_drift_ms must be finite")

    def to_dict(self) -> dict[str, JsonValue]:
        return {
            "snapshot_complete": self.snapshot_complete,
            "replay_quality": self.replay_quality.value,
            "crossed": self.crossed,
            "locked": self.locked,
            "row_excluded": self.row_excluded,
            "missing_update_rate": self.missing_update_rate,
            "missing_delete_rate": self.missing_delete_rate,
            "clock_drift_ms": self.clock_drift_ms,
            "notes": list(self.notes),
        }

    @classmethod
    def from_mapping(cls, value: object) -> QualityFlags:
        row = _json_object(value, "quality")
        notes = row.get("notes", [])
        if not isinstance(notes, list) or not all(isinstance(item, str) for item in notes):
            raise ContractError("quality.notes must be a string array")
        return cls(
            snapshot_complete=_optional_bool(row.get("snapshot_complete"), "snapshot_complete"),
            replay_quality=ReplayQuality(str(row.get("replay_quality", "not_applicable"))),
            crossed=_optional_bool(row.get("crossed"), "crossed"),
            locked=_optional_bool(row.get("locked"), "locked"),
            row_excluded=_required_bool(row.get("row_excluded", False), "row_excluded"),
            missing_update_rate=_optional_float(row.get("missing_update_rate")),
            missing_delete_rate=_optional_float(row.get("missing_delete_rate")),
            clock_drift_ms=_optional_float(row.get("clock_drift_ms")),
            notes=tuple(str(item) for item in notes),
        )


@dataclass(frozen=True, slots=True)
class Provenance:
    source_id: str
    revision: str
    remote_path: str
    sha256: str
    raw_row_index: int
    contract_multiplier: float | None = None
    tick_size: float | None = None
    time_basis: TimeBasis = TimeBasis.HISTORICAL_EVENT_TIME

    def __post_init__(self) -> None:
        if not isinstance(self.time_basis, TimeBasis):
            raise ContractError("provenance.time_basis must be an explicit TimeBasis")
        if not self.source_id or not self.revision or not self.remote_path:
            raise ContractError("provenance identity fields must be non-empty")
        if not _SHA256.fullmatch(self.sha256):
            raise ContractError("provenance.sha256 must be lowercase SHA256")
        if self.raw_row_index < 0:
            raise ContractError("raw_row_index cannot be negative")
        for name, value in (
            ("contract_multiplier", self.contract_multiplier),
            ("tick_size", self.tick_size),
        ):
            if value is not None and (not math.isfinite(value) or value <= 0):
                raise ContractError(f"{name} must be finite and positive")

    def to_dict(self) -> dict[str, JsonValue]:
        return {
            "source_id": self.source_id,
            "revision": self.revision,
            "remote_path": self.remote_path,
            "sha256": self.sha256,
            "raw_row_index": self.raw_row_index,
            "contract_multiplier": self.contract_multiplier,
            "tick_size": self.tick_size,
            "time_basis": self.time_basis.value,
        }

    @classmethod
    def from_mapping(cls, value: object) -> Provenance:
        row = _json_object(value, "provenance")
        return cls(
            source_id=_required_string(row.get("source_id"), "source_id"),
            revision=_required_string(row.get("revision"), "revision"),
            remote_path=_required_string(row.get("remote_path"), "remote_path"),
            sha256=_required_string(row.get("sha256"), "sha256"),
            raw_row_index=_required_int(row.get("raw_row_index"), "raw_row_index"),
            contract_multiplier=_optional_float(row.get("contract_multiplier")),
            tick_size=_optional_float(row.get("tick_size")),
            time_basis=TimeBasis(_required_string(row.get("time_basis"), "time_basis")),
        )


@dataclass(frozen=True, slots=True)
class CausalEvent:
    event_id: str
    exchange: str
    market_type: MarketType
    canonical_symbol: str
    exchange_symbol: str
    exchange_event_time_ns: int
    source_order: int
    channel: Channel
    channel_available: bool
    channel_ready: bool
    channel_age_ms: float | None
    gap_before: bool
    reset_required: bool
    quality: QualityFlags
    provenance: Provenance
    payload: dict[str, JsonValue] | None
    source_time_ns: int | None = None
    receive_time_ns: int | None = None
    source_sequence: SourceSequence = None
    previous_source_sequence: SourceSequence = None
    schema_version: str = SCHEMA_VERSION

    def __post_init__(self) -> None:
        if self.schema_version != SCHEMA_VERSION:
            raise ContractError(f"unsupported schema_version {self.schema_version!r}")
        if not self.event_id or not self.exchange or not self.exchange_symbol:
            raise ContractError("event and exchange identity fields must be non-empty")
        if not _SYMBOL.fullmatch(self.canonical_symbol):
            raise ContractError("canonical_symbol must match ^[A-Z0-9]+$")
        for name, value in (
            ("exchange_event_time_ns", self.exchange_event_time_ns),
            ("source_order", self.source_order),
        ):
            if value < 0:
                raise ContractError(f"{name} cannot be negative")
        for name, optional_value in (
            ("source_time_ns", self.source_time_ns),
            ("receive_time_ns", self.receive_time_ns),
        ):
            if optional_value is not None and optional_value < 0:
                raise ContractError(f"{name} cannot be negative")
        if self.provenance.time_basis is TimeBasis.OBSERVED_TIME and self.receive_time_ns is None:
            raise ContractError("observed_time event requires receive_time_ns")
        if self.channel_age_ms is not None and (
            not math.isfinite(self.channel_age_ms) or self.channel_age_ms < 0
        ):
            raise ContractError("channel_age_ms must be finite and non-negative")
        if self.channel_available and self.channel_age_ms is None:
            raise ContractError("available event requires explicit channel_age_ms")
        if not self.channel_available:
            if self.channel_ready:
                raise ContractError("unavailable channel cannot be ready")
            if self.payload is not None:
                raise ContractError(
                    "unavailable channel requires payload=None; zero-fill is forbidden"
                )
            if self.channel_age_ms is not None:
                raise ContractError("unavailable channel requires channel_age_ms=None")
        if self.gap_before and not self.reset_required:
            raise ContractError("gap_before requires reset_required")
        if self.reset_required and (self.channel_available or self.channel_ready):
            raise ContractError("reset_required event must be unavailable and not ready")
        if self.gap_before and self.payload is not None:
            raise ContractError("gap event cannot expose a payload")
        if self.payload is not None:
            _validate_json(self.payload)
        if self.channel is Channel.CANDLE and self.payload is not None:
            self._validate_candle()

    @property
    def knowledge_time_ns(self) -> int:
        """Publication reference time; source timestamps remain unchanged."""
        if self.provenance.time_basis is TimeBasis.HISTORICAL_EVENT_TIME:
            return self.exchange_event_time_ns
        assert self.receive_time_ns is not None
        return max(self.exchange_event_time_ns, self.receive_time_ns)

    def _validate_candle(self) -> None:
        assert self.payload is not None
        start = self.payload.get("window_start_ns")
        end = self.payload.get("window_end_ns")
        if not isinstance(start, int) or isinstance(start, bool):
            raise ContractError("candle payload requires integer window_start_ns")
        if not isinstance(end, int) or isinstance(end, bool):
            raise ContractError("candle payload requires integer window_end_ns")
        if start < 0 or end <= start:
            raise ContractError("candle window must be positive and ordered")
        if self.exchange_event_time_ns < end:
            raise ContractError("candle cannot become available before window_end_ns")

    def to_dict(self) -> dict[str, object]:
        return {
            "schema_version": self.schema_version,
            "event_id": self.event_id,
            "exchange": self.exchange,
            "market_type": self.market_type.value,
            "canonical_symbol": self.canonical_symbol,
            "exchange_symbol": self.exchange_symbol,
            "exchange_event_time_ns": self.exchange_event_time_ns,
            "source_time_ns": self.source_time_ns,
            "receive_time_ns": self.receive_time_ns,
            "source_sequence": self.source_sequence,
            "previous_source_sequence": self.previous_source_sequence,
            "source_order": self.source_order,
            "channel": self.channel.value,
            "channel_available": self.channel_available,
            "channel_ready": self.channel_ready,
            "channel_age_ms": self.channel_age_ms,
            "gap_before": self.gap_before,
            "reset_required": self.reset_required,
            "quality": self.quality.to_dict(),
            "provenance": self.provenance.to_dict(),
            "payload": self.payload,
        }

    @classmethod
    def from_mapping(cls, value: Mapping[str, object]) -> CausalEvent:
        payload_value = value.get("payload")
        payload = None if payload_value is None else _json_object(payload_value, "payload")
        sequence = _source_sequence(value.get("source_sequence"), "source_sequence")
        previous = _source_sequence(
            value.get("previous_source_sequence"), "previous_source_sequence"
        )
        return cls(
            schema_version=_required_string(value.get("schema_version"), "schema_version"),
            event_id=_required_string(value.get("event_id"), "event_id"),
            exchange=_required_string(value.get("exchange"), "exchange"),
            market_type=MarketType(_required_string(value.get("market_type"), "market_type")),
            canonical_symbol=_required_string(value.get("canonical_symbol"), "canonical_symbol"),
            exchange_symbol=_required_string(value.get("exchange_symbol"), "exchange_symbol"),
            exchange_event_time_ns=_required_int(
                value.get("exchange_event_time_ns"), "exchange_event_time_ns"
            ),
            source_time_ns=_optional_int(value.get("source_time_ns"), "source_time_ns"),
            receive_time_ns=_optional_int(value.get("receive_time_ns"), "receive_time_ns"),
            source_sequence=sequence,
            previous_source_sequence=previous,
            source_order=_required_int(value.get("source_order"), "source_order"),
            channel=Channel(_required_string(value.get("channel"), "channel")),
            channel_available=_required_bool(value.get("channel_available"), "channel_available"),
            channel_ready=_required_bool(value.get("channel_ready"), "channel_ready"),
            channel_age_ms=_optional_float(value.get("channel_age_ms")),
            gap_before=_required_bool(value.get("gap_before"), "gap_before"),
            reset_required=_required_bool(value.get("reset_required"), "reset_required"),
            quality=QualityFlags.from_mapping(value.get("quality")),
            provenance=Provenance.from_mapping(value.get("provenance")),
            payload=payload,
        )


def _required_string(value: object, name: str) -> str:
    if not isinstance(value, str) or not value:
        raise ContractError(f"{name} must be a non-empty string")
    return value


def _required_int(value: object, name: str) -> int:
    if not isinstance(value, int) or isinstance(value, bool):
        raise ContractError(f"{name} must be an integer")
    return value


def _optional_int(value: object, name: str) -> int | None:
    return None if value is None else _required_int(value, name)


def _required_bool(value: object, name: str) -> bool:
    if not isinstance(value, bool):
        raise ContractError(f"{name} must be a boolean")
    return value


def _optional_bool(value: object, name: str) -> bool | None:
    if value is None:
        return None
    return _required_bool(value, name)


def _optional_float(value: object) -> float | None:
    if value is None:
        return None
    if not isinstance(value, (int, float)) or isinstance(value, bool):
        raise ContractError("optional numeric value must be a number or null")
    result = float(value)
    if not math.isfinite(result):
        raise ContractError("optional numeric value must be finite")
    return result


def _source_sequence(value: object, name: str) -> SourceSequence:
    if value is None or isinstance(value, str):
        return value
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    raise ContractError(f"{name} must be integer, string, or null")


__all__ = [
    "SCHEMA_VERSION",
    "CausalEvent",
    "Channel",
    "ContractError",
    "JsonValue",
    "MarketType",
    "Provenance",
    "QualityFlags",
    "ReplayQuality",
    "SourceSequence",
    "TimeBasis",
]
