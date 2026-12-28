"""Typed causal market-data contracts.

The contract intentionally separates transport availability from feature
readiness. Missing values are represented by ``None`` and explicit masks;
numeric zero is never a missing-value sentinel.

Times, orders, and row indexes are built-in ``int`` values. Floats, booleans,
and NumPy scalars are rejected instead of being converted: a float cannot hold
a current nanosecond timestamp exactly, and NaN is neither early nor late.
"""

from __future__ import annotations

import math
import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, fields
from enum import StrEnum
from typing import TypeAlias, TypeVar

SCHEMA_VERSION = "neot_causal_market/v2"

# A receive clock may run behind the exchange clock, but only by a plausible clock error.
MAX_CLOCK_SKEW_NS = 60 * 1_000_000_000
# Unix nanoseconds have been above 10**18 since 2001. The same instant in seconds, milliseconds,
# or microseconds stays below 10**16, so one event holding both kinds of value mixes units.
_UNIX_NS_FLOOR = 10**18
_COARSER_UNIT_CEILING = 10**16
# Python refuses to convert longer integers to or from decimal text, so they have no JSON form.
_MAX_DIGITS = 4_300
_INTEGER_LIMIT = 10**_MAX_DIGITS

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


ORDER_BOOK_CHANNELS = frozenset({Channel.BOOK_SNAPSHOT, Channel.BOOK_DELTA})


class ReplayQuality(StrEnum):
    PASS = "pass"
    CANONICALIZED = "canonicalized"
    DEGRADED = "degraded"
    FAIL = "fail"
    NOT_APPLICABLE = "not_applicable"


_SYMBOL = re.compile(r"^[A-Z0-9]+$")
_SHA256 = re.compile(r"^[a-f0-9]{64}$")
_Member = TypeVar("_Member", bound=StrEnum)


def json_object(value: object, name: str) -> dict[str, JsonValue]:
    """Return a validated deep copy that shares no mutable state with ``value``."""

    if not isinstance(value, Mapping):
        raise ContractError(f"{name} must be an object")
    result: dict[str, JsonValue] = {}
    for key, item in value.items():
        if not isinstance(key, str):
            raise ContractError(f"{name} keys must be strings")
        result[_encodable(key, f"{name} key")] = _coerce_json(item, f"{name}.{key}")
    return result


def _coerce_json(value: object, path: str) -> JsonValue:
    if value is None or isinstance(value, bool):
        return value
    if isinstance(value, str):
        return _encodable(value, path)
    if isinstance(value, int):
        return _convertible(value, path)
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ContractError(f"{path} contains a non-finite number")
        return value
    if isinstance(value, Mapping):
        return json_object(value, path)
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
        if not isinstance(self.replay_quality, ReplayQuality):
            raise ContractError("replay_quality must be an explicit ReplayQuality")
        _optional_bool(self.snapshot_complete, "snapshot_complete")
        _optional_bool(self.crossed, "crossed")
        _optional_bool(self.locked, "locked")
        _required_bool(self.row_excluded, "row_excluded")
        for name, value in (
            ("missing_update_rate", self.missing_update_rate),
            ("missing_delete_rate", self.missing_delete_rate),
        ):
            rate = _optional_float(value, name)
            if rate is not None and not 0 <= rate <= 1:
                raise ContractError(f"{name} must be finite and within [0, 1]")
        _optional_float(self.clock_drift_ms, "clock_drift_ms")
        for note in self.notes:
            _encodable(note, "quality note")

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
        row = _exact_fields(value, "quality", cls)
        notes = row["notes"]
        if not isinstance(notes, (list, tuple)) or not all(isinstance(item, str) for item in notes):
            raise ContractError("quality.notes must be a string array")
        return cls(
            snapshot_complete=_optional_bool(row["snapshot_complete"], "snapshot_complete"),
            replay_quality=_member(ReplayQuality, row["replay_quality"], "replay_quality"),
            crossed=_optional_bool(row["crossed"], "crossed"),
            locked=_optional_bool(row["locked"], "locked"),
            row_excluded=_required_bool(row["row_excluded"], "row_excluded"),
            missing_update_rate=_optional_float(row["missing_update_rate"], "missing_update_rate"),
            missing_delete_rate=_optional_float(row["missing_delete_rate"], "missing_delete_rate"),
            clock_drift_ms=_optional_float(row["clock_drift_ms"], "clock_drift_ms"),
            notes=tuple(notes),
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
        for text in (self.source_id, self.revision, self.remote_path):
            _encodable(text, "provenance identity field")
        if not _SHA256.fullmatch(self.sha256):
            raise ContractError("provenance.sha256 must be lowercase SHA256")
        if require_int(self.raw_row_index, "raw_row_index") < 0:
            raise ContractError("raw_row_index cannot be negative")
        for name, value in (
            ("contract_multiplier", self.contract_multiplier),
            ("tick_size", self.tick_size),
        ):
            number = _optional_float(value, name)
            if number is not None and number <= 0:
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
        row = _exact_fields(value, "provenance", cls)
        return cls(
            source_id=_required_string(row["source_id"], "source_id"),
            revision=_required_string(row["revision"], "revision"),
            remote_path=_required_string(row["remote_path"], "remote_path"),
            sha256=_required_string(row["sha256"], "sha256"),
            raw_row_index=require_int(row["raw_row_index"], "raw_row_index"),
            contract_multiplier=_optional_float(row["contract_multiplier"], "contract_multiplier"),
            tick_size=_optional_float(row["tick_size"], "tick_size"),
            time_basis=_member(TimeBasis, row["time_basis"], "time_basis"),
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
        for text in (self.event_id, self.exchange, self.exchange_symbol, self.canonical_symbol):
            _encodable(text, "event identity field")
        if not _SYMBOL.fullmatch(self.canonical_symbol):
            raise ContractError("canonical_symbol must match ^[A-Z0-9]+$")
        if not isinstance(self.market_type, MarketType):
            raise ContractError("market_type must be an explicit MarketType")
        if not isinstance(self.channel, Channel):
            raise ContractError("channel must be an explicit Channel")
        _required_bool(self.channel_available, "channel_available")
        _required_bool(self.channel_ready, "channel_ready")
        _required_bool(self.gap_before, "gap_before")
        _required_bool(self.reset_required, "reset_required")
        _source_sequence(self.source_sequence, "source_sequence")
        _source_sequence(self.previous_source_sequence, "previous_source_sequence")
        self._validate_times()
        age_ms = _optional_float(self.channel_age_ms, "channel_age_ms")
        if age_ms is not None and age_ms < 0:
            raise ContractError("channel_age_ms must be finite and non-negative")
        if self.channel_available:
            if age_ms is None:
                raise ContractError("available event requires explicit channel_age_ms")
            # A source may round its age down to whole milliseconds, but not further.
            delay_ms = self.publication_delay_ms
            if age_ms < math.floor(delay_ms) and not math.isclose(age_ms, delay_ms, rel_tol=1e-12):
                raise ContractError(
                    "channel_age_ms is below the delay between exchange event and knowledge time"
                )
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
        if self.channel_ready and self.payload is None:
            raise ContractError("ready event requires a payload")
        if self.payload is not None:
            # The event owns its payload: later changes to the caller's object cannot reach it.
            object.__setattr__(self, "payload", json_object(self.payload, "payload"))
        if self.channel is Channel.CANDLE and self.payload is not None:
            self._validate_candle()

    @property
    def knowledge_time_ns(self) -> int:
        """Publication reference time; source timestamps remain unchanged."""
        if self.provenance.time_basis is TimeBasis.HISTORICAL_EVENT_TIME:
            return self.exchange_event_time_ns
        assert self.receive_time_ns is not None
        return max(self.exchange_event_time_ns, self.receive_time_ns)

    @property
    def publication_delay_ms(self) -> float:
        """Age the event already has at its knowledge time; zero in historical-event-time mode."""
        return elapsed_ms(self.exchange_event_time_ns, self.knowledge_time_ns)

    @property
    def rejected_by_quality(self) -> bool:
        """Whether the event's own quality flags forbid using it as market state."""
        flags = self.quality
        if flags.row_excluded or flags.replay_quality is ReplayQuality.FAIL:
            return True
        return self.channel in ORDER_BOOK_CHANNELS and (
            flags.crossed is True or flags.locked is True
        )

    def _validate_times(self) -> None:
        times = [require_int(self.exchange_event_time_ns, "exchange_event_time_ns")]
        for name, value in (
            ("source_time_ns", self.source_time_ns),
            ("receive_time_ns", self.receive_time_ns),
        ):
            if value is not None:
                times.append(require_int(value, name))
        if min(times) < 0:
            raise ContractError("event times cannot be negative")
        if require_int(self.source_order, "source_order") < 0:
            raise ContractError("source_order cannot be negative")
        require_one_time_unit(times, "event")
        if self.provenance.time_basis is not TimeBasis.OBSERVED_TIME:
            return
        if self.receive_time_ns is None:
            raise ContractError("observed_time event requires receive_time_ns")
        if self.exchange_event_time_ns - self.receive_time_ns > MAX_CLOCK_SKEW_NS:
            raise ContractError("receive_time_ns precedes the exchange event beyond clock skew")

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
        require_one_time_unit((start, end, self.exchange_event_time_ns), "candle")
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
            "payload": None if self.payload is None else json_object(self.payload, "payload"),
        }

    @classmethod
    def from_mapping(cls, value: Mapping[str, object]) -> CausalEvent:
        """Read exactly the fields :meth:`to_dict` writes; extra or missing fields are errors."""

        row = _exact_fields(value, "event", cls)
        payload = row["payload"]
        return cls(
            schema_version=_required_string(row["schema_version"], "schema_version"),
            event_id=_required_string(row["event_id"], "event_id"),
            exchange=_required_string(row["exchange"], "exchange"),
            market_type=_member(MarketType, row["market_type"], "market_type"),
            canonical_symbol=_required_string(row["canonical_symbol"], "canonical_symbol"),
            exchange_symbol=_required_string(row["exchange_symbol"], "exchange_symbol"),
            exchange_event_time_ns=require_int(
                row["exchange_event_time_ns"], "exchange_event_time_ns"
            ),
            source_time_ns=_optional_int(row["source_time_ns"], "source_time_ns"),
            receive_time_ns=_optional_int(row["receive_time_ns"], "receive_time_ns"),
            source_sequence=_source_sequence(row["source_sequence"], "source_sequence"),
            previous_source_sequence=_source_sequence(
                row["previous_source_sequence"], "previous_source_sequence"
            ),
            source_order=require_int(row["source_order"], "source_order"),
            channel=_member(Channel, row["channel"], "channel"),
            channel_available=_required_bool(row["channel_available"], "channel_available"),
            channel_ready=_required_bool(row["channel_ready"], "channel_ready"),
            channel_age_ms=_optional_float(row["channel_age_ms"], "channel_age_ms"),
            gap_before=_required_bool(row["gap_before"], "gap_before"),
            reset_required=_required_bool(row["reset_required"], "reset_required"),
            quality=QualityFlags.from_mapping(row["quality"]),
            provenance=Provenance.from_mapping(row["provenance"]),
            payload=None if payload is None else json_object(payload, "payload"),
        )


def elapsed_ms(start_ns: int, end_ns: int) -> float:
    """Return the milliseconds between two integer times."""

    try:
        return (end_ns - start_ns) / 1_000_000
    except OverflowError as error:
        raise ContractError("delay between event times is too large") from error


def require_one_time_unit(values: Iterable[int], name: str) -> None:
    """Reject current Unix nanoseconds next to values of a coarser unit."""

    times = tuple(values)
    if times and max(times) >= _UNIX_NS_FLOOR and min(times) < _COARSER_UNIT_CEILING:
        raise ContractError(f"{name} times mix nanoseconds with a coarser unit")


def _exact_fields(
    value: object,
    name: str,
    contract: type[CausalEvent] | type[Provenance] | type[QualityFlags],
) -> Mapping[str, object]:
    if not isinstance(value, Mapping):
        raise ContractError(f"{name} must be an object")
    expected = {field.name for field in fields(contract)}
    missing = sorted(expected - value.keys())
    unknown = sorted(str(key) for key in value.keys() - expected)
    if missing or unknown:
        raise ContractError(f"{name} has missing fields {missing} and unknown fields {unknown}")
    return value


def _member(kind: type[_Member], value: object, name: str) -> _Member:
    try:
        return kind(_required_string(value, name))
    except ValueError as error:
        raise ContractError(f"{name} has unsupported value {value!r}") from error


def _required_string(value: object, name: str) -> str:
    if not isinstance(value, str) or not value:
        raise ContractError(f"{name} must be a non-empty string")
    return value


def _encodable(value: str, name: str) -> str:
    """Reject text that has no UTF-8 form: an unpaired surrogate cannot be hashed or stored."""

    if not isinstance(value, str):
        raise ContractError(f"{name} must be a string")
    try:
        value.encode("utf-8")
    except UnicodeEncodeError as error:
        raise ContractError(f"{name} contains an unpaired surrogate") from error
    return value


def _convertible(value: int, name: str) -> int:
    if not -_INTEGER_LIMIT < value < _INTEGER_LIMIT:
        raise ContractError(f"{name} has more than {_MAX_DIGITS} digits")
    return value


def require_int(value: object, name: str) -> int:
    """Return a built-in integer; booleans, floats, and NumPy scalars are contract errors."""

    if not isinstance(value, int) or isinstance(value, bool):
        raise ContractError(f"{name} must be an integer")
    return _convertible(value, name)


def _optional_int(value: object, name: str) -> int | None:
    return None if value is None else require_int(value, name)


def _required_bool(value: object, name: str) -> bool:
    if not isinstance(value, bool):
        raise ContractError(f"{name} must be a boolean")
    return value


def _optional_bool(value: object, name: str) -> bool | None:
    if value is None:
        return None
    return _required_bool(value, name)


def _optional_float(value: object, name: str) -> float | None:
    if value is None:
        return None
    if not isinstance(value, (int, float)) or isinstance(value, bool):
        raise ContractError(f"{name} must be a number or null")
    try:
        result = float(value)
    except OverflowError as error:
        raise ContractError(f"{name} must be finite") from error
    if not math.isfinite(result):
        raise ContractError(f"{name} must be finite")
    return result


def _source_sequence(value: object, name: str) -> SourceSequence:
    if value is None:
        return value
    if isinstance(value, str):
        if len(value) > _MAX_DIGITS:
            raise ContractError(f"{name} is longer than {_MAX_DIGITS} characters")
        return _encodable(value, name)
    if isinstance(value, int) and not isinstance(value, bool):
        return _convertible(value, name)
    raise ContractError(f"{name} must be integer, string, or null")


__all__ = [
    "MAX_CLOCK_SKEW_NS",
    "ORDER_BOOK_CHANNELS",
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
