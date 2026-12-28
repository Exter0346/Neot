"""Bounded causal FLOW/L2 panel construction.

The panel deliberately has no label, horizon, candle, or technical-indicator
inputs.  Its observation population is the complete ``symbol x decision-time``
grid frozen by :class:`PanelContract`.  Missing modalities remain ``None`` and
are accompanied by explicit availability/readiness masks.
"""

from __future__ import annotations

import hashlib
import json
import math
import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import TypeAlias

from neot.data.cache_identity import (
    ArtifactFingerprint,
    CacheIntegrityError,
    canonical_digest,
    fingerprint_file,
    is_sha256,
)
from neot.data.causal_flow import aggregate_flow, reconstruct_flow
from neot.data.causal_l2 import BookObservation, reconstruct_l2
from neot.data.contracts import CausalEvent, Channel, ContractError, TimeBasis
from neot.storage.durable_writer import atomic_write_json

PANEL_SCHEMA_VERSION = "neot_causal_panel/v3"

FEATURE_WHITELIST = (
    "flow_available",
    "flow_ready",
    "flow_notional_available",
    "flow_trade_count",
    "flow_buy_count",
    "flow_sell_count",
    "flow_buy_quantity",
    "flow_sell_quantity",
    "flow_signed_quantity",
    "flow_total_quantity",
    "flow_total_notional",
    "flow_vwap",
    "flow_last_price",
    "l2_available",
    "l2_ready",
    "l2_sequence_verified",
    "l2_age_ms",
    "l2_best_bid",
    "l2_best_ask",
    "l2_mid_price",
    "l2_spread_bps",
    "l2_top_bid_quantity",
    "l2_top_ask_quantity",
    "l2_top_imbalance",
)

_BOOLEAN_FEATURES = frozenset(
    {
        "flow_available",
        "flow_ready",
        "flow_notional_available",
        "l2_available",
        "l2_ready",
        "l2_sequence_verified",
    }
)
_INTEGER_FEATURES = frozenset({"flow_trade_count", "flow_buy_count", "flow_sell_count"})
_FLOW_VALUES = tuple(
    name for name in FEATURE_WHITELIST if name.startswith("flow_") and name not in _BOOLEAN_FEATURES
)
_L2_VALUES = tuple(
    name for name in FEATURE_WHITELIST if name.startswith("l2_") and name not in _BOOLEAN_FEATURES
)
_SYMBOL = re.compile(r"[A-Z0-9]+")  # the symbol rule of CausalEvent

FeatureValue: TypeAlias = bool | int | float | None


class CausalPanelError(ContractError):
    """Raised when a panel or its bounded source contract is invalid."""


def _require_int(value: object, name: str) -> int:
    if not isinstance(value, int) or isinstance(value, bool):
        raise CausalPanelError(f"{name} must be an integer")
    return value


def _require_string(value: object, name: str) -> str:
    if not isinstance(value, str) or not value:
        raise CausalPanelError(f"{name} must be a non-empty string")
    return value


def _require_keys(value: Mapping[str, object], expected: set[str], name: str) -> None:
    difference = set(value) ^ expected
    if difference:
        raise CausalPanelError(
            f"{name} has missing or unknown fields: {', '.join(sorted(map(str, difference)))}"
        )


def _events_digest(events: Iterable[CausalEvent]) -> str:
    """Hash the events themselves, not the order in which the caller listed them."""

    return canonical_digest(sorted(canonical_digest(event.to_dict()) for event in events))


@dataclass(frozen=True, slots=True)
class PanelContract:
    """Frozen population and freshness contract for one panel artifact."""

    dataset_role: str
    expected_symbols: tuple[str, ...]
    start_ns: int
    end_ns: int
    interval_ns: int
    l2_stale_after_ns: int
    schema_version: str = PANEL_SCHEMA_VERSION
    time_basis: TimeBasis = TimeBasis.HISTORICAL_EVENT_TIME

    def __post_init__(self) -> None:
        if not isinstance(self.time_basis, TimeBasis):
            raise CausalPanelError("panel requires an explicit TimeBasis")
        if self.schema_version != PANEL_SCHEMA_VERSION:
            raise CausalPanelError("unsupported panel schema_version")
        if not self.dataset_role:
            raise CausalPanelError("dataset_role cannot be empty")
        if not self.expected_symbols:
            raise CausalPanelError("expected_symbols cannot be empty")
        if self.expected_symbols != tuple(sorted(set(self.expected_symbols))):
            raise CausalPanelError("expected_symbols must be sorted and unique")
        if not all(_SYMBOL.fullmatch(symbol) for symbol in self.expected_symbols):
            raise CausalPanelError("expected_symbols must be uppercase alphanumeric symbols")
        for name in ("start_ns", "end_ns", "interval_ns", "l2_stale_after_ns"):
            _require_int(getattr(self, name), name)
        if self.start_ns < 0 or self.end_ns <= self.start_ns:
            raise CausalPanelError("panel time range must be positive and ordered")
        if self.interval_ns <= 0 or (self.end_ns - self.start_ns) % self.interval_ns:
            raise CausalPanelError("panel range must be divisible by interval_ns")
        if self.l2_stale_after_ns < 0:
            raise CausalPanelError("l2_stale_after_ns cannot be negative")

    @property
    def decision_times(self) -> tuple[int, ...]:
        return tuple(range(self.start_ns + self.interval_ns, self.end_ns + 1, self.interval_ns))

    @property
    def expected_row_count(self) -> int:
        return len(self.expected_symbols) * len(self.decision_times)

    def to_dict(self) -> dict[str, object]:
        return {
            "schema_version": self.schema_version,
            "dataset_role": self.dataset_role,
            "expected_symbols": list(self.expected_symbols),
            "start_ns": self.start_ns,
            "end_ns": self.end_ns,
            "interval_ns": self.interval_ns,
            "l2_stale_after_ns": self.l2_stale_after_ns,
            "time_basis": self.time_basis.value,
            "feature_whitelist": list(FEATURE_WHITELIST),
        }

    @property
    def digest(self) -> str:
        return canonical_digest(self.to_dict())


@dataclass(frozen=True, slots=True)
class PanelStream:
    """Content-bound canonical events for one symbol and one modality."""

    family: str
    symbol: str
    events: tuple[CausalEvent, ...]
    event_count: int
    sha256: str

    @classmethod
    def seal(
        cls,
        *,
        family: str,
        symbol: str,
        events: Sequence[CausalEvent],
    ) -> PanelStream:
        rows = tuple(events)
        stream = cls(
            family=family,
            symbol=symbol,
            events=rows,
            event_count=len(rows),
            sha256=_events_digest(rows),
        )
        stream.validate()
        return stream

    def validate(self) -> None:
        if self.family not in {"flow", "l2"}:
            raise CausalPanelError("panel stream family must be flow or l2")
        if not _SYMBOL.fullmatch(self.symbol):
            raise CausalPanelError("panel stream symbol must be uppercase alphanumeric")
        if self.event_count != len(self.events):
            raise CausalPanelError("panel stream event_count mismatch")
        if not is_sha256(self.sha256):
            raise CausalPanelError("panel stream sha256 is malformed")
        if self.sha256 != _events_digest(self.events):
            raise CausalPanelError("panel stream content hash mismatch")
        allowed = (
            {Channel.TRADE}
            if self.family == "flow"
            else {
                Channel.BOOK_SNAPSHOT,
                Channel.BOOK_DELTA,
            }
        )
        for event in self.events:
            if event.canonical_symbol != self.symbol:
                raise CausalPanelError("panel stream mixes symbols")
            if event.channel not in allowed:
                raise CausalPanelError("panel stream contains a channel from another modality")


@dataclass(frozen=True, slots=True)
class SymbolStreams:
    flow: PanelStream
    l2: PanelStream

    def validate(self, symbol: str, *, known_before_ns: int | None = None) -> None:
        """Check both streams; the market is compared only for events known before the limit."""

        self.flow.validate()
        self.l2.validate()
        if self.flow.family != "flow" or self.l2.family != "l2":
            raise CausalPanelError("symbol streams have wrong modality roles")
        if self.flow.symbol != symbol or self.l2.symbol != symbol:
            raise CausalPanelError("symbol stream identity mismatch")
        instruments = {
            (event.exchange, event.market_type)
            for stream in (self.flow, self.l2)
            for event in stream.events
            if known_before_ns is None or event.knowledge_time_ns < known_before_ns
        }
        if len(instruments) > 1:
            raise CausalPanelError("symbol streams mix instruments from different markets")


@dataclass(frozen=True, slots=True)
class PanelSourceHashes:
    symbol: str
    flow_sha256: str
    l2_sha256: str

    def __post_init__(self) -> None:
        if not self.symbol:
            raise CausalPanelError("source hash symbol cannot be empty")
        if not is_sha256(self.flow_sha256) or not is_sha256(self.l2_sha256):
            raise CausalPanelError("source hashes must be lowercase SHA256")

    def to_dict(self) -> dict[str, str]:
        return {
            "symbol": self.symbol,
            "flow_sha256": self.flow_sha256,
            "l2_sha256": self.l2_sha256,
        }


@dataclass(frozen=True, slots=True)
class PanelRow:
    schema_version: str
    dataset_role: str
    symbol: str
    decision_time_ns: int
    features: dict[str, FeatureValue]

    @property
    def key(self) -> tuple[int, str]:
        return self.decision_time_ns, self.symbol

    def validate(self) -> None:
        if self.schema_version != PANEL_SCHEMA_VERSION:
            raise CausalPanelError("panel row has wrong schema_version")
        if not self.dataset_role or not self.symbol or self.decision_time_ns < 0:
            raise CausalPanelError("panel row identity is invalid")
        if tuple(self.features) != FEATURE_WHITELIST:
            raise CausalPanelError("panel row feature whitelist/order mismatch")
        for name, value in self.features.items():
            if name in _BOOLEAN_FEATURES:
                if not isinstance(value, bool):
                    raise CausalPanelError(f"{name} must be boolean")
                continue
            if value is None:
                continue
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise CausalPanelError(f"{name} must be finite numeric or null")
            if not math.isfinite(float(value)):
                raise CausalPanelError(f"{name} cannot be non-finite")
            if name in _INTEGER_FEATURES and not isinstance(value, int):
                raise CausalPanelError(f"{name} must be an integer or null")
        flow_available = self.features["flow_available"]
        flow_ready = self.features["flow_ready"]
        notional_available = self.features["flow_notional_available"]
        l2_available = self.features["l2_available"]
        l2_ready = self.features["l2_ready"]
        assert isinstance(flow_available, bool)
        assert isinstance(flow_ready, bool)
        assert isinstance(notional_available, bool)
        assert isinstance(l2_available, bool)
        assert isinstance(l2_ready, bool)
        if flow_ready and not flow_available:
            raise CausalPanelError("FLOW cannot be ready while unavailable")
        if notional_available and not flow_available:
            raise CausalPanelError("FLOW notional cannot be available while FLOW is unavailable")
        if notional_available != (self.features["flow_total_notional"] is not None):
            raise CausalPanelError("FLOW notional must be null exactly when its mask is false")
        if l2_ready and not l2_available:
            raise CausalPanelError("L2 cannot be ready while unavailable")
        if not flow_available and any(self.features[name] is not None for name in _FLOW_VALUES):
            raise CausalPanelError("unavailable FLOW values must remain null")
        if flow_available and any(
            self.features[name] is None for name in _FLOW_VALUES if name != "flow_total_notional"
        ):
            raise CausalPanelError("available FLOW requires complete whitelisted values")
        if not l2_available and any(self.features[name] is not None for name in _L2_VALUES):
            raise CausalPanelError("unavailable L2 values must remain null")
        if not l2_available and self.features["l2_sequence_verified"] is not False:
            raise CausalPanelError("unavailable L2 cannot claim verified sequence")
        if l2_available and any(self.features[name] is None for name in _L2_VALUES):
            raise CausalPanelError("available L2 requires complete whitelisted values")

    def to_dict(self) -> dict[str, object]:
        return {
            "schema_version": self.schema_version,
            "dataset_role": self.dataset_role,
            "symbol": self.symbol,
            "decision_time_ns": self.decision_time_ns,
            "features": self.features,
        }

    @classmethod
    def from_mapping(cls, value: Mapping[str, object]) -> PanelRow:
        _require_keys(
            value,
            {"schema_version", "dataset_role", "symbol", "decision_time_ns", "features"},
            "panel row",
        )
        raw_features = value.get("features")
        if not isinstance(raw_features, Mapping):
            raise CausalPanelError("panel row features must be an object")
        if set(raw_features) != set(FEATURE_WHITELIST):
            raise CausalPanelError("panel row feature whitelist mismatch")
        features: dict[str, FeatureValue] = {}
        for name in FEATURE_WHITELIST:
            raw_value = raw_features[name]
            if raw_value is not None and (
                isinstance(raw_value, (str, list, dict))
                or not isinstance(raw_value, (bool, int, float))
            ):
                raise CausalPanelError("feature values must be scalar numeric/boolean/null")
            features[name] = raw_value
        row = cls(
            schema_version=_require_string(value.get("schema_version"), "schema_version"),
            dataset_role=_require_string(value.get("dataset_role"), "dataset_role"),
            symbol=_require_string(value.get("symbol"), "symbol"),
            decision_time_ns=_require_int(value.get("decision_time_ns"), "decision_time_ns"),
            features=features,
        )
        row.validate()
        return row


@dataclass(frozen=True, slots=True)
class PanelBundle:
    schema_version: str
    dataset_role: str
    contract_sha256: str
    source_hashes: tuple[PanelSourceHashes, ...]
    rows: tuple[PanelRow, ...]

    def to_dict(self) -> dict[str, object]:
        return {
            "schema_version": self.schema_version,
            "dataset_role": self.dataset_role,
            "contract_sha256": self.contract_sha256,
            "feature_whitelist": list(FEATURE_WHITELIST),
            "source_hashes": [source.to_dict() for source in self.source_hashes],
            "rows": [row.to_dict() for row in self.rows],
        }

    @property
    def digest(self) -> str:
        return canonical_digest(self.to_dict())

    @classmethod
    def from_mapping(cls, value: Mapping[str, object]) -> PanelBundle:
        _require_keys(
            value,
            {
                "schema_version",
                "dataset_role",
                "contract_sha256",
                "feature_whitelist",
                "source_hashes",
                "rows",
            },
            "panel bundle",
        )
        whitelist = value.get("feature_whitelist")
        if whitelist != list(FEATURE_WHITELIST):
            raise CausalPanelError("serialized panel feature whitelist mismatch")
        raw_sources = value.get("source_hashes")
        raw_rows = value.get("rows")
        if not isinstance(raw_sources, list) or not all(
            isinstance(item, Mapping) for item in raw_sources
        ):
            raise CausalPanelError("source_hashes must be an array of objects")
        if not isinstance(raw_rows, list) or not all(
            isinstance(item, Mapping) for item in raw_rows
        ):
            raise CausalPanelError("rows must be an array of objects")
        for item in raw_sources:
            _require_keys(item, {"symbol", "flow_sha256", "l2_sha256"}, "panel source hash")
        sources = tuple(
            PanelSourceHashes(
                symbol=_require_string(item.get("symbol"), "source symbol"),
                flow_sha256=_require_string(item.get("flow_sha256"), "flow_sha256"),
                l2_sha256=_require_string(item.get("l2_sha256"), "l2_sha256"),
            )
            for item in raw_sources
        )
        return cls(
            schema_version=_require_string(value.get("schema_version"), "schema_version"),
            dataset_role=_require_string(value.get("dataset_role"), "dataset_role"),
            contract_sha256=_require_string(value.get("contract_sha256"), "contract_sha256"),
            source_hashes=sources,
            rows=tuple(PanelRow.from_mapping(item) for item in raw_rows),
        )


def _as_float(value: Decimal | None, name: str) -> float:
    if value is None:
        raise CausalPanelError(f"ready L2 has no {name}")
    result = float(value)
    if not math.isfinite(result):
        raise CausalPanelError(f"L2 {name} is non-finite")
    return result


def _empty_features() -> dict[str, FeatureValue]:
    return {name: False if name in _BOOLEAN_FEATURES else None for name in FEATURE_WHITELIST}


def _apply_l2(
    features: dict[str, FeatureValue],
    observation: BookObservation | None,
    *,
    decision_time_ns: int,
    stale_after_ns: int,
) -> None:
    if observation is None or not observation.available or not observation.ready:
        return
    elapsed_ns = decision_time_ns - observation.knowledge_time_ns
    if observation.age_ms is None:
        raise CausalPanelError("ready L2 observation requires declared age")
    age_ns = observation.age_ms * 1_000_000 + elapsed_ns
    if age_ns < 0 or age_ns > stale_after_ns:
        return
    if observation.bids is None or observation.asks is None:
        raise CausalPanelError("ready L2 observation has no levels")
    best_bid = _as_float(observation.best_bid, "best_bid")
    best_ask = _as_float(observation.best_ask, "best_ask")
    bid_quantity = _as_float(observation.bids[0].quantity, "top_bid_quantity")
    ask_quantity = _as_float(observation.asks[0].quantity, "top_ask_quantity")
    midpoint = (best_bid + best_ask) / 2.0
    quantity_sum = bid_quantity + ask_quantity
    if midpoint <= 0 or quantity_sum <= 0:
        raise CausalPanelError("ready L2 top-of-book values must be positive")
    features.update(
        {
            "l2_available": True,
            "l2_ready": True,
            "l2_sequence_verified": observation.sequence_verified,
            "l2_age_ms": age_ns / 1_000_000.0,
            "l2_best_bid": best_bid,
            "l2_best_ask": best_ask,
            "l2_mid_price": midpoint,
            "l2_spread_bps": (best_ask - best_bid) / midpoint * 10_000.0,
            "l2_top_bid_quantity": bid_quantity,
            "l2_top_ask_quantity": ask_quantity,
            "l2_top_imbalance": (bid_quantity - ask_quantity) / quantity_sum,
        }
    )


def build_causal_panel(
    contract: PanelContract,
    streams: Mapping[str, SymbolStreams],
) -> PanelBundle:
    """Build the fixed population using only canonical FLOW/L2 reconstruction.

    Events that became known at or after ``contract.end_ns`` are dropped before their market and
    time basis are checked and before reconstruction, so they cannot change a row or make it fail.
    """

    if set(streams) != set(contract.expected_symbols):
        raise CausalPanelError("input streams do not match the complete expected symbol roster")
    rows: list[PanelRow] = []
    source_hashes: list[PanelSourceHashes] = []
    for symbol in contract.expected_symbols:
        pair = streams[symbol]
        pair.validate(symbol, known_before_ns=contract.end_ns)
        flow_events, l2_events = (
            [event for event in stream.events if event.knowledge_time_ns < contract.end_ns]
            for stream in (pair.flow, pair.l2)
        )
        if any(
            event.provenance.time_basis is not contract.time_basis
            for event in (*flow_events, *l2_events)
        ):
            raise CausalPanelError("panel streams must match the contract time basis")
        flow_windows = aggregate_flow(
            reconstruct_flow(flow_events),
            start_ns=contract.start_ns,
            end_ns=contract.end_ns,
            interval_ns=contract.interval_ns,
        )
        l2_observations = reconstruct_l2(l2_events)
        l2_index = 0
        latest_l2: BookObservation | None = None
        for decision_time_ns, flow in zip(contract.decision_times, flow_windows, strict=True):
            while (
                l2_index < len(l2_observations)
                and l2_observations[l2_index].knowledge_time_ns < decision_time_ns
            ):
                latest_l2 = l2_observations[l2_index]
                l2_index += 1
            features = _empty_features()
            if flow.available:
                features.update(
                    {
                        "flow_available": True,
                        "flow_ready": flow.ready,
                        "flow_notional_available": flow.total_notional is not None,
                        "flow_trade_count": flow.trade_count,
                        "flow_buy_count": flow.buy_count,
                        "flow_sell_count": flow.sell_count,
                        "flow_buy_quantity": flow.buy_quantity,
                        "flow_sell_quantity": flow.sell_quantity,
                        "flow_signed_quantity": flow.signed_quantity,
                        "flow_total_quantity": flow.total_quantity,
                        "flow_total_notional": flow.total_notional,
                        "flow_vwap": flow.vwap,
                        "flow_last_price": flow.last_price,
                    }
                )
            _apply_l2(
                features,
                latest_l2,
                decision_time_ns=decision_time_ns,
                stale_after_ns=contract.l2_stale_after_ns,
            )
            row = PanelRow(
                schema_version=PANEL_SCHEMA_VERSION,
                dataset_role=contract.dataset_role,
                symbol=symbol,
                decision_time_ns=decision_time_ns,
                features=features,
            )
            row.validate()
            rows.append(row)
        source_hashes.append(PanelSourceHashes(symbol, pair.flow.sha256, pair.l2.sha256))
    rows.sort(key=lambda row: row.key)
    bundle = PanelBundle(
        schema_version=PANEL_SCHEMA_VERSION,
        dataset_role=contract.dataset_role,
        contract_sha256=contract.digest,
        source_hashes=tuple(source_hashes),
        rows=tuple(rows),
    )
    validate_panel(bundle, contract)
    return bundle


def validate_panel(
    bundle: PanelBundle,
    contract: PanelContract,
    *,
    expected_source_hashes: Sequence[PanelSourceHashes] | None = None,
) -> None:
    """Fail closed on population, role, schema, source, or feature drift."""

    if bundle.schema_version != PANEL_SCHEMA_VERSION:
        raise CausalPanelError("panel bundle has wrong schema_version")
    if bundle.dataset_role != contract.dataset_role:
        raise CausalPanelError("panel bundle has wrong dataset_role")
    if bundle.contract_sha256 != contract.digest:
        raise CausalPanelError("panel contract hash mismatch")
    symbols = tuple(source.symbol for source in bundle.source_hashes)
    if symbols != contract.expected_symbols:
        raise CausalPanelError("panel source roster is incomplete or unordered")
    if expected_source_hashes is not None and bundle.source_hashes != tuple(expected_source_hashes):
        raise CausalPanelError("panel source hash manifest mismatch")
    if len(bundle.rows) != contract.expected_row_count:
        raise CausalPanelError("panel row count does not match frozen population")
    actual_keys: list[tuple[int, str]] = []
    for row in bundle.rows:
        row.validate()
        if row.dataset_role != contract.dataset_role:
            raise CausalPanelError("panel row has wrong dataset_role")
        actual_keys.append(row.key)
    if len(actual_keys) != len(set(actual_keys)):
        raise CausalPanelError("duplicate panel row key")
    expected_keys = [
        (decision_time, symbol)
        for decision_time in contract.decision_times
        for symbol in contract.expected_symbols
    ]
    if actual_keys != expected_keys:
        raise CausalPanelError("panel row population/order differs from frozen contract")


def write_panel(path: Path, bundle: PanelBundle, contract: PanelContract) -> ArtifactFingerprint:
    """Atomically write one validated panel and return its content fingerprint."""

    validate_panel(bundle, contract)
    atomic_write_json(path, bundle.to_dict(), pretty=True)
    return fingerprint_file(path, logical_name=path.name, row_count=len(bundle.rows))


def read_panel(
    path: Path,
    *,
    contract: PanelContract,
    expected_artifact: ArtifactFingerprint,
    expected_source_hashes: Sequence[PanelSourceHashes],
) -> PanelBundle:
    """Read only bytes matching the frozen file and source manifests."""

    try:
        content = path.read_bytes()
    except OSError as error:
        raise CacheIntegrityError(f"cannot read causal panel: {path}") from error
    actual = ArtifactFingerprint(
        logical_name=expected_artifact.logical_name,
        sha256=hashlib.sha256(content).hexdigest(),
        size_bytes=len(content),
    )
    if actual != expected_artifact:
        raise CacheIntegrityError("causal panel artifact fingerprint mismatch")
    try:
        value = json.loads(content.decode("utf-8"))
    except ValueError as error:
        raise CausalPanelError("causal panel is not valid JSON") from error
    if not isinstance(value, Mapping):
        raise CausalPanelError("causal panel root must be an object")
    bundle = PanelBundle.from_mapping(value)
    validate_panel(bundle, contract, expected_source_hashes=expected_source_hashes)
    return bundle


__all__ = [
    "FEATURE_WHITELIST",
    "PANEL_SCHEMA_VERSION",
    "CausalPanelError",
    "PanelBundle",
    "PanelContract",
    "PanelRow",
    "PanelSourceHashes",
    "PanelStream",
    "SymbolStreams",
    "build_causal_panel",
    "read_panel",
    "validate_panel",
    "write_panel",
]
