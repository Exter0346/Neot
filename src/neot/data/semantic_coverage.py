from __future__ import annotations

import copy
import datetime as dt
import json
import re
from collections import defaultdict
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from pathlib import Path, PurePosixPath
from typing import Final

UNKNOWN_SYMBOL: Final = "*UNKNOWN*"
MULTI_SYMBOL: Final = "*MULTI*"
SEMANTIC_KEY_FIELDS: Final = (
    "exchange",
    "market",
    "symbol",
    "period",
    "channel",
    "depth",
    "resolution",
)

DAY_DASH = re.compile(r"(?<!\d)(20\d{2}-\d{2}-\d{2})(?!\d)")
HOUR_COMPACT = re.compile(r"(?<!\d)(20\d{8})(?!\d)")
DAY_COMPACT = re.compile(r"(?<!\d)(20\d{6})(?!\d)")
MONTH_DASH = re.compile(r"(?<!\d)(20\d{2}-\d{2})(?!-?\d)")
MONTH_COMPACT = re.compile(r"(?<!\d)(20\d{4})(?!\d)")
RESOLUTION = re.compile(r"(?:^|[_-])(\d+(?:ms|s|m|h|d))(?:[_.-]|$)", re.IGNORECASE)


def _required_text(value: object, name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{name} must be a non-empty string")
    return value.strip()


def _normal_path(value: str) -> str:
    return value.replace("\\", "/")


@dataclass(frozen=True, slots=True)
class SemanticIdentity:
    """Canonical identity used for semantic market-data deduplication."""

    exchange: str
    market: str
    symbol: str
    period: str
    period_granularity: str
    channel: str
    depth: str
    resolution: str

    def __post_init__(self) -> None:
        for name in (
            "exchange",
            "market",
            "symbol",
            "period",
            "period_granularity",
            "channel",
            "depth",
            "resolution",
        ):
            _required_text(getattr(self, name), name)

    @property
    def key(self) -> str:
        return "|".join(getattr(self, name) for name in SEMANTIC_KEY_FIELDS)

    def to_dict(self) -> dict[str, str]:
        return {
            "exchange": self.exchange,
            "market": self.market,
            "symbol": self.symbol,
            "period": self.period,
            "period_granularity": self.period_granularity,
            "channel": self.channel,
            "depth": self.depth,
            "resolution": self.resolution,
        }

    @classmethod
    def from_mapping(cls, value: Mapping[str, object]) -> SemanticIdentity:
        return cls(
            exchange=_required_text(value.get("exchange"), "exchange"),
            market=_required_text(value.get("market"), "market"),
            symbol=_required_text(value.get("symbol"), "symbol"),
            period=_required_text(value.get("period"), "period"),
            period_granularity=_required_text(
                value.get("period_granularity", "range"), "period_granularity"
            ),
            channel=_required_text(value.get("channel"), "channel"),
            depth=_required_text(value.get("depth"), "depth"),
            resolution=_required_text(value.get("resolution"), "resolution"),
        )


@dataclass(frozen=True, slots=True)
class CoverageRecord:
    source_id: str
    revision: str
    remote_path: str
    identity: SemanticIdentity
    sha256: str = ""
    quality_path: str = ""

    def __post_init__(self) -> None:
        _required_text(self.source_id, "source_id")
        _required_text(self.revision, "revision")
        _required_text(self.remote_path, "remote_path")

    @property
    def artifact_key(self) -> tuple[str, str, str]:
        return self.source_id, self.revision, self.remote_path

    @classmethod
    def from_mapping(cls, value: Mapping[str, object]) -> CoverageRecord:
        semantic = value.get("semantic")
        identity_source = semantic if isinstance(semantic, Mapping) else value
        return cls(
            source_id=_required_text(value.get("source_id"), "source_id"),
            revision=_required_text(value.get("revision"), "revision"),
            remote_path=_required_text(value.get("remote_path"), "remote_path"),
            identity=SemanticIdentity.from_mapping(identity_source),
            sha256=str(value.get("sha256", "")),
            quality_path=str(value.get("quality_path", "")),
        )


@dataclass(frozen=True, slots=True)
class CoverageSnapshot:
    semantic_keys: frozenset[str]
    artifact_keys: frozenset[tuple[str, str, str]]
    symbols: frozenset[str]
    exchange_symbols: frozenset[tuple[str, str]]
    symbol_channels: frozenset[tuple[str, str]]
    symbol_years: frozenset[tuple[str, str]]
    formats: frozenset[tuple[str, str, str, str]]
    markets: frozenset[str]
    channels: frozenset[str]

    @classmethod
    def from_records(cls, records: Iterable[CoverageRecord]) -> CoverageSnapshot:
        rows = tuple(records)
        return cls(
            semantic_keys=frozenset(row.identity.key for row in rows),
            artifact_keys=frozenset(row.artifact_key for row in rows),
            symbols=frozenset(row.identity.symbol for row in rows),
            exchange_symbols=frozenset(
                (row.identity.exchange, row.identity.symbol) for row in rows
            ),
            symbol_channels=frozenset((row.identity.symbol, row.identity.channel) for row in rows),
            symbol_years=frozenset(
                (row.identity.symbol, row.identity.period[:4])
                for row in rows
                if row.identity.period[:4].isdigit()
            ),
            formats=frozenset(
                (
                    row.identity.exchange,
                    row.identity.channel,
                    row.identity.depth,
                    row.identity.resolution,
                )
                for row in rows
            ),
            markets=frozenset(row.identity.market for row in rows),
            channels=frozenset(row.identity.channel for row in rows),
        )


@dataclass(frozen=True, slots=True)
class ManifestCandidate:
    source_id: str
    revision: str
    path: str
    identity: SemanticIdentity
    payload: Mapping[str, object]
    allow_semantic_overlap: bool = False
    declared_semantic: Mapping[str, object] | None = None

    @property
    def artifact_key(self) -> tuple[str, str, str]:
        return self.source_id, self.revision, self.path

    @property
    def stable_key(self) -> tuple[str, str, str]:
        return self.source_id, self.revision, self.path


@dataclass(frozen=True, slots=True)
class CandidateDecision:
    candidate: ManifestCandidate
    score: int
    reasons: tuple[str, ...]
    accepted: bool


@dataclass(frozen=True, slots=True)
class ManifestSelection:
    manifest: dict[str, object]
    report: dict[str, object]
    decisions: tuple[CandidateDecision, ...]


def canonical_symbol(value: str | None) -> str:
    if value is None or not value.strip():
        return UNKNOWN_SYMBOL
    normalized = value.strip().upper()
    normalized = re.sub(r"(?:[-_]PERP)$", "", normalized)
    return re.sub(r"[^A-Z0-9*]", "", normalized) or UNKNOWN_SYMBOL


def infer_exchange(source_id: str, metadata: Mapping[str, object], path: str) -> str:
    declared = metadata.get("exchange")
    if isinstance(declared, str) and declared.strip():
        return declared.strip().lower()
    text = " ".join(
        (source_id, str(metadata.get("repo", "")), str(metadata.get("provenance", "")), path)
    ).lower()
    for name in (
        "binance",
        "bybit",
        "kucoin",
        "hyperliquid",
        "kraken",
        "okx",
        "bitget",
        "bitmex",
        "gate",
    ):
        if name in text:
            return name
    return "unknown"


def infer_market(source_id: str, metadata: Mapping[str, object], path: str) -> str:
    declared = metadata.get("market")
    if isinstance(declared, str) and declared.strip():
        value = declared.strip().lower().replace(" ", "_")
        if "spot" in value:
            return "spot"
        if "perpetual" in value or "futures" in value:
            return "usdt_perpetual_futures" if "usdt" in value else "perpetual_futures"
        return value
    text = " ".join(
        (source_id, str(metadata.get("repo", "")), str(metadata.get("provenance", "")), path)
    ).lower()
    if any(token in text for token in ("perpetual", "futures", "-perp", "usdt-m")):
        return "usdt_perpetual_futures"
    if "spot" in text or "1s-crypto-data" in text:
        return "spot"
    return "unknown"


def infer_symbol(source_id: str, path: str) -> tuple[str, str]:
    normalized_path = _normal_path(path)
    parts = PurePosixPath(normalized_path).parts
    lower = normalized_path.lower()
    if source_id.startswith("hyperliquid_") or source_id == "microbar_reference":
        return MULTI_SYMBOL, "aggregate_file"
    if source_id.startswith("kraken_") and parts:
        return canonical_symbol(parts[0]), "path"
    if source_id.startswith("bitget_") and len(parts) > 1:
        return canonical_symbol(parts[1]), "path"
    if source_id.startswith("gate_"):
        match = re.search(r"/([A-Z0-9]+_(?:USDT|USD|USDC))-20\d{4}", normalized_path.upper())
        if match:
            return canonical_symbol(match.group(1)), "path"
    if source_id.startswith("kucoin_"):
        match = re.search(r"/([A-Z0-9]+M)/[A-Z0-9]+M-", normalized_path)
        if match:
            return canonical_symbol(match.group(1)), "path"
    excluded = {"data", "depth", "snapshots", "book_ticks", "mini_ticker", "liquidations"}
    if parts and re.fullmatch(r"[A-Za-z0-9_-]+", parts[0]) and parts[0].lower() not in excluded:
        return canonical_symbol(parts[0]), "path"
    match = re.search(r"(?:^|/)([A-Z0-9]+(?:USDT|USD|USDC)(?:-PERP)?)", normalized_path.upper())
    if match:
        return canonical_symbol(match.group(1)), "path"
    if "snapshots/" in lower or "depth/" in lower:
        for part in parts:
            if part.upper().endswith(("USDT", "USD", "USDC")):
                return canonical_symbol(part), "path"
    return UNKNOWN_SYMBOL, "unknown"


def _valid_day(value: str, pattern: str) -> str | None:
    try:
        return dt.datetime.strptime(value, pattern).strftime(pattern)
    except ValueError:
        return None


def infer_period(path: str) -> tuple[str, str]:
    normalized_path = _normal_path(path)
    match = DAY_DASH.search(normalized_path)
    if match and _valid_day(match.group(1), "%Y-%m-%d"):
        return match.group(1), "day"
    match = HOUR_COMPACT.search(normalized_path)
    if match:
        try:
            value = dt.datetime.strptime(match.group(1), "%Y%m%d%H")
            return value.strftime("%Y-%m-%dT%H:00Z"), "hour"
        except ValueError:
            pass
    match = DAY_COMPACT.search(normalized_path)
    if match:
        parsed = _valid_day(match.group(1), "%Y%m%d")
        if parsed:
            return f"{parsed[:4]}-{parsed[4:6]}-{parsed[6:]}", "day"
    match = MONTH_DASH.search(normalized_path)
    if match:
        try:
            dt.datetime.strptime(match.group(1), "%Y-%m")
            return match.group(1), "month"
        except ValueError:
            pass
    match = MONTH_COMPACT.search(normalized_path)
    if match:
        try:
            value = dt.datetime.strptime(match.group(1), "%Y%m")
            return value.strftime("%Y-%m"), "month"
        except ValueError:
            pass
    return "*RANGE*", "range"


def infer_channel(
    source_id: str, path: str, metadata: Mapping[str, object]
) -> tuple[str, str, str]:
    normalized_path = _normal_path(path)
    lower = normalized_path.lower()
    depth, resolution = "na", "event"
    channel = "unknown"
    if source_id.startswith("kraken_futures_order_events"):
        channel = "order_events"
    elif source_id.startswith("kraken_") and len(PurePosixPath(normalized_path).parts) > 1:
        channel = PurePosixPath(normalized_path).parts[1].lower().replace("-", "_")
    elif "orderbooks_slice" in lower:
        channel, depth = "orderbook_snapshot", "10" if source_id.startswith("gate_") else "full"
    elif "orderbooks" in lower:
        channel, depth = "orderbook_delta", "full"
    elif "orderbooklv50" in lower:
        channel, depth = "orderbook_snapshot", "50"
    elif "l2orderbook-400" in lower:
        channel, depth = "orderbook_l2", "400"
    elif "l2orderbook-5000" in lower:
        channel, depth = "orderbook_l2", "5000"
    elif "depth_top1" in lower:
        channel, depth = "book_ticker", "1"
    elif "depth20" in lower:
        channel, depth = "orderbook_snapshot", "20"
    elif "_deltas." in lower or "/depth/" in lower:
        channel = "orderbook_delta"
    elif "/snapshots/" in lower or lower.startswith("snapshots/"):
        channel = "orderbook_snapshot"
    elif "aggtrade" in lower:
        channel = "agg_trades"
    elif "trades" in lower or "trade" in lower:
        channel = "trades"
    elif "funding_updates" in lower:
        channel = "funding_forecast_updates"
    elif "funding_applies" in lower:
        channel = "funding_realized"
    elif "fundingrate" in lower or "/funding/" in lower:
        channel = "funding"
    elif "mark_prices" in lower or "markprice" in lower:
        channel = "mark_price"
    elif "open_interest" in lower or "open-interest" in lower:
        channel = "open_interest"
    elif "liquidation" in lower:
        channel = "liquidations"
    elif "indexprice" in lower:
        channel = "index_price"
    elif "premiumindex" in lower:
        channel = "premium_index"
    elif "metrics" in lower:
        channel = "derivatives_metrics"
    elif "book_ticks" in lower or "/quote/" in lower:
        channel = "book_ticker"
    elif "mini_ticker" in lower:
        channel = "mini_ticker"
    elif "markets/" in lower:
        channel = "market_state"
    elif RESOLUTION.search(lower):
        channel = "candles_ohlcv"
    else:
        declared_channels = metadata.get("channels")
        if (
            isinstance(declared_channels, Sequence)
            and not isinstance(declared_channels, str)
            and len(declared_channels) == 1
        ):
            channel = str(declared_channels[0]).lower().replace("-", "_")
    match = RESOLUTION.search(normalized_path)
    event_channels = {
        "orderbook_snapshot",
        "orderbook_delta",
        "orderbook_l2",
        "trades",
        "agg_trades",
        "liquidations",
        "book_ticker",
        "order_events",
    }
    if channel == "order_events":
        resolution = "event"
    elif match:
        resolution = match.group(1).lower()
    elif channel in event_channels:
        resolution = "event"
    elif source_id.startswith("kraken_futures_analytics"):
        resolution = "15m"
    return channel, depth, resolution


def infer_identity(source_id: str, metadata: Mapping[str, object], path: str) -> SemanticIdentity:
    symbol, _ = infer_symbol(source_id, path)
    period, period_granularity = infer_period(path)
    channel, depth, resolution = infer_channel(source_id, path, metadata)
    return SemanticIdentity(
        exchange=infer_exchange(source_id, metadata, path),
        market=infer_market(source_id, metadata, path),
        symbol=symbol,
        period=period,
        period_granularity=period_granularity,
        channel=channel,
        depth=depth,
        resolution=resolution,
    )


def semantic_key(value: SemanticIdentity | Mapping[str, object]) -> str:
    identity = (
        value if isinstance(value, SemanticIdentity) else SemanticIdentity.from_mapping(value)
    )
    return identity.key


def load_coverage_jsonl(path: Path) -> tuple[CoverageRecord, ...]:
    records: list[CoverageRecord] = []
    for line_number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
        if not line.strip():
            continue
        payload = json.loads(line)
        if not isinstance(payload, dict):
            raise ValueError(f"coverage row {line_number} must be a JSON object")
        try:
            records.append(CoverageRecord.from_mapping(payload))
        except ValueError as exc:
            raise ValueError(f"invalid coverage row {line_number}: {exc}") from exc
    return tuple(records)


def write_coverage_jsonl(path: Path, records: Iterable[CoverageRecord]) -> None:
    rows = sorted(records, key=lambda row: (row.identity.key, *row.artifact_key))
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="\n") as stream:
        for row in rows:
            payload: dict[str, object] = {
                **row.identity.to_dict(),
                "semantic_key": row.identity.key,
                "source_id": row.source_id,
                "revision": row.revision,
                "remote_path": row.remote_path,
                "sha256": row.sha256,
                "quality_path": row.quality_path,
            }
            stream.write(json.dumps(payload, ensure_ascii=False, separators=(",", ":")) + "\n")


def _score_candidate(
    candidate: ManifestCandidate, snapshot: CoverageSnapshot
) -> tuple[int, tuple[str, ...]]:
    identity = candidate.identity
    if candidate.artifact_key in snapshot.artifact_keys:
        return 0, ("exact_source_revision_path_already_present",)
    if identity.key in snapshot.semantic_keys and not identity.symbol.startswith("*"):
        return 0, ("exact_semantic_coverage_already_present",)
    if identity.key in snapshot.semantic_keys:
        return 25, ("aggregate_partition_unresolved_requires_audit",)

    score = 40
    reasons = ["new_exact_semantic_unit"]
    if not identity.symbol.startswith("*") and identity.symbol not in snapshot.symbols:
        score += 15
        reasons.append("new_symbol")
    if (identity.exchange, identity.symbol) not in snapshot.exchange_symbols:
        score += 10
        reasons.append("new_exchange_symbol")
    if (identity.symbol, identity.channel) not in snapshot.symbol_channels:
        score += 10
        reasons.append("new_symbol_channel")
    year = identity.period[:4]
    if year.isdigit() and (identity.symbol, year) not in snapshot.symbol_years:
        score += 8
        reasons.append("new_symbol_year")
    format_key = (identity.exchange, identity.channel, identity.depth, identity.resolution)
    if format_key not in snapshot.formats:
        score += 7
        reasons.append("new_exchange_channel_depth_resolution")
    if identity.market not in snapshot.markets:
        score += 5
        reasons.append("new_market")
    if identity.channel not in snapshot.channels:
        score += 5
        reasons.append("new_channel")
    return min(score, 100), tuple(reasons)


def _manifest_candidates(config: Mapping[str, object]) -> tuple[ManifestCandidate, ...]:
    sources = config.get("sources")
    if not isinstance(sources, Mapping):
        raise ValueError("manifest.sources must be an object")
    candidates: list[ManifestCandidate] = []
    for source_id in sorted(str(name) for name in sources):
        raw_source = sources[source_id]
        if not isinstance(raw_source, Mapping):
            raise ValueError(f"manifest source {source_id!r} must be an object")
        revision = _required_text(raw_source.get("revision"), f"sources.{source_id}.revision")
        files = raw_source.get("files")
        if not isinstance(files, Sequence) or isinstance(files, (str, bytes)):
            raise ValueError(f"sources.{source_id}.files must be an array")
        allow_overlap = bool(raw_source.get("allow_semantic_overlap", False))
        sortable_files: list[Mapping[str, object]] = []
        for item in files:
            if not isinstance(item, Mapping):
                raise ValueError(f"sources.{source_id}.files entries must be objects")
            sortable_files.append(item)
        for item in sorted(sortable_files, key=lambda value: str(value.get("path", ""))):
            path = _required_text(item.get("path"), f"sources.{source_id}.files.path")
            declared = item.get("semantic")
            identity = (
                SemanticIdentity.from_mapping(declared)
                if isinstance(declared, Mapping)
                else infer_identity(source_id, raw_source, path)
            )
            candidates.append(
                ManifestCandidate(
                    source_id=source_id,
                    revision=revision,
                    path=path,
                    identity=identity,
                    payload=item,
                    allow_semantic_overlap=allow_overlap,
                    declared_semantic=declared if isinstance(declared, Mapping) else None,
                )
            )
    return tuple(candidates)


def _resolve_batch_duplicates(
    decisions: Iterable[CandidateDecision],
) -> tuple[CandidateDecision, ...]:
    grouped: dict[str, list[CandidateDecision]] = defaultdict(list)
    for decision in decisions:
        grouped[decision.candidate.identity.key].append(decision)

    resolved: list[CandidateDecision] = []
    for semantic_identity in sorted(grouped):
        group = sorted(grouped[semantic_identity], key=lambda value: value.candidate.stable_key)
        viable = [item for item in group if item.score > 0]
        if not viable:
            resolved.extend(group)
            continue
        if viable[0].candidate.identity.symbol.startswith("*"):
            resolved.extend(group)
            continue
        overlap = [item for item in viable if item.candidate.allow_semantic_overlap]
        non_overlap = [item for item in viable if not item.candidate.allow_semantic_overlap]
        winner = non_overlap[0] if non_overlap else None
        for item in group:
            accepted = item in overlap or item is winner
            reasons = item.reasons
            if item.score > 0 and not accepted:
                reasons += ("batch_semantic_duplicate_excluded",)
            resolved.append(replace(item, accepted=accepted, reasons=reasons))
    return tuple(sorted(resolved, key=lambda value: value.candidate.stable_key))


def score_manifest(
    config: Mapping[str, object],
    existing: Iterable[CoverageRecord],
    *,
    created_at: dt.datetime | None = None,
) -> ManifestSelection:
    """Return a deterministic, non-mutating novelty selection.

    Scores are calculated against the frozen existing coverage snapshot. Batch candidates do not
    change each other's novelty scores; exact batch duplicates are resolved separately with a
    deterministic source/revision/path tie rule.
    """

    snapshot = CoverageSnapshot.from_records(existing)
    candidates = _manifest_candidates(config)
    preliminary = tuple(
        CandidateDecision(
            candidate=candidate,
            score=(score_result := _score_candidate(candidate, snapshot))[0],
            reasons=score_result[1],
            accepted=score_result[0] > 0,
        )
        for candidate in candidates
    )
    decisions = _resolve_batch_duplicates(preliminary)
    selected_by_source: dict[str, list[dict[str, object]]] = defaultdict(list)
    histogram: dict[str, int] = defaultdict(int)
    for decision in decisions:
        histogram[str((decision.score // 10) * 10)] += 1
        if not decision.accepted:
            continue
        item = copy.deepcopy(dict(decision.candidate.payload))
        declared_extra = {
            str(name): value
            for name, value in (decision.candidate.declared_semantic or {}).items()
            if name not in decision.candidate.identity.to_dict() and value is not None
        }
        item["semantic"] = {**decision.candidate.identity.to_dict(), **declared_extra}
        item["semantic_key"] = decision.candidate.identity.key
        item["novelty_score"] = decision.score
        item["novelty_reasons"] = list(decision.reasons)
        selected_by_source[decision.candidate.source_id].append(item)

    selected_manifest = copy.deepcopy(dict(config))
    raw_sources = selected_manifest.get("sources")
    if not isinstance(raw_sources, dict):
        raise ValueError("manifest.sources must be an object")
    ordered_sources: dict[str, object] = {}
    for source_id in sorted(raw_sources):
        source = raw_sources[source_id]
        if not isinstance(source, dict):
            raise ValueError(f"manifest source {source_id!r} must be an object")
        updated = copy.deepcopy(source)
        updated["files"] = selected_by_source.get(source_id, [])
        ordered_sources[source_id] = updated
    selected_manifest["sources"] = ordered_sources

    timestamp = created_at or dt.datetime.now(dt.UTC)
    if timestamp.tzinfo is None:
        raise ValueError("created_at must be timezone-aware")
    accepted = sum(decision.accepted for decision in decisions)
    report: dict[str, object] = {
        "schema": "neot_semantic_novelty_selection/v2",
        "created_at": timestamp.astimezone(dt.UTC).isoformat(),
        "accepted_files": accepted,
        "rejected_files": len(decisions) - accepted,
        "rejected_exact_semantic_duplicates": sum(
            "exact_semantic_coverage_already_present" in decision.reasons
            or "batch_semantic_duplicate_excluded" in decision.reasons
            for decision in decisions
        ),
        "novelty_score_histogram": dict(sorted(histogram.items(), key=lambda item: int(item[0]))),
        "score_reference": "frozen_existing_coverage_only",
        "batch_tie_rule": "source_id_then_revision_then_path; intentional overlap is explicit",
    }
    selected_manifest["semantic_novelty_selection"] = report
    return ManifestSelection(manifest=selected_manifest, report=report, decisions=decisions)
