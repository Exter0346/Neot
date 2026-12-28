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
UNKNOWN_PERIOD: Final = "*RANGE*"
UNKNOWN_FIELD: Final = "unknown"
SEMANTIC_KEY_FIELDS: Final = (
    "exchange",
    "market",
    "symbol",
    "period",
    "channel",
    "depth",
    "resolution",
)

# A day with an optional hour or THHMM after it, a compact hour, or a month that is not the start
# of a day.
DATE_TOKEN = re.compile(
    r"(?<!\d)(?:"
    r"(?:20\d{2}-\d{2}-\d{2}|20\d{6})(?!\d)(?:T\d{4}(?!\d)|[-_/T](?:hour[=_-]|h)?\d{2}(?!\d))?"
    r"|20\d{8}(?!\d)"
    r"|(?:20\d{2}-\d{2}(?!-\d{1,2}(?!\d))|20\d{4})(?!\d)"
    r")"
)
# The number of digits in a date token decides its granularity.
PERIOD_FORMATS: Final = {
    6: ("month", "%Y%m", "%Y-%m"),
    8: ("day", "%Y%m%d", "%Y-%m-%d"),
    10: ("hour", "%Y%m%d%H", "%Y-%m-%dT%H:00Z"),
    12: ("minute", "%Y%m%d%H%M", "%Y-%m-%dT%H:%MZ"),
}
# A time of day in a form that DATE_TOKEN does not read, such as T130000.
UNREAD_TIME = re.compile(r"T\d")
DATE_DIRECTORIES = re.compile(r"(?<!\d)(20\d{2})/(\d{2})(?:/(\d{2}))?(?!\d)")
MONTHS: Final = ("JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC")
# BTCUSDT, BTCUSD_PERP, BTCUSDT_260925, BTCUSDT-25SEP26; a separated pair such as BTC-USDT only
# starts a component.
SYMBOL_TOKEN = re.compile(
    r"(?:(?<![A-Z0-9])[A-Z0-9]+|(?:(?<=/)|^)[A-Z0-9]+[-_])(?:USDT|USDC|USD)"
    r"(?:[-_](?:(?P<perpetual>PERP)|SWAP|"
    rf"(?P<delivery>\d{{6}}|\d{{1,2}}(?:{'|'.join(MONTHS)})\d{{2}})))?(?![A-Z0-9])",
    re.ASCII | re.IGNORECASE,
)
DELIVERY_SUFFIX = re.compile(r"(?<=usd|sdt|sdc)[-_](\d{6})(?![a-z0-9])", re.IGNORECASE)
COIN_MARGINED = re.compile(
    r"futures/cm/|(?<![a-z])coin[-_ ]?m(?:argin(?:ed)?)?(?![a-z])"
    r"|(?<!b)usd_(?:perp|\d{6})(?![a-z0-9])"
)
# Numbers that do not split a period: the depth in l2Orderbook-400 is part of the channel.
KNOWN_NUMBER = re.compile(r"l2orderbook-\d+", re.IGNORECASE)
PARTITION = re.compile(
    r"(?<![a-z0-9])(?:(?:part|chunk|shard|split|segment|piece|batch|file|vol)s?[-_=.]?\d+|\d+of\d+)",
    re.IGNORECASE,
)
STANDALONE_NUMBER = re.compile(r"(?<![A-Za-z0-9])\d+(?![A-Za-z0-9])")
# Case matters for one letter only: 1m is a minute and 1M is a month.
RESOLUTION = re.compile(
    r"(?<![A-Za-z0-9])(\d+)(ms|mo|[smhdw]|MS|MO|[SMHDW])(?![A-Za-z0-9])",
)
EXCHANGES: Final = (
    "binance",
    "bybit",
    "kucoin",
    "hyperliquid",
    "kraken",
    "okx",
    "bitget",
    "bitmex",
    "gate",
)
# Directory names that describe an archive, not an instrument, whatever their case.
NOT_A_SYMBOL: Final = frozenset(
    {
        *EXCHANGES,
        "data",
        "depth",
        "snapshots",
        "book_ticks",
        "mini_ticker",
        "liquidations",
        "spot",
        "futures",
        "um",
        "cm",
        "daily",
        "monthly",
        "trades",
        "klines",
    }
)
# How paths spell a channel, where that is not simply the name of the channel.
CHANNEL_SPELLING: Final = {
    "book_ticker": r"depth_top1|book_ticks|quote",
    "candles_ohlcv": r"klines?|candles?|ohlcv",
    "derivatives_metrics": r"metrics",
    "funding": r"funding[-_]?rates?|funding",
    "funding_forecast_updates": r"funding_updates",
    "funding_realized": r"funding_applies",
    "market_state": r"markets",
    "orderbook_delta": r"orderbooks",
    "orderbook_l2": r"l2orderbook-\d+",
    "orderbook_snapshot": r"orderbooks_slice|orderbooklv50|depth20|snapshots",
}
# Words about how a file is stored, which say nothing about what is in it.
STORAGE_WORDS: Final = frozenset(
    {
        *("data", "date", "symbol", "copy", "duplicate", "mirror", "checksum"),
        *("zip", "gz", "bz2", "xz", "zst", "tar", "7z"),
        *("csv", "tsv", "txt", "json", "jsonl", "parquet"),
    }
)
# What a path says about the market or the length of the period, and how the key records it.
MARKET_WORDS: Final = {
    "spot": "spot",
    "futures": "futures",
    "perp": "perpetual",
    "perpetual": "perpetual",
    "um": "usdt",
    "usdt": "usdt",
    "cm": "coin",
}
PERIOD_WORDS: Final = {"daily": "day", "monthly": "month", "hourly": "hour"}
WORD = re.compile(r"[^\W_]+")
# An equal key may still be different data if a field is unknown, or if the paths differ in words
# that the key does not record. Such files are kept, never dropped as duplicates.
REQUIRES_AUDIT: Final = "aggregate_partition_unresolved_requires_audit"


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

    @property
    def resolved(self) -> bool:
        """Whether every key field is known, so that an equal key means the same data."""

        values = [getattr(self, name) for name in SEMANTIC_KEY_FIELDS]
        return not any(value.startswith("*") or value.lower() == UNKNOWN_FIELD for value in values)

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
    semantic_units: frozenset[tuple[str, ...]] = frozenset()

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
            semantic_units=frozenset(
                _semantic_unit(row.remote_path, row.identity)
                for row in rows
                if row.identity.resolved
            ),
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

    @property
    def semantic_unit(self) -> tuple[str, ...]:
        """Equal for two files that hold the same data, as far as key and path can tell."""

        return _semantic_unit(self.path, self.identity)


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


def _delivery_code(code: str | None) -> str | None:
    """Return a delivery date as YYMMDD, from that form or from DDMMMYY.

    A YYYYMM month is not a delivery date: 202609 would need a 26th month.
    """

    if code is None:
        return None
    if not code.isdigit():
        month = MONTHS.index(code[-5:-2].upper()) + 1
        code = f"{code[-2:]}{month:02}{code[:-5]:0>2}"
    return code if _valid_date(code, "%y%m%d") else None


def _instrument(match: re.Match[str]) -> tuple[str, str | None, str]:
    """Return the symbol a token names, its delivery date, and the part that is not the symbol."""

    token, code = match.group(0), match.group("delivery")
    if code is None:
        return canonical_symbol(token), None, match.group("perpetual") or ""
    delivery = _delivery_code(code)
    symbol = canonical_symbol(token[: -len(code) - 1])
    return (symbol, None, code) if delivery is None else (symbol + delivery, delivery, "")


def _path_instruments(path: str) -> dict[str, bool]:
    """Map every canonical symbol named in the path to whether it is a dated contract."""

    named = (_instrument(match) for match in SYMBOL_TOKEN.finditer(_normal_path(path)))
    return {symbol: delivery is not None for symbol, delivery, _ in named}


def infer_exchange(source_id: str, metadata: Mapping[str, object], path: str) -> str:
    declared = metadata.get("exchange")
    if isinstance(declared, str) and declared.strip():
        return declared.strip().lower()
    text = " ".join(
        (source_id, str(metadata.get("repo", "")), str(metadata.get("provenance", "")), path)
    ).lower()
    for name in EXCHANGES:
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
            if "coin" in value or "inverse" in value:
                return "coin_perpetual_futures"
            return "usdt_perpetual_futures" if "usdt" in value else "perpetual_futures"
        return value
    text = " ".join(
        (source_id, str(metadata.get("repo", "")), str(metadata.get("provenance", "")), path)
    ).lower()
    coin_margined = COIN_MARGINED.search(_normal_path(text)) is not None
    if coin_margined or any(token in text for token in ("perpetual", "futures", "-perp", "usdt-m")):
        kind = "dated" if any(_path_instruments(path).values()) else "perpetual"
        return f"{'coin' if coin_margined else 'usdt'}_{kind}_futures"
    if "spot" in text:
        return "spot"
    return "unknown"


def infer_symbol(source_id: str, path: str) -> tuple[str, str]:
    """Read the symbol from the path; a path that names several or none stays unknown."""

    normalized_path = _normal_path(path)
    parts = PurePosixPath(normalized_path).parts
    if source_id.startswith("hyperliquid_"):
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
    symbols = set(_path_instruments(normalized_path))
    if not symbols:
        symbols = {
            canonical_symbol(part)
            for part in parts[:-1]
            if re.fullmatch(r"[A-Z0-9_-]*[A-Z][A-Z0-9_-]*", part)
            and part.lower() not in NOT_A_SYMBOL
        }
    if len(symbols) == 1:
        return symbols.pop(), "path"
    return UNKNOWN_SYMBOL, "unknown"


def _valid_date(value: str, pattern: str) -> dt.datetime | None:
    try:
        return dt.datetime.strptime(value, pattern)
    except ValueError:
        return None


def _join_date_directories(text: str) -> str:
    return DATE_DIRECTORIES.sub(
        lambda match: "-".join(part for part in match.groups() if part), text
    )


def infer_period(path: str) -> tuple[str, str]:
    """Return the minute, hour, day, month, or ``start/end`` range that the path names.

    A THHMM time is the start of a file whose length the path does not tell.

    A path whose numbers are not all accounted for, such as ``2026-09-01_002``, may hold only a
    part of its period. It is reported as unknown, like a path without a date.
    """

    unknown = UNKNOWN_PERIOD, "range"
    text = DELIVERY_SUFFIX.sub(
        lambda match: "" if _delivery_code(match.group(1)) else match.group(0),
        _normal_path(path),
    )
    text = _join_date_directories(KNOWN_NUMBER.sub("", text))
    found: dict[str, str] = {}
    for match in DATE_TOKEN.finditer(text):
        digits = "".join(filter(str.isdigit, match.group(0)))
        granularity, pattern, label = PERIOD_FORMATS[len(digits)]
        value = _valid_date(digits, pattern)
        if value is None or UNREAD_TIME.match(text, match.end()):
            return unknown
        found[value.strftime(label)] = granularity
    # 2026-09/trades-2026-09-01.zip names one day: drop a date that only repeats part of another.
    periods = [
        period
        for period in found
        if not any(other != period and other.startswith(period) for other in found)
    ]
    numbers = set(STANDALONE_NUMBER.findall(DATE_TOKEN.sub(" ", text)))
    if PARTITION.search(text) or numbers - {period[:4] for period in periods}:
        return unknown
    if len(periods) == 1:
        return periods[0], found[periods[0]]
    kinds = {found[period] for period in periods}
    if len(periods) == 2 and periods[0] < periods[1] and kinds in ({"day"}, {"month"}):
        return "/".join(periods), "range"
    return unknown


def infer_channel(
    source_id: str, path: str, metadata: Mapping[str, object]
) -> tuple[str, str, str]:
    normalized_path = _normal_path(path)
    lower = normalized_path.lower()
    depth, resolution = "na", "event"
    channel = UNKNOWN_FIELD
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
        channel, depth = "orderbook_delta", UNKNOWN_FIELD
    elif "/snapshots/" in lower or lower.startswith("snapshots/"):
        channel, depth = "orderbook_snapshot", UNKNOWN_FIELD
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
    resolutions = {_resolution(*found) for found in RESOLUTION.findall(normalized_path)}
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
    elif resolutions:
        resolution = resolutions.pop() if len(resolutions) == 1 else UNKNOWN_FIELD
    elif channel in event_channels:
        resolution = "event"
    elif source_id.startswith("kraken_futures_analytics") or re.search(
        r"kline|candle|ohlcv", f"{lower} {channel}"
    ):
        resolution = UNKNOWN_FIELD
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


def _resolution(count: str, unit: str) -> str:
    return count + ("M" if unit in {"M", "mo", "MO"} else unit.lower())


def _unrecorded_words(path: str, identity: SemanticIdentity) -> tuple[str, ...]:
    """Return the words of a path that its semantic key does not record, in their order.

    ``blockTrades`` and ``trades``, ``am`` and ``pm``, or two hash-named shards have one key but
    different words. Everything this function does not recognize counts as such a word.
    """

    def without_symbol(match: re.Match[str]) -> str:
        symbol, _, rest = _instrument(match)
        return f" {rest} " if symbol == identity.symbol else match.group(0)

    text = SYMBOL_TOKEN.sub(without_symbol, _normal_path(path))
    for part in sorted(set(PurePosixPath(_normal_path(path)).parts)):
        if canonical_symbol(part) == identity.symbol:  # a pair such as ETHBTC or PF_XBTUSD
            text = re.sub(rf"(?<![A-Za-z0-9]){re.escape(part)}(?![A-Za-z0-9])", " ", text)
    recorded = {identity.exchange.lower()}
    if infer_period(path)[0] == identity.period:
        text = DATE_TOKEN.sub(" ", _join_date_directories(text))
        recorded.add(identity.period[:4])
    text = RESOLUTION.sub(
        lambda match: (
            " " if _resolution(*match.groups()) == identity.resolution else match.group(0)
        ),
        text,
    )
    name = re.escape(identity.channel.removesuffix("s") or identity.channel)
    spelling = CHANNEL_SPELLING.get(identity.channel, name.replace("_", "[-_]?") + "s?")
    text = re.sub(spelling, " ", text, flags=re.IGNORECASE)

    def is_recorded(word: str) -> bool:
        lower = word.lower()
        return (
            lower in recorded
            or lower in STORAGE_WORDS
            or canonical_symbol(word) == identity.symbol
            or (lower in MARKET_WORDS and MARKET_WORDS[lower] in identity.market)
            or PERIOD_WORDS.get(lower) == identity.period_granularity
        )

    return tuple(word for word in dict.fromkeys(WORD.findall(text)) if not is_recorded(word))


def _semantic_unit(path: str, identity: SemanticIdentity) -> tuple[str, ...]:
    """Return what two files must share, besides being resolved, to hold the same data."""

    return identity.key, identity.period_granularity, *_unrecorded_words(path, identity)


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
    if identity.key in snapshot.semantic_keys:
        if identity.resolved and candidate.semantic_unit in snapshot.semantic_units:
            return 0, ("exact_semantic_coverage_already_present",)
        return 25, (REQUIRES_AUDIT,)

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
        if not viable[0].candidate.identity.resolved:
            for item in group:
                if len(viable) > 1 and item.score > 0 and REQUIRES_AUDIT not in item.reasons:
                    item = replace(item, reasons=(*item.reasons, REQUIRES_AUDIT))
                resolved.append(item)
            continue
        overlap = [item for item in viable if item.candidate.allow_semantic_overlap]
        winners: dict[tuple[str, ...], CandidateDecision] = {}
        for item in viable:
            if not item.candidate.allow_semantic_overlap:
                winners.setdefault(item.candidate.semantic_unit, item)
        kept = {id(item) for item in (*overlap, *winners.values())}
        for item in group:
            accepted = id(item) in kept
            reasons = item.reasons
            if item.score > 0 and not accepted:
                reasons += ("batch_semantic_duplicate_excluded",)
            elif accepted and len(winners) > 1 and REQUIRES_AUDIT not in reasons:
                reasons += (REQUIRES_AUDIT,)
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
    deterministic source/revision/path tie rule. A file is excluded as a semantic duplicate only
    when every key field is known and its path has no word, such as a side or a shard name, that
    the key does not record and the other path lacks. Otherwise it is kept and marked as requiring
    an audit.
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
