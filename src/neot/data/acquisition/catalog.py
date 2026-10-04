from __future__ import annotations

import datetime as dt
import hashlib
import json
import re
import threading
from collections.abc import Callable, Mapping
from dataclasses import asdict, dataclass
from pathlib import Path, PurePosixPath

from neot.storage.durable_writer import atomic_write_json

CATALOG_SCHEMA = "neot_acquisition_catalog/v1"
_DATE_PATTERNS = (
    re.compile(r"(?<!\d)(20\d{2})[-_](\d{2})[-_](\d{2})(?!\d)"),
    re.compile(r"(?<!\d)(20\d{2})(\d{2})(\d{2})(?!\d)"),
)
_HEX_32 = re.compile(r"^[0-9a-fA-F]{32}$")
_HEX_64 = re.compile(r"^[0-9a-fA-F]{64}$")


class CatalogIntegrityError(RuntimeError):
    """Raised when catalog state conflicts with an immutable artifact identity."""


class SealedRangeViolation(CatalogIntegrityError):
    """Raised before an artifact can touch a protected date range."""


def utc_now() -> dt.datetime:
    return dt.datetime.now(dt.UTC)


def safe_relative_path(value: str) -> Path:
    normalized = value.replace("\\", "/")
    pure = PurePosixPath(normalized)
    if pure.is_absolute() or not pure.parts or ".." in pure.parts:
        raise ValueError(f"unsafe relative path: {value!r}")
    if any(part in {"", "."} for part in pure.parts):
        raise ValueError(f"non-canonical relative path: {value!r}")
    return Path(*pure.parts)


def dates_in_text(value: str) -> tuple[dt.date, ...]:
    found: set[dt.date] = set()
    for pattern in _DATE_PATTERNS:
        for year, month, day in pattern.findall(value):
            try:
                found.add(dt.date(int(year), int(month), int(day)))
            except ValueError:
                continue
    return tuple(sorted(found))


def _validate_optional_hex(value: str | None, pattern: re.Pattern[str], name: str) -> None:
    if value is not None and not pattern.fullmatch(value):
        raise ValueError(f"{name} must be hexadecimal with length {pattern.pattern[-4:-1]}")


@dataclass(frozen=True, slots=True)
class SealedRange:
    name: str
    start_inclusive: dt.date
    end_exclusive: dt.date

    def __post_init__(self) -> None:
        if not self.name.strip():
            raise ValueError("sealed range name cannot be empty")
        if self.start_inclusive >= self.end_exclusive:
            raise ValueError("sealed range must be non-empty")

    def overlaps(self, start: dt.date, end: dt.date) -> bool:
        return start < self.end_exclusive and self.start_inclusive < end


@dataclass(frozen=True, slots=True)
class ArtifactDescriptor:
    source_id: str
    revision: str
    remote_path: str
    url: str
    expected_bytes: int | None = None
    expected_sha256: str | None = None
    expected_md5: str | None = None
    expected_etag: str | None = None
    period_start: dt.date | None = None
    period_end_exclusive: dt.date | None = None
    license_id: str | None = None

    def __post_init__(self) -> None:
        if not self.source_id.strip() or not self.revision.strip():
            raise ValueError("source_id and revision must be non-empty")
        safe_relative_path(self.remote_path)
        if not self.url.startswith(("http://", "https://")):
            raise ValueError("url must use http or https")
        if self.expected_bytes is not None and self.expected_bytes < 0:
            raise ValueError("expected_bytes cannot be negative")
        _validate_optional_hex(self.expected_sha256, _HEX_64, "expected_sha256")
        _validate_optional_hex(self.expected_md5, _HEX_32, "expected_md5")
        if (self.period_start is None) != (self.period_end_exclusive is None):
            raise ValueError("period_start and period_end_exclusive must be supplied together")
        if (
            self.period_start is not None
            and self.period_end_exclusive is not None
            and self.period_start >= self.period_end_exclusive
        ):
            raise ValueError("artifact period must be non-empty")

    @property
    def identity(self) -> str:
        remote_path = self.remote_path.replace("\\", "/")
        return f"{self.source_id}@{self.revision}:{remote_path}"


class SealedRangeGuard:
    def __init__(
        self,
        ranges: tuple[SealedRange, ...] = (),
        *,
        require_resolved_period: bool = True,
    ) -> None:
        self._ranges = ranges
        self._require_resolved_period = require_resolved_period

    @property
    def ranges(self) -> tuple[SealedRange, ...]:
        return self._ranges

    def matching(self, artifact: ArtifactDescriptor) -> tuple[str, ...]:
        intervals: list[tuple[dt.date, dt.date]] = []
        if artifact.period_start is not None and artifact.period_end_exclusive is not None:
            intervals.append((artifact.period_start, artifact.period_end_exclusive))
        intervals.extend(
            (day, day + dt.timedelta(days=1)) for day in dates_in_text(artifact.remote_path)
        )
        if self._ranges and not intervals and self._require_resolved_period:
            raise SealedRangeViolation(
                f"cannot prove artifact is outside sealed ranges: {artifact.identity}"
            )
        return tuple(
            sorted(
                {
                    protected.name
                    for start, end in intervals
                    for protected in self._ranges
                    if protected.overlaps(start, end)
                }
            )
        )

    def ensure_allowed(self, artifact: ArtifactDescriptor) -> None:
        matches = self.matching(artifact)
        if matches:
            raise SealedRangeViolation(
                f"artifact overlaps sealed range(s) {', '.join(matches)}: {artifact.identity}"
            )


@dataclass(frozen=True, slots=True)
class CatalogEntry:
    source_id: str
    revision: str
    remote_path: str
    sha256: str
    bytes: int
    object_key: str
    quality_key: str
    audit_receipt_key: str
    etag: str | None = None

    def __post_init__(self) -> None:
        safe_relative_path(self.remote_path)
        if not _HEX_64.fullmatch(self.sha256):
            raise ValueError("catalog sha256 must be 64 hexadecimal characters")
        if self.bytes < 0:
            raise ValueError("catalog bytes cannot be negative")

    @property
    def identity(self) -> str:
        remote_path = self.remote_path.replace("\\", "/")
        return f"{self.source_id}@{self.revision}:{remote_path}"


class AtomicCatalog:
    """Small deterministic catalog rebuilt from immutable promotion receipts if needed."""

    def __init__(
        self,
        path: Path,
        *,
        clock: Callable[[], dt.datetime] = utc_now,
    ) -> None:
        self.path = path
        self._clock = clock
        self._lock = threading.Lock()

    def _empty(self) -> dict[str, object]:
        return {"schema": CATALOG_SCHEMA, "generation": 0, "updated_at": None, "entries": {}}

    def load(self) -> dict[str, object]:
        if not self.path.exists():
            return self._empty()
        value = json.loads(self.path.read_text(encoding="utf-8"))
        if not isinstance(value, dict) or value.get("schema") != CATALOG_SCHEMA:
            raise CatalogIntegrityError("unsupported or malformed acquisition catalog")
        if not isinstance(value.get("entries"), dict):
            raise CatalogIntegrityError("catalog entries must be an object")
        return value

    def record(self, entry: CatalogEntry) -> bool:
        with self._lock:
            catalog = self.load()
            raw_entries = catalog["entries"]
            assert isinstance(raw_entries, dict)
            existing = raw_entries.get(entry.identity)
            payload = asdict(entry)
            if existing is not None:
                if existing != payload:
                    raise CatalogIntegrityError(
                        f"catalog identity already points to different content: {entry.identity}"
                    )
                return False
            raw_entries[entry.identity] = payload
            generation = catalog.get("generation")
            if not isinstance(generation, int) or generation < 0:
                raise CatalogIntegrityError("catalog generation must be a non-negative integer")
            catalog["generation"] = generation + 1
            now = self._clock()
            if now.tzinfo is None:
                raise ValueError("catalog clock must return a timezone-aware datetime")
            catalog["updated_at"] = now.astimezone(dt.UTC).isoformat()
            catalog["entries"] = dict(sorted(raw_entries.items()))
            atomic_write_json(self.path, catalog, pretty=True)
            return True

    def rebuild(self, entries: Mapping[str, CatalogEntry]) -> None:
        ordered = {key: asdict(entries[key]) for key in sorted(entries)}
        now = self._clock()
        if now.tzinfo is None:
            raise ValueError("catalog clock must return a timezone-aware datetime")
        payload = {
            "schema": CATALOG_SCHEMA,
            "generation": len(ordered),
            "updated_at": now.astimezone(dt.UTC).isoformat(),
            "entries": ordered,
        }
        with self._lock:
            atomic_write_json(self.path, payload, pretty=True)


def receipt_key(kind: str, artifact: ArtifactDescriptor) -> str:
    if not kind.strip():
        raise ValueError("receipt kind cannot be empty")
    identity = artifact.identity.encode("utf-8")
    digest = hashlib.sha256(identity).hexdigest()[:24]
    return f"receipts/{kind}/{artifact.source_id}/{digest}.json"
