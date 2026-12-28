from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import re
import threading
from collections.abc import Callable, Iterator, Mapping
from contextlib import AbstractContextManager
from dataclasses import asdict, dataclass, replace
from pathlib import Path
from urllib.parse import unquote, unquote_plus, urlsplit

from neot.data.path_safety import portable_relative_key
from neot.storage.durable_writer import atomic_write_json, utc_now

CATALOG_SCHEMA = "neot_acquisition_catalog/v2"
# Weakest first: what the catalogued bytes were compared with before promotion.
VERIFICATION_LEVELS = ("none", "md5", "sha256")
# A day or a month with one consistent separator; a compact day may carry a time of day.
_DATE_TOKEN = re.compile(r"(?<!\d)(20\d{2})([-_./]?)(\d{2})(?:\2(\d{2})(?:\d{4}|\d{6})?)?(?!\d)")
_BARE_YEAR = re.compile(r"(?<!\d)20\d{2}(?!\d)")
_DIGITS_BEFORE = re.compile(r"\d[-_.]*(?:to[-_.]*)?$", re.IGNORECASE)
_DIGITS_AFTER = re.compile(r"[-_.]*(?:to[-_.]*)?\d", re.IGNORECASE)
_HEX_32 = re.compile(r"^[0-9a-fA-F]{32}$")
_HEX_64 = re.compile(r"^[0-9a-fA-F]{64}$")

_PROCESS_LOCKS: dict[str, AbstractContextManager[object]] = {}
_PROCESS_LOCKS_GUARD = threading.Lock()


class CatalogIntegrityError(RuntimeError):
    """Raised when catalog state conflicts with an immutable artifact identity."""


class SealedRangeViolation(CatalogIntegrityError):
    """Raised before an artifact can touch a protected date range."""


def safe_relative_path(value: str) -> Path:
    try:
        return Path(portable_relative_key(value))
    except ValueError as exc:
        raise ValueError(f"unsafe relative path: {exc}") from exc


@dataclass(frozen=True, slots=True)
class _Period:
    start: dt.date
    end_exclusive: dt.date

    @property
    def is_day(self) -> bool:
        return self.end_exclusive - self.start == dt.timedelta(days=1)

    def contains(self, other: _Period) -> bool:
        return self.start <= other.start and other.end_exclusive <= self.end_exclusive


def _span(periods: list[_Period]) -> _Period | None:
    if not periods:
        return None
    return _Period(
        min(period.start for period in periods),
        max(period.end_exclusive for period in periods),
    )


def _dated_tokens(value: str) -> Iterator[tuple[re.Match[str], _Period]]:
    for match in _DATE_TOKEN.finditer(value):
        year, month, day = int(match[1]), int(match[3]), match[4]
        if not 1 <= month <= 12:
            continue
        first = dt.date(year, month, 1)
        following = dt.date(year + month // 12, month % 12 + 1, 1)
        if day is not None and 1 <= int(day) <= (following - first).days:
            start = first.replace(day=int(day))
            yield match, _Period(start, start + dt.timedelta(days=1))
        else:
            yield match, _Period(first, following)


def dates_in_text(value: str) -> tuple[dt.date, ...]:
    return tuple(sorted({period.start for _, period in _dated_tokens(value) if period.is_day}))


@dataclass(frozen=True, slots=True)
class _NamedPeriod:
    """Dates read from one path; ``exact_day`` means its file name states one day only."""

    span: _Period | None
    exact_day: bool
    ambiguous: bool


def _period_in_path(value: str, declared: _Period | None) -> _NamedPeriod:
    name_start = value.rfind("/") + 1
    in_name: list[_Period] = []
    in_directories: dict[int, list[_Period]] = {}
    remainder = value
    adjacent_digits = False
    for match, period in _dated_tokens(value):
        if match.end() <= name_start:
            in_directories.setdefault(value.rfind("/", 0, match.start()), []).append(period)
            continue
        in_name.append(period)
        remainder = remainder.replace(match[0], " ")
        before, after = value[name_start : match.start()], value[match.end() :]
        adjacent_digits |= bool(_DIGITS_BEFORE.search(before) or _DIGITS_AFTER.match(after))
    # A directory that contains the more precise period is a partition, not a second date.
    anchor = _span(in_name) or declared
    directories = [span for periods in in_directories.values() if (span := _span(periods))]
    outside = [period for period in directories if anchor is None or not period.contains(anchor)]
    span = _span(in_name + outside)
    leftover_year = _BARE_YEAR.search(remainder[remainder.rfind("/") + 1 :]) is not None
    return _NamedPeriod(
        span=span,
        exact_day=bool(in_name)
        and span is not None
        and span.is_day
        and not leftover_year
        and not adjacent_digits,
        ambiguous=leftover_year or adjacent_digits,
    )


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
        # "@" and ":" delimit the identity, so neither may be ambiguous inside it.
        if "@" in self.source_id:
            raise ValueError("source_id cannot contain '@'")
        for value in (self.source_id, self.revision):
            if safe_relative_path(value).as_posix() != value:
                raise ValueError("source_id and revision must use '/' as the separator")
        safe_relative_path(self.remote_path)
        if not self.url.startswith(("http://", "https://")) or not urlsplit(self.url).hostname:
            raise ValueError("url must use http or https and name a host")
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
    """Refuse artifacts whose declared or named dates can touch a protected range.

    Every date in a path is read, a month counts as the whole month, and several dates count
    as the span between them; a directory whose dates contain the period of the file is only a
    partition. The URL is read the same way. Names are a cross-check: a period that a file
    name does not state as one plain day must be declared, and the declaration is trusted
    unless a name contradicts it.
    """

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
        if not self._ranges:
            return ()
        declared = (
            None
            if artifact.period_start is None or artifact.period_end_exclusive is None
            else _Period(artifact.period_start, artifact.period_end_exclusive)
        )
        url = urlsplit(artifact.url)
        path = _period_in_path(artifact.remote_path.replace("\\", "/"), declared)
        url_path = _period_in_path(unquote(url.path), declared)
        query = _span([period for _, period in _dated_tokens(unquote_plus(url.query))])
        matches = {
            protected.name
            for period in (declared, path.span, url_path.span, query)
            for protected in self._ranges
            if period is not None and protected.overlaps(period.start, period.end_exclusive)
        }
        exact_day = path.exact_day and url_path.span in {None, path.span}
        resolved = declared is not None or (exact_day and not url_path.ambiguous)
        if not matches and not resolved and self._require_resolved_period:
            raise SealedRangeViolation(
                f"cannot prove artifact is outside sealed ranges: {artifact.identity}; "
                "declare period_start and period_end_exclusive"
            )
        return tuple(sorted(matches))

    def ensure_allowed(self, artifact: ArtifactDescriptor) -> None:
        matches = self.matching(artifact)
        if matches:
            raise SealedRangeViolation(
                f"artifact overlaps sealed range(s) {', '.join(matches)}: {artifact.identity}"
            )


@dataclass(frozen=True, slots=True)
class CatalogEntry:
    """One catalogued artifact; ``quality_key`` exists only for hash-verified content."""

    source_id: str
    revision: str
    remote_path: str
    sha256: str
    bytes: int
    object_key: str
    quality_key: str | None
    audit_receipt_key: str
    etag: str | None = None
    unverified_key: str | None = None
    verification: str = "none"

    def __post_init__(self) -> None:
        safe_relative_path(self.remote_path)
        if not _HEX_64.fullmatch(self.sha256):
            raise ValueError("catalog sha256 must be 64 hexadecimal characters")
        if self.bytes < 0:
            raise ValueError("catalog bytes cannot be negative")
        if self.verification not in VERIFICATION_LEVELS:
            raise ValueError("catalog verification level is unknown")
        if (self.quality_key is None) == (self.unverified_key is None):
            raise ValueError("catalog entry needs either a quality key or an unverified key")
        if (self.quality_key is None) != (self.verification == "none"):
            raise ValueError("a quality key requires content verified by a declared hash")

    @property
    def identity(self) -> str:
        remote_path = self.remote_path.replace("\\", "/")
        return f"{self.source_id}@{self.revision}:{remote_path}"

    @property
    def logical_key(self) -> str:
        key = self.quality_key or self.unverified_key
        assert key is not None
        return key


def read_json_object(path: Path) -> dict[str, object] | None:
    """Return a stored JSON object, None when absent, ValueError when unreadable."""

    if not path.exists():
        return None
    value = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(value, dict):
        raise ValueError(f"{path.name} must contain a JSON object")
    return value


def _process_lock(path: Path) -> AbstractContextManager[object]:
    """Return the re-entrant lock shared by every user of one file in this process.

    Only the existing parent is resolved. The file itself is replaced while the lock is in
    use, and resolving a path that changes underneath is not stable on Windows.
    """

    path.parent.mkdir(parents=True, exist_ok=True)
    key = os.path.normcase(path.parent.resolve(strict=True) / path.name)
    with _PROCESS_LOCKS_GUARD:
        return _PROCESS_LOCKS.setdefault(key, threading.RLock())


def _merge(existing: CatalogEntry, entry: CatalogEntry) -> CatalogEntry:
    """Keep recorded facts, accept newly declared ones, refuse different content."""

    if (existing.sha256, existing.bytes) != (entry.sha256, entry.bytes):
        raise CatalogIntegrityError(
            f"catalog identity already points to different content: {entry.identity}"
        )
    levels = VERIFICATION_LEVELS.index
    stronger = entry if levels(entry.verification) > levels(existing.verification) else existing
    return replace(stronger, etag=existing.etag or entry.etag)


class AtomicCatalog:
    """Small deterministic JSON catalog, replaced atomically on every change.

    All instances that name the same file share one lock inside a process. Processes are not
    coordinated: a reader always sees a complete file, but of two concurrent writers the
    later replace wins and the other update is lost.
    """

    def __init__(
        self,
        path: Path,
        *,
        clock: Callable[[], dt.datetime] = utc_now,
    ) -> None:
        self.path = path
        self._clock = clock

    def locked(self) -> AbstractContextManager[object]:
        """Return the re-entrant process-wide lock of this catalog file."""

        return _process_lock(self.path)

    def _empty(self) -> dict[str, object]:
        return {"schema": CATALOG_SCHEMA, "generation": 0, "updated_at": None, "entries": {}}

    def load(self) -> dict[str, object]:
        if not self.path.exists():
            return self._empty()
        with self.locked():
            try:
                value = read_json_object(self.path)
            except (OSError, ValueError) as exc:
                raise CatalogIntegrityError(f"acquisition catalog cannot be read: {exc}") from exc
        if value is None:
            return self._empty()
        if value.get("schema") != CATALOG_SCHEMA:
            raise CatalogIntegrityError("unsupported or malformed acquisition catalog")
        if not isinstance(value.get("entries"), dict):
            raise CatalogIntegrityError("catalog entries must be an object")
        return value

    def _write(self, generation: int, entries: Mapping[str, object]) -> None:
        now = self._clock()
        if now.tzinfo is None:
            raise ValueError("catalog clock must return a timezone-aware datetime")
        payload = {
            "schema": CATALOG_SCHEMA,
            "generation": generation,
            "updated_at": now.astimezone(dt.UTC).isoformat(),
            "entries": dict(sorted(entries.items())),
        }
        try:
            atomic_write_json(self.path, payload, pretty=True)
        except OSError as exc:
            raise CatalogIntegrityError(f"acquisition catalog cannot be written: {exc}") from exc

    def resolve(self, entry: CatalogEntry) -> CatalogEntry:
        """Return what recording ``entry`` would store, or raise if its content conflicts."""

        entries = self.load()["entries"]
        assert isinstance(entries, dict)
        raw = entries.get(entry.identity)
        if raw is None:
            return entry
        try:
            existing = CatalogEntry(**raw)
        except (TypeError, ValueError) as exc:
            raise CatalogIntegrityError(f"malformed catalog entry: {entry.identity}") from exc
        return _merge(existing, entry)

    def record(self, entry: CatalogEntry) -> bool:
        """Store the entry; identical bytes may add metadata, different bytes are refused."""

        with self.locked():
            payload = asdict(self.resolve(entry))
            catalog = self.load()
            entries = catalog["entries"]
            assert isinstance(entries, dict)
            if entries.get(entry.identity) == payload:
                return False
            generation = catalog.get("generation")
            if not isinstance(generation, int) or generation < 0:
                raise CatalogIntegrityError("catalog generation must be a non-negative integer")
            self._write(generation + 1, {**entries, entry.identity: payload})
            return True

    def rebuild(self, entries: Mapping[str, CatalogEntry]) -> None:
        """Replace the whole catalog with entries supplied by the caller."""

        with self.locked():
            self._write(len(entries), {key: asdict(entry) for key, entry in entries.items()})


def identity_digest(artifact: ArtifactDescriptor) -> str:
    return hashlib.sha256(artifact.identity.encode("utf-8")).hexdigest()[:24]


def receipt_key(kind: str, artifact: ArtifactDescriptor, root: str = "receipts") -> str:
    if not kind.strip():
        raise ValueError("receipt kind cannot be empty")
    return f"{root}/{kind}/{artifact.source_id}/{identity_digest(artifact)}.json"
