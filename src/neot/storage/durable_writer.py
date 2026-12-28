from __future__ import annotations

import datetime as dt
import json
import math
import numbers
import os
import queue
import re
import sqlite3
import threading
import time
import uuid
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Protocol

from neot.storage.atomic import (
    StorageError,
    StorageReplaceError,
    fsync_directory,
    replace_file,
)
from neot.storage.raw_archive import ArchiveHealth, RawArchive, RawArchiveConfig


class StorageClosedError(StorageError):
    """Raised when a producer writes after shutdown."""


class StorageFailure(StorageError):
    """Raised when the writer has already entered a fatal state."""


class StorageBackpressureError(StorageError):
    """Raised when a critical record cannot enter the bounded queue."""


class StorageRecordError(StorageError):
    """Raised when a critical record cannot be represented as strict JSON."""


class StorageIntegrityError(StorageError):
    """Raised when durable state conflicts with an already committed identity."""


class Clock(Protocol):
    def utcnow(self) -> dt.datetime: ...

    def monotonic(self) -> float: ...


def utc_now() -> dt.datetime:
    return dt.datetime.now(dt.UTC)


class SystemClock:
    def utcnow(self) -> dt.datetime:
        return utc_now()

    def monotonic(self) -> float:
        return time.monotonic()


def utc_now_iso(clock: Clock | None = None) -> str:
    value = (clock or SystemClock()).utcnow()
    if value.tzinfo is None:
        raise ValueError("clock.utcnow() must return a timezone-aware datetime")
    return value.astimezone(dt.UTC).isoformat(timespec="milliseconds")


def sanitize_json_value(value: object) -> tuple[object, int]:
    """Return a deep JSON-safe copy and count replaced non-finite numbers.

    Unsupported values and non-string mapping keys are rejected instead of being
    stringified implicitly. This keeps persisted diagnostics machine-readable and
    prevents object representations from leaking private process state.
    """

    if value is None or isinstance(value, (str, bool)):
        return value, 0
    if isinstance(value, numbers.Integral):
        return int(value), 0
    if isinstance(value, numbers.Real):
        scalar = float(value)
        return (scalar, 0) if math.isfinite(scalar) else (None, 1)
    if isinstance(value, Mapping):
        mapping_result: dict[str, object] = {}
        count = 0
        for key, item in value.items():
            if not isinstance(key, str):
                raise TypeError("JSON object keys must be strings")
            clean, found = sanitize_json_value(item)
            mapping_result[key] = clean
            count += found
        return mapping_result, count
    if isinstance(value, (list, tuple)):
        sequence_result: list[object] = []
        count = 0
        for item in value:
            clean, found = sanitize_json_value(item)
            sequence_result.append(clean)
            count += found
        return sequence_result, count
    raise TypeError(f"unsupported JSON value type: {type(value).__name__}")


def _strict_json_text(value: object, *, pretty: bool = False) -> tuple[str, int]:
    clean, sanitized = sanitize_json_value(value)
    text = json.dumps(
        clean,
        ensure_ascii=False,
        allow_nan=False,
        indent=2 if pretty else None,
        separators=None if pretty else (",", ":"),
        sort_keys=True,
    )
    return text, sanitized


def atomic_write_json(path: Path, payload: object, *, pretty: bool = False) -> int:
    """Write strict JSON through a unique temporary file and atomic replace.

    A reader that keeps *path* open on Windows delays the replace for about 1.5 seconds at most;
    then ``StorageReplaceError`` is raised and the previous content stays in place.
    """

    text, sanitized = _strict_json_text(payload, pretty=pretty)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
    try:
        with temporary.open("x", encoding="utf-8", newline="\n") as stream:
            stream.write(text)
            stream.flush()
            os.fsync(stream.fileno())
        replace_file(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)
    return sanitized


# Only "trades" has a fixed record shape: its records also go to the ledger and need every field in
# TradeLedger.REQUIRED_FIELDS. The other names are conventions.
DEFAULT_CHANNELS = (
    "events",
    "decisions",
    "orders",
    "fills",
    "trades",
    "market_raw",
    "health",
)

# Written without separators: "apikey" stands for api_key, apiKey, API-KEY, and apikey.
_CREDENTIAL_NAMES = frozenset(
    {
        *("accesskey", "apikey", "listenkey", "privatekey", "privkey", "secretkey"),
        *("apisecret", "credential", "mnemonic", "secret", "seedphrase"),
        *("passphrase", "passwd", "password", "pwd"),
        *("authorization", "bearer", "cookie", "jwt", "signature"),
        *("accesstoken", "apitoken", "authtoken", "bearertoken", "bottoken", "idtoken"),
        *("oauthtoken", "refreshtoken", "securitytoken", "sessiontoken"),
    }
)
_NAME_VERSION = re.compile(r"[\W_]*[vV]?[0-9]+$")
_NAME_WORD = re.compile(r"[A-Z]+(?![a-z])|[A-Z]?[a-z]+|[0-9]+")


def _is_credential_name(name: str) -> bool:
    """Return whether a key name ends with a credential name.

    The name is split into words at punctuation and at capital letters. A trailing number or
    version and a plural ``s`` are ignored. The last words, joined, must equal one of
    ``_CREDENTIAL_NAMES``, so ``apiKey``, ``X-MBX-APIKEY`` and ``binance_api_key_2`` match, while
    ``secretariat`` and ``signature_valid`` do not. A bare ``token`` matches only as the whole
    name, because ``quote_token`` and ``next_page_token`` are ordinary data.
    """

    words = [word.lower() for word in _NAME_WORD.findall(_NAME_VERSION.sub("", name))]
    if "".join(words) in {"token", "tokens"}:
        return True
    endings = ("".join(words[index:]) for index in range(len(words)))
    return any(
        ending in _CREDENTIAL_NAMES or ending.removesuffix("s") in _CREDENTIAL_NAMES
        for ending in endings
    )


def _find_secret_field(value: object, prefix: str = "") -> str | None:
    """Return the first credential-like key in nested mappings and sequences.

    This is a best-effort check of key names: a credential stored under another name, or inside
    a string value, is not detected.
    """

    if isinstance(value, Mapping):
        for key, item in value.items():
            path = f"{prefix}.{key}" if prefix else str(key)
            if _is_credential_name(str(key)):
                return path
            nested = _find_secret_field(item, path)
            if nested is not None:
                return nested
    elif isinstance(value, (list, tuple)):
        for index, item in enumerate(value):
            nested = _find_secret_field(item, f"{prefix}[{index}]")
            if nested is not None:
                return nested
    return None


def _reject_secret_fields(value: object) -> None:
    """Refuse the whole value; removing the field instead would hide the leak at its source."""

    secret_path = _find_secret_field(value)
    if secret_path is not None:
        raise StorageIntegrityError(f"credential-like field is not persistable: {secret_path}")


@dataclass(frozen=True, slots=True)
class StorageConfig:
    channels: tuple[str, ...] = DEFAULT_CHANNELS
    queue_capacity: int = 250_000
    flush_interval_seconds: float = 2.0
    enqueue_timeout_seconds: float = 5.0
    close_timeout_seconds: float = 30.0
    archive: RawArchiveConfig = field(default_factory=RawArchiveConfig)

    def __post_init__(self) -> None:
        if not self.channels or len(set(self.channels)) != len(self.channels):
            raise ValueError("channels must be non-empty and unique")
        if self.queue_capacity <= 0:
            raise ValueError("queue_capacity must be positive")
        if self.flush_interval_seconds <= 0:
            raise ValueError("flush_interval_seconds must be positive")
        if self.enqueue_timeout_seconds < 0:
            raise ValueError("enqueue_timeout_seconds cannot be negative")
        if self.close_timeout_seconds <= 0:
            raise ValueError("close_timeout_seconds must be positive")


@dataclass(frozen=True, slots=True)
class _QueuedRecord:
    channel: str
    payload: dict[str, object]
    serialized: str


class TradeLedger:
    """SQLite ledger with idempotent retries and conflict detection."""

    REQUIRED_FIELDS = (
        "trade_id",
        "agent_id",
        "symbol",
        "side",
        "opened_ts_ms",
        "closed_ts_ms",
        "entry_price",
        "exit_price",
        "quantity",
        "leverage",
        "margin",
        "gross_pnl",
        "net_pnl",
        "fees",
        "funding_pnl",
        "max_favorable_pct",
        "max_adverse_pct",
        "hold_seconds",
        "exit_reason",
    )

    @staticmethod
    def initialize(path: Path) -> None:
        with sqlite3.connect(path) as connection:
            connection.execute("PRAGMA journal_mode=WAL")
            connection.execute("PRAGMA synchronous=FULL")
            connection.execute(
                """CREATE TABLE IF NOT EXISTS closed_trades(
                trade_id TEXT PRIMARY KEY, agent_id TEXT, symbol TEXT, side TEXT,
                opened_ts_ms INTEGER, closed_ts_ms INTEGER, entry_price REAL,
                exit_price REAL, quantity REAL, leverage REAL, margin REAL,
                gross_pnl REAL, net_pnl REAL, fees REAL, funding_pnl REAL,
                max_favorable_pct REAL, max_adverse_pct REAL, hold_seconds REAL,
                exit_reason TEXT, payload_json TEXT NOT NULL)"""
            )
            connection.commit()

    @classmethod
    def insert(cls, connection: sqlite3.Connection, payload: Mapping[str, object]) -> None:
        missing = [name for name in cls.REQUIRED_FIELDS if name not in payload]
        if missing:
            raise StorageIntegrityError(f"trade payload missing fields: {', '.join(missing)}")
        canonical_payload = {key: value for key, value in payload.items() if key != "logged_utc"}
        payload_json, _ = _strict_json_text(canonical_payload)
        trade_id = str(payload["trade_id"])
        existing = connection.execute(
            "SELECT payload_json FROM closed_trades WHERE trade_id = ?", (trade_id,)
        ).fetchone()
        if existing is not None:
            if existing[0] != payload_json:
                raise StorageIntegrityError(f"conflicting payload for trade_id {trade_id!r}")
            return
        connection.execute(
            """INSERT INTO closed_trades VALUES
            (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (*tuple(payload[name] for name in cls.REQUIRED_FIELDS), payload_json),
        )


class DurableWriter:
    """Bounded single-writer journal with atomic metadata and a trade ledger.

    ``emit`` returns True once a record is accepted. ``written`` counts a record only after the
    archive was synced and the ledger committed, so it trails the queue by up to one flush.
    Every other accepted record ends up in ``dropped_records``, together with the records refused
    because the queue was full, and a session that lost one never ends as ``completed``. When a
    flush fails, its whole batch counts as dropped, although some of it may be on disk.
    """

    _SAFE_REPORT_NAME = re.compile(r"^[A-Za-z0-9_.-]+\.json$")
    _IDENTITY_FIELDS = ("schema", "created_utc", "session_name")

    def __init__(
        self,
        session_dir: Path,
        *,
        config: StorageConfig,
        clock: Clock,
    ) -> None:
        self.session_dir = session_dir
        self.config = config
        self.clock = clock
        self.queue: queue.Queue[_QueuedRecord] = queue.Queue(maxsize=config.queue_capacity)
        self.stop_event = threading.Event()
        self.thread = threading.Thread(target=self._run, name="neot-durable-writer", daemon=True)
        self.archive = RawArchive(session_dir / "logs", config.channels, config.archive)
        self._state_lock = threading.Lock()
        self._producers_idle = threading.Condition(self._state_lock)
        self._file_lock = threading.Lock()
        self._close_lock = threading.RLock()
        self._manifest: dict[str, object] = {}
        self._fatal: str | None = None
        self._accepted = 0
        self._refused = 0
        self._active_producers = 0
        self._writer_done = False
        self._closing = False
        self._closed = False
        self._final_status: str | None = None
        self._last_record_error: str | None = None
        self._last_flush = clock.monotonic()
        self._last_flush_utc = utc_now_iso(clock)
        self._last_write_utc: str | None = None
        self.written = 0
        self.bytes_written = 0
        # Records appended since the last flush, their size, and the time of the last one.
        self._unconfirmed: tuple[int, int, str | None] = (0, 0, None)
        self.sanitized_nonfinite = 0
        self.rejected_records = 0

    @classmethod
    def create(
        cls,
        root: Path,
        *,
        application_config: Mapping[str, object],
        storage_config: StorageConfig | None = None,
        clock: Clock | None = None,
        session_name: str | None = None,
    ) -> DurableWriter:
        chosen_clock = clock or SystemClock()
        chosen_config = storage_config or StorageConfig()
        _reject_secret_fields(application_config)
        root.mkdir(parents=True, exist_ok=True)
        session = cls._allocate_session(root, chosen_clock, session_name)
        for name in ("logs", "checkpoints", "reports", "tmp"):
            (session / name).mkdir()
        fsync_directory(root)
        sanitized = atomic_write_json(
            session / "config.json", dict(application_config), pretty=True
        )
        manifest: dict[str, object] = {
            "schema": "neot_durable_session/v1",
            "created_utc": utc_now_iso(chosen_clock),
            "status": "starting",
            "session_name": session.name,
            "safety": "storage_only_no_credentials",
            "sanitized_nonfinite": sanitized,
        }
        atomic_write_json(session / "manifest.json", manifest, pretty=True)
        TradeLedger.initialize(session / "ledger.sqlite3")
        writer = cls(session, config=chosen_config, clock=chosen_clock)
        writer._manifest = manifest
        writer.sanitized_nonfinite = sanitized
        writer.thread.start()
        return writer

    @staticmethod
    def _allocate_session(root: Path, clock: Clock, requested: str | None) -> Path:
        if requested is not None:
            if not re.fullmatch(r"[A-Za-z0-9_.-]+", requested):
                raise ValueError("session_name contains unsafe characters")
            candidate = root / requested
            candidate.mkdir(exist_ok=False)
            return candidate
        stamp = clock.utcnow().astimezone(dt.UTC).strftime("%Y-%m-%d_%H-%M-%S_%f")
        for suffix in range(1000):
            name = f"session_{stamp}" if suffix == 0 else f"session_{stamp}_{suffix:03d}"
            candidate = root / name
            try:
                candidate.mkdir(exist_ok=False)
                return candidate
            except FileExistsError:
                continue
        raise StorageError("could not allocate a unique session directory")

    def _require_open_locked(self) -> None:
        if self._closing:
            raise StorageClosedError("storage is closed")
        if self._fatal is not None:
            raise StorageFailure(self._fatal)

    def _ensure_open(self) -> None:
        with self._state_lock:
            self._require_open_locked()

    def _lost_locked(self) -> int:
        """Count accepted records that a finished writer did not confirm as durable."""

        return self._accepted - self.written if self._writer_done else 0

    @property
    def dropped_records(self) -> int:
        with self._state_lock:
            return self._refused + self._lost_locked()

    def _record_rejection(self, error: Exception) -> None:
        with self._state_lock:
            self.rejected_records += 1
            self._last_record_error = repr(error)

    def _set_fatal(self, error: object) -> None:
        with self._state_lock:
            if self._fatal is None:
                self._fatal = repr(error) if isinstance(error, BaseException) else str(error)

    def emit(
        self,
        channel: str,
        payload: Mapping[str, object],
        *,
        critical: bool = False,
    ) -> bool:
        """Queue one record and return whether it was accepted.

        A record that is not valid JSON or does not fit the queue returns False, or raises when
        it is critical. A record with a credential-like key at any depth is never stored and
        always raises StorageIntegrityError, critical or not; the writer keeps running. Every
        call raises once shutdown has started or the writer has failed.
        """

        self._ensure_open()
        if channel not in self.config.channels:
            raise ValueError(f"unknown log channel {channel!r}")
        try:
            _reject_secret_fields(payload)
            clean, sanitized = sanitize_json_value(
                {**dict(payload), "logged_utc": utc_now_iso(self.clock)}
            )
            if not isinstance(clean, dict):
                raise TypeError("journal record must be a JSON object")
            serialized = json.dumps(
                clean,
                ensure_ascii=False,
                allow_nan=False,
                separators=(",", ":"),
                sort_keys=True,
            )
            serialized.encode("utf-8")
        except (TypeError, ValueError) as error:
            self._record_rejection(error)
            if critical:
                raise StorageRecordError(f"critical record is not valid JSON: {error}") from error
            return False
        item = _QueuedRecord(channel=channel, payload=clean, serialized=serialized)
        with self._state_lock:
            self._require_open_locked()
            self.sanitized_nonfinite += sanitized
            self._accepted += 1
            self._active_producers += 1
        try:
            if critical:
                self.queue.put(item, timeout=self.config.enqueue_timeout_seconds)
            else:
                self.queue.put_nowait(item)
            return True
        except queue.Full as error:
            with self._state_lock:
                self._accepted -= 1
                self._refused += 1
            if critical:
                raise StorageBackpressureError("critical journal queue is full") from error
            return False
        finally:
            with self._producers_idle:
                self._active_producers -= 1
                self._producers_idle.notify_all()

    def save_checkpoint(self, state: Mapping[str, object]) -> None:
        self._ensure_open()
        _reject_secret_fields(state)
        with self._file_lock:
            sanitized = atomic_write_json(
                self.session_dir / "checkpoints" / "latest.json", dict(state)
            )
        with self._state_lock:
            self.sanitized_nonfinite += sanitized

    def _read_manifest(self) -> tuple[dict[str, object], str | None]:
        """Return the stored manifest, or the last one written here and what was damaged."""

        path = self.session_dir / "manifest.json"
        try:
            current = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(current, dict) and all(
                current.get(key) == self._manifest.get(key) for key in self._IDENTITY_FIELDS
            ):
                return current, None
        except FileNotFoundError:
            return dict(self._manifest), "manifest.json is missing"
        except OSError as error:
            raise StorageError("manifest.json cannot be read") from error
        except ValueError:
            pass
        damaged = path.with_name(f"manifest.damaged-{uuid.uuid4().hex}.json")
        replace_file(path, damaged)
        return (
            dict(self._manifest),
            f"manifest.json was damaged; the damaged file is kept as {damaged.name}",
        )

    def _merge_manifest(self, changes: Mapping[str, object]) -> str | None:
        """Write *changes* and return a description of the damage repaired on the way."""

        _reject_secret_fields(changes)
        clean, sanitized = sanitize_json_value(changes)
        if not isinstance(clean, dict):
            raise TypeError("manifest changes must be a JSON object")
        with self._file_lock:
            current, damage = self._read_manifest()
            current.update(clean)
            if damage is not None:
                self._set_fatal(damage)
                current.update(
                    status="logger_failed", logger_error=self._fatal, manifest_damage=damage
                )
            current["updated_utc"] = utc_now_iso(self.clock)
            atomic_write_json(self.session_dir / "manifest.json", current, pretty=True)
            self._manifest = current
        with self._state_lock:
            self.sanitized_nonfinite += sanitized
        return damage

    def update_manifest(self, **changes: object) -> None:
        """Merge *changes* into the manifest.

        A manifest that is missing, unreadable, or describes another session is a fatal writer
        error. The damaged file is kept aside, the manifest is rebuilt from the last version this
        writer stored, and the call raises.
        """

        damage = self._merge_manifest(changes)
        if damage is not None:
            raise StorageIntegrityError(damage)

    def write_json_report(self, filename: str, payload: Mapping[str, object]) -> bool:
        if not self._SAFE_REPORT_NAME.fullmatch(filename) or Path(filename).name != filename:
            raise ValueError("report filename must be a safe .json basename")
        target = self.session_dir / "reports" / filename
        try:
            _reject_secret_fields(payload)
            with self._file_lock:
                sanitized = atomic_write_json(target, dict(payload), pretty=True)
            with self._state_lock:
                self.sanitized_nonfinite += sanitized
            return True
        except (OSError, TypeError, ValueError) as error:
            self._record_rejection(error)
            return False

    def write_emergency_report(self, **payload: object) -> bool:
        return self.write_json_report(
            "integrity_failure.json",
            {"written_utc": utc_now_iso(self.clock), **payload},
        )

    def _flush(self, connection: sqlite3.Connection) -> None:
        """Make the appended records durable, and only then count them as written.

        The batch is taken before the attempt. A failed sync can report success when it is
        repeated, so a later flush proves nothing about records of a failed one.
        """

        records, size, last_write_utc = self._unconfirmed
        self._unconfirmed = (0, 0, None)
        self.archive.flush()
        connection.commit()
        self._last_flush = self.clock.monotonic()
        self._last_flush_utc = utc_now_iso(self.clock)
        with self._state_lock:
            # A close that gave up waiting has already reported these records as dropped.
            if records and not self._writer_done:
                self.written += records
                self.bytes_written += size
                self._last_write_utc = last_write_utc

    def _run(self) -> None:
        try:
            connection = sqlite3.connect(self.session_dir / "ledger.sqlite3")
            try:
                connection.execute("PRAGMA synchronous=FULL")
                self._drain(connection)
            finally:
                connection.close()
        except Exception as error:
            self._set_fatal(error)
        finally:
            with self._state_lock:
                self._writer_done = True

    def _drain(self, connection: sqlite3.Connection) -> None:
        try:
            while not self._writer_done and (
                not self.stop_event.is_set() or not self.queue.empty()
            ):
                try:
                    item = self.queue.get(timeout=0.25)
                except queue.Empty:
                    if (
                        self.clock.monotonic() - self._last_flush
                        >= self.config.flush_interval_seconds
                    ):
                        self._flush(connection)
                    continue
                try:
                    bytes_written = self.archive.append(item.channel, item.serialized)
                    if item.channel == "trades":
                        TradeLedger.insert(connection, item.payload)
                    records, size, _ = self._unconfirmed
                    self._unconfirmed = (
                        records + 1,
                        size + bytes_written,
                        utc_now_iso(self.clock),
                    )
                    if (
                        records + 1 >= 1000
                        or self.clock.monotonic() - self._last_flush
                        >= self.config.flush_interval_seconds
                    ):
                        self._flush(connection)
                finally:
                    self.queue.task_done()
        except StorageIntegrityError as error:
            # The ledger refused one trade; the records before it are intact.
            self._set_fatal(error)
        except Exception as error:
            # A failed rotation or a rolled back transaction can take earlier records with it.
            self._unconfirmed = (0, 0, None)
            self._set_fatal(error)
        finally:
            try:
                self._flush(connection)
            except Exception as error:
                self._set_fatal(error)

    def close(self, status: str = "completed") -> str:
        """Refuse new records, drain the queue, and seal the manifest with the final status."""

        with self._close_lock:
            if self._closed:
                return self._final_status or status
            return self._shut_down(status)

    def _stop_writer(self) -> ArchiveHealth:
        deadline = time.monotonic() + self.config.close_timeout_seconds
        with self._producers_idle:
            self._closing = True
            # Producers admitted earlier still hold a bounded put; the queue is final after them.
            self._producers_idle.wait_for(
                lambda: self._active_producers == 0, timeout=self.config.close_timeout_seconds
            )
        self.stop_event.set()
        self.thread.join(timeout=max(0.0, deadline - time.monotonic()))
        if self.thread.is_alive():
            # The writer may be blocked inside the archive, so its handles are left to it.
            self._set_fatal(
                f"journal writer did not stop within {self.config.close_timeout_seconds} seconds"
            )
            with self._state_lock:
                self._writer_done = True
            return self.archive.health_snapshot()
        try:
            return self.archive.close()
        except Exception as error:
            self._set_fatal(error)
            return self.archive.health_snapshot()

    def _shut_down(self, status: str) -> str:
        archive_health = self._stop_writer()
        with self._state_lock:
            lost = self._lost_locked()
        if lost:
            self._set_fatal(f"{lost} accepted records were not written")
        if not archive_health.healthy:
            self._set_fatal("; ".join(archive_health.errors))
        with self._state_lock:
            final_status = status if self._fatal is None else "logger_failed"
        try:
            damage = self._merge_manifest(
                {
                    "status": final_status,
                    "stopped_utc": utc_now_iso(self.clock),
                    "records_written": self.written,
                    "bytes_written": self.bytes_written,
                    "dropped_records": self.dropped_records,
                    "sanitized_nonfinite": self.sanitized_nonfinite,
                    "rejected_records": self.rejected_records,
                    "last_record_error": self._last_record_error,
                    "logger_error": self._fatal,
                    "last_write_utc": self._last_write_utc,
                    "last_durable_flush_utc": self._last_flush_utc,
                    "archive_health": {
                        "healthy": archive_health.healthy,
                        "compression_errors": list(archive_health.compression_errors),
                        "integrity_errors": list(archive_health.integrity_errors),
                    },
                }
            )
            if damage is not None:
                final_status = "logger_failed"
        except Exception as error:
            final_status = "logger_failed"
            self._set_fatal(f"manifest finalization failed: {error!r}")
            self.write_emergency_report(
                reason="manifest_finalization_failed",
                logger_error=self._fatal,
                requested_status=status,
            )
        with self._state_lock:
            self._closed = True
            self._final_status = final_status
        return final_status

    def health_snapshot(self) -> dict[str, object]:
        archive_health: ArchiveHealth = self.archive.health_snapshot()
        with self._state_lock:
            alive = self.thread.is_alive()
            return {
                "healthy": alive
                and self._fatal is None
                and not self._closing
                and archive_health.healthy,
                "writer_alive": alive,
                "fatal": self._fatal,
                "closed": self._closed,
                "records": self.written,
                "bytes": self.bytes_written,
                "queue": self.queue.qsize(),
                "dropped_records": self._refused + self._lost_locked(),
                "sanitized_nonfinite": self.sanitized_nonfinite,
                "rejected_records": self.rejected_records,
                "last_record_error": self._last_record_error,
                "last_write_utc": self._last_write_utc,
                "last_durable_flush_utc": self._last_flush_utc,
                "archive_healthy": archive_health.healthy,
                "archive_errors": list(archive_health.errors),
            }

    @property
    def healthy(self) -> bool:
        return bool(self.health_snapshot()["healthy"])


# Alias kept for callers that use the earlier class name.
DurableStorage = DurableWriter


__all__ = [
    "Clock",
    "DurableStorage",
    "DurableWriter",
    "StorageBackpressureError",
    "StorageClosedError",
    "StorageConfig",
    "StorageError",
    "StorageFailure",
    "StorageIntegrityError",
    "StorageRecordError",
    "StorageReplaceError",
    "SystemClock",
    "TradeLedger",
    "atomic_write_json",
    "sanitize_json_value",
    "utc_now",
    "utc_now_iso",
]
