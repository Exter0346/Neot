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

from neot.storage.raw_archive import ArchiveHealth, RawArchive, RawArchiveConfig


class StorageError(RuntimeError):
    """Base error for durable-storage failures."""


class StorageClosedError(StorageError):
    """Raised when a producer writes after shutdown."""


class StorageFailure(StorageError):
    """Raised when the writer has already entered a fatal state."""


class StorageBackpressureError(StorageError):
    """Raised when a critical record cannot enter the bounded queue."""


class StorageIntegrityError(StorageError):
    """Raised when durable state conflicts with an already committed identity."""


class Clock(Protocol):
    def utcnow(self) -> dt.datetime: ...

    def monotonic(self) -> float: ...


class SystemClock:
    def utcnow(self) -> dt.datetime:
        return dt.datetime.now(dt.UTC)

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
    """Write strict JSON through a unique temporary file and atomic replace."""

    text, sanitized = _strict_json_text(payload, pretty=pretty)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
    try:
        with temporary.open("x", encoding="utf-8", newline="\n") as stream:
            stream.write(text)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)
    return sanitized


DEFAULT_CHANNELS = (
    "events",
    "decisions",
    "orders",
    "fills",
    "trades",
    "bank_resets",
    "market_raw",
    "psychology",
    "health",
    "agent_trace",
    "neot_plan",
)

_SECRET_FIELD_NAMES = frozenset(
    {
        "access_token",
        "api_key",
        "api_secret",
        "authorization",
        "password",
        "private_key",
        "refresh_token",
        "secret",
        "token",
    }
)


def _find_secret_field(value: object, prefix: str = "") -> str | None:
    """Return the first explicit credential field in a nested mapping."""

    if isinstance(value, Mapping):
        for key, item in value.items():
            normalized = str(key).strip().lower().replace("-", "_")
            path = f"{prefix}.{key}" if prefix else str(key)
            if normalized in _SECRET_FIELD_NAMES:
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
    """Bounded single-writer journal with atomic metadata and a trade ledger."""

    _SAFE_REPORT_NAME = re.compile(r"^[A-Za-z0-9_.-]+\.json$")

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
        self._file_lock = threading.Lock()
        self._fatal: str | None = None
        self._closed = False
        self._final_status: str | None = None
        self._last_record_error: str | None = None
        self._last_flush = clock.monotonic()
        self._last_flush_utc = utc_now_iso(clock)
        self._last_write_utc: str | None = None
        self.written = 0
        self.bytes_written = 0
        self.dropped_records = 0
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
        sanitized = atomic_write_json(
            session / "config.json", dict(application_config), pretty=True
        )
        manifest = {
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

    def _ensure_open(self) -> None:
        with self._state_lock:
            if self._closed:
                raise StorageClosedError("storage is closed")
            if self._fatal is not None:
                raise StorageFailure(self._fatal)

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
        except (TypeError, ValueError) as error:
            self._record_rejection(error)
            return False
        with self._state_lock:
            self.sanitized_nonfinite += sanitized
        item = _QueuedRecord(channel=channel, payload=clean, serialized=serialized)
        try:
            if critical:
                self.queue.put(item, timeout=self.config.enqueue_timeout_seconds)
            else:
                self.queue.put_nowait(item)
            return True
        except queue.Full as error:
            with self._state_lock:
                self.dropped_records += 1
            if critical:
                raise StorageBackpressureError("critical journal queue is full") from error
            return False

    def save_checkpoint(self, state: Mapping[str, object]) -> None:
        self._ensure_open()
        _reject_secret_fields(state)
        with self._file_lock:
            sanitized = atomic_write_json(
                self.session_dir / "checkpoints" / "latest.json", dict(state)
            )
        with self._state_lock:
            self.sanitized_nonfinite += sanitized

    def update_manifest(self, **changes: object) -> None:
        _reject_secret_fields(changes)
        path = self.session_dir / "manifest.json"
        with self._file_lock:
            try:
                current = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                current = {}
            if not isinstance(current, dict):
                current = {}
            clean, sanitized = sanitize_json_value(changes)
            if not isinstance(clean, dict):
                raise TypeError("manifest changes must be a JSON object")
            current.update(clean)
            current["updated_utc"] = utc_now_iso(self.clock)
            sanitized += atomic_write_json(path, current, pretty=True)
        with self._state_lock:
            self.sanitized_nonfinite += sanitized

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
        self.archive.flush()
        connection.commit()
        self._last_flush = self.clock.monotonic()
        self._last_flush_utc = utc_now_iso(self.clock)

    def _run(self) -> None:
        connection = sqlite3.connect(self.session_dir / "ledger.sqlite3")
        batch = 0
        try:
            while not self.stop_event.is_set() or not self.queue.empty():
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
                    with self._state_lock:
                        self.written += 1
                        self.bytes_written += bytes_written
                        self._last_write_utc = utc_now_iso(self.clock)
                    batch += 1
                    if (
                        batch >= 1000
                        or self.clock.monotonic() - self._last_flush
                        >= self.config.flush_interval_seconds
                    ):
                        self._flush(connection)
                        batch = 0
                finally:
                    self.queue.task_done()
        except Exception as error:
            self._set_fatal(error)
        finally:
            try:
                self._flush(connection)
            except Exception as error:
                self._set_fatal(error)
            connection.close()

    def close(self, status: str = "completed") -> str:
        with self._state_lock:
            if self._closed:
                return self._final_status or status
        self.stop_event.set()
        self.thread.join(timeout=self.config.close_timeout_seconds)
        if self.thread.is_alive():
            self._set_fatal(
                f"journal writer did not stop within {self.config.close_timeout_seconds} seconds"
            )
        archive_health = self.archive.close()
        if not archive_health.healthy:
            self._set_fatal("; ".join(archive_health.compression_errors))
        with self._state_lock:
            final_status = status if self._fatal is None else "logger_failed"
        try:
            self.update_manifest(
                status=final_status,
                stopped_utc=utc_now_iso(self.clock),
                records_written=self.written,
                bytes_written=self.bytes_written,
                dropped_records=self.dropped_records,
                sanitized_nonfinite=self.sanitized_nonfinite,
                rejected_records=self.rejected_records,
                last_record_error=self._last_record_error,
                logger_error=self._fatal,
                last_write_utc=self._last_write_utc,
                last_durable_flush_utc=self._last_flush_utc,
                archive_health={
                    "healthy": archive_health.healthy,
                    "compression_errors": list(archive_health.compression_errors),
                },
            )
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
                and not self._closed
                and archive_health.healthy,
                "writer_alive": alive,
                "fatal": self._fatal,
                "closed": self._closed,
                "records": self.written,
                "bytes": self.bytes_written,
                "queue": self.queue.qsize(),
                "dropped_records": self.dropped_records,
                "sanitized_nonfinite": self.sanitized_nonfinite,
                "rejected_records": self.rejected_records,
                "last_record_error": self._last_record_error,
                "last_write_utc": self._last_write_utc,
                "last_durable_flush_utc": self._last_flush_utc,
                "archive_healthy": archive_health.healthy,
                "archive_errors": list(archive_health.compression_errors),
            }

    @property
    def healthy(self) -> bool:
        return bool(self.health_snapshot()["healthy"])


# Transitional alias for users of the late NEOT storage API.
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
    "SystemClock",
    "TradeLedger",
    "atomic_write_json",
    "sanitize_json_value",
    "utc_now_iso",
]
