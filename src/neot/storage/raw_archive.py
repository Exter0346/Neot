from __future__ import annotations

import gzip
import os
import re
import shutil
import threading
import uuid
from collections.abc import Collection
from dataclasses import dataclass
from pathlib import Path
from typing import BinaryIO


class ArchiveError(RuntimeError):
    """Base error for raw archive failures."""


class ArchiveClosedError(ArchiveError):
    """Raised when data is appended after archive shutdown."""


class ArchiveIntegrityError(ArchiveError):
    """Raised when on-disk segment state is ambiguous or unsafe."""


@dataclass(frozen=True, slots=True)
class RawArchiveConfig:
    rotate_bytes: int = 256 * 1024 * 1024
    compression_level: int = 4
    buffer_bytes: int = 1024 * 1024
    compression_timeout_seconds: float = 30.0
    compress_rotated: bool = True

    def __post_init__(self) -> None:
        if self.rotate_bytes <= 0:
            raise ValueError("rotate_bytes must be positive")
        if not 0 <= self.compression_level <= 9:
            raise ValueError("compression_level must be between 0 and 9")
        if self.buffer_bytes <= 0:
            raise ValueError("buffer_bytes must be positive")
        if self.compression_timeout_seconds <= 0:
            raise ValueError("compression_timeout_seconds must be positive")


@dataclass(frozen=True, slots=True)
class ArchiveHealth:
    healthy: bool
    closed: bool
    active_handles: int
    compression_errors: tuple[str, ...]


class RawArchive:
    """Append-only JSONL segments with exact byte rotation and deterministic gzip."""

    _SAFE_CHANNEL = re.compile(r"^[A-Za-z0-9_.-]+$")

    def __init__(
        self,
        log_dir: Path,
        channels: Collection[str],
        config: RawArchiveConfig | None = None,
    ) -> None:
        self.log_dir = log_dir
        self.config = config or RawArchiveConfig()
        normalized = tuple(sorted(set(channels)))
        if not normalized:
            raise ValueError("at least one channel is required")
        if any(not self._SAFE_CHANNEL.fullmatch(channel) for channel in normalized):
            raise ValueError(
                "channel names may contain only letters, digits, dot, dash, underscore"
            )
        self.channels = normalized
        self.log_dir.mkdir(parents=True, exist_ok=True)
        if any(self.log_dir.glob("*.tmp")):
            raise ArchiveIntegrityError("unfinished temporary archive file found")
        self._handles: dict[str, BinaryIO] = {}
        self._segments: dict[str, int] = {}
        self._segment_bytes: dict[str, int] = {}
        self._compression_threads: list[threading.Thread] = []
        self._compression_errors: list[str] = []
        self._error_lock = threading.Lock()
        self._closed = False
        for channel in self.channels:
            segment, size = self._discover_current_segment(channel)
            self._segments[channel] = segment
            self._segment_bytes[channel] = size

    def _discover_current_segment(self, channel: str) -> tuple[int, int]:
        raw: dict[int, Path] = {}
        compressed: dict[int, Path] = {}
        pattern = re.compile(rf"^{re.escape(channel)}_(\d{{4}})\.jsonl(?:\.gz)?$")
        for path in self.log_dir.iterdir():
            match = pattern.match(path.name)
            if match is None:
                continue
            segment = int(match.group(1))
            target = compressed if path.suffix == ".gz" else raw
            target[segment] = path
        conflict = sorted(set(raw) & set(compressed))
        if conflict:
            raise ArchiveIntegrityError(
                f"raw and compressed copies coexist for {channel} segments {conflict}"
            )
        if raw:
            current = max(raw)
            return current, raw[current].stat().st_size
        if compressed:
            return max(compressed) + 1, 0
        return 0, 0

    def _path(self, channel: str) -> Path:
        return self.log_dir / f"{channel}_{self._segments[channel]:04d}.jsonl"

    def _handle(self, channel: str) -> BinaryIO:
        handle = self._handles.get(channel)
        if handle is None:
            handle = self._path(channel).open("ab", buffering=self.config.buffer_bytes)
            self._handles[channel] = handle
        return handle

    def append(self, channel: str, serialized: str) -> int:
        if self._closed:
            raise ArchiveClosedError("raw archive is closed")
        if channel not in self._segments:
            raise ValueError(f"unknown archive channel {channel!r}")
        if "\n" in serialized or "\r" in serialized:
            raise ValueError("serialized JSONL record cannot contain literal newlines")
        encoded = serialized.encode("utf-8") + b"\n"
        self._handle(channel).write(encoded)
        self._segment_bytes[channel] += len(encoded)
        if self._segment_bytes[channel] >= self.config.rotate_bytes:
            self._rotate(channel)
        return len(encoded)

    def _flush_handle(self, handle: BinaryIO) -> None:
        handle.flush()
        os.fsync(handle.fileno())

    def flush(self) -> None:
        for handle in tuple(self._handles.values()):
            self._flush_handle(handle)

    def _rotate(self, channel: str) -> None:
        handle = self._handles.pop(channel, None)
        path = self._path(channel)
        if handle is not None:
            self._flush_handle(handle)
            handle.close()
        if self.config.compress_rotated and path.exists():
            self._schedule_compression(path)
        self._segments[channel] += 1
        self._segment_bytes[channel] = 0

    def _schedule_compression(self, path: Path) -> None:
        thread = threading.Thread(
            target=self._compression_worker,
            args=(path,),
            name=f"neot-compress-{path.stem}",
            daemon=False,
        )
        self._compression_threads.append(thread)
        thread.start()

    def _compression_worker(self, path: Path) -> None:
        try:
            self._compress_file(path)
        except Exception as error:
            with self._error_lock:
                self._compression_errors.append(f"{path.name}: {error!r}")

    def _compress_file(self, path: Path) -> None:
        if not path.exists():
            raise ArchiveIntegrityError(f"segment disappeared before compression: {path.name}")
        target = path.with_suffix(path.suffix + ".gz")
        if target.exists():
            raise ArchiveIntegrityError(f"compressed segment already exists: {target.name}")
        temporary = target.with_name(f".{target.name}.{uuid.uuid4().hex}.tmp")
        try:
            with path.open("rb") as source, temporary.open("xb") as raw_target:
                with gzip.GzipFile(
                    filename="",
                    mode="wb",
                    compresslevel=self.config.compression_level,
                    fileobj=raw_target,
                    mtime=0,
                ) as compressed_target:
                    shutil.copyfileobj(source, compressed_target, length=self.config.buffer_bytes)
                raw_target.flush()
                os.fsync(raw_target.fileno())
            os.replace(temporary, target)
            path.unlink()
        finally:
            temporary.unlink(missing_ok=True)

    def health_snapshot(self) -> ArchiveHealth:
        with self._error_lock:
            errors = tuple(self._compression_errors)
        alive = [thread.name for thread in self._compression_threads if thread.is_alive()]
        if self._closed and alive:
            errors += tuple(f"compression thread still alive: {name}" for name in alive)
        return ArchiveHealth(
            healthy=not errors,
            closed=self._closed,
            active_handles=len(self._handles),
            compression_errors=errors,
        )

    def close(self) -> ArchiveHealth:
        if self._closed:
            return self.health_snapshot()
        try:
            self.flush()
        finally:
            for handle in tuple(self._handles.values()):
                handle.close()
            self._handles.clear()
        for thread in self._compression_threads:
            thread.join(timeout=self.config.compression_timeout_seconds)
        self._closed = True
        return self.health_snapshot()


__all__ = [
    "ArchiveClosedError",
    "ArchiveError",
    "ArchiveHealth",
    "ArchiveIntegrityError",
    "RawArchive",
    "RawArchiveConfig",
]
