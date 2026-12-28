from __future__ import annotations

import gzip
import hashlib
import os
import re
import shutil
import threading
import uuid
import zlib
from collections.abc import Collection
from dataclasses import dataclass
from pathlib import Path
from typing import BinaryIO

from neot.storage.atomic import fsync_directory, replace_file

_BLOCK_BYTES = 1024 * 1024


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
    integrity_errors: tuple[str, ...] = ()

    @property
    def errors(self) -> tuple[str, ...]:
        return self.compression_errors + self.integrity_errors


def _complete_bytes(stream: BinaryIO) -> int:
    """Return the size up to and including the last newline."""

    position = stream.seek(0, os.SEEK_END)
    while position > 0:
        start = max(0, position - _BLOCK_BYTES)
        stream.seek(start)
        newline = stream.read(position - start).rfind(b"\n")
        if newline >= 0:
            return start + newline + 1
        position = start
    return 0


def _same_content(raw: Path, compressed: Path) -> bool:
    try:
        with raw.open("rb") as left, gzip.open(compressed, "rb") as right:
            while True:
                block = left.read(_BLOCK_BYTES)
                if block != right.read(_BLOCK_BYTES):
                    return False
                if not block:
                    return True
    except (OSError, EOFError, zlib.error):
        return False


class RawArchive:
    """Append-only JSONL segments with exact byte rotation and deterministic gzip.

    Opening an existing directory finishes what a crash interrupted: own temporary files are
    removed, a segment that exists both raw and compressed keeps only the verified gzip, older
    raw segments are compressed, and bytes after the last complete record of the current segment
    move to a ``.torn-*`` side file. A torn segment keeps this archive instance unhealthy.
    """

    _SAFE_CHANNEL = re.compile(r"^[A-Za-z0-9_.-]+$")
    _SEGMENT_INDEX = r"(?:[0-9]{4}|[1-9][0-9]{4,})"
    _OWN_TEMPORARY = re.compile(rf"\.[A-Za-z0-9_.-]+_{_SEGMENT_INDEX}\.jsonl\.gz\.[0-9a-f]+\.tmp")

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
        for leftover in tuple(self.log_dir.glob("*.tmp")):
            if self._OWN_TEMPORARY.fullmatch(leftover.name) is None:
                raise ArchiveIntegrityError(f"unknown temporary archive file: {leftover.name}")
            self._discard(leftover)
        self._handles: dict[str, BinaryIO] = {}
        self._segments: dict[str, int] = {}
        self._segment_bytes: dict[str, int] = {}
        self._compression_threads: list[threading.Thread] = []
        self._compression_errors: list[str] = []
        self._integrity_errors: list[str] = []
        self._error_lock = threading.Lock()
        self._closed = False
        unfinished: list[Path] = []
        for channel in self.channels:
            segment, size, older = self._recover_channel(channel)
            self._segments[channel] = segment
            self._segment_bytes[channel] = size
            unfinished.extend(older)
        if self.config.compress_rotated and unfinished:
            self._schedule_compression(*unfinished)

    def _recover_channel(self, channel: str) -> tuple[int, int, list[Path]]:
        """Return the segment to append to, its size, and older segments still uncompressed."""

        raw: dict[int, Path] = {}
        compressed: dict[int, Path] = {}
        pattern = re.compile(rf"{re.escape(channel)}_({self._SEGMENT_INDEX})\.jsonl(?:\.gz)?")
        for path in self.log_dir.iterdir():
            match = pattern.fullmatch(path.name)
            if match is None:
                continue
            segment = int(match.group(1))
            target = compressed if path.suffix == ".gz" else raw
            target[segment] = path
        duplicates = sorted(set(raw) & set(compressed))
        conflict = [item for item in duplicates if not _same_content(raw[item], compressed[item])]
        if conflict:
            raise ArchiveIntegrityError(
                f"raw and compressed copies with different content coexist for {channel} "
                f"segments {conflict}"
            )
        for segment in duplicates:
            self._discard(raw.pop(segment))
        current = max((*raw, *(segment + 1 for segment in compressed)), default=0)
        active = raw.pop(current, None)
        size = 0 if active is None else self._quarantine_torn_tail(active)
        return current, size, [raw[segment] for segment in sorted(raw)]

    def _discard(self, path: Path) -> None:
        try:
            path.unlink()
        except OSError as error:
            raise ArchiveError(f"cannot remove redundant archive file: {path.name}") from error
        fsync_directory(self.log_dir)

    def _quarantine_torn_tail(self, path: Path) -> int:
        """Move bytes after the last newline to a side file and return the kept size."""

        with path.open("r+b") as stream:
            size = _complete_bytes(stream)
            stream.seek(size)
            tail = stream.read()
            if not tail:
                return size
            digest = hashlib.sha256(tail).hexdigest()[:12]
            side = path.with_name(f"{path.name}.torn-{size}-{digest}")
            with side.open("wb") as kept:
                kept.write(tail)
                self._flush_handle(kept)
            fsync_directory(self.log_dir)
            stream.truncate(size)
            self._flush_handle(stream)
        self._integrity_errors.append(
            f"{path.name}: {len(tail)} bytes after the last complete record moved to {side.name}"
        )
        return size

    def _path(self, channel: str) -> Path:
        return self.log_dir / f"{channel}_{self._segments[channel]:04d}.jsonl"

    def _handle(self, channel: str) -> BinaryIO:
        handle = self._handles.get(channel)
        if handle is None:
            handle = self._path(channel).open("ab", buffering=self.config.buffer_bytes)
            self._handles[channel] = handle
            fsync_directory(self.log_dir)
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

    def _schedule_compression(self, *paths: Path) -> None:
        thread = threading.Thread(
            target=self._compression_worker,
            args=paths,
            name=f"neot-compress-{paths[0].stem}",
            daemon=False,
        )
        self._compression_threads.append(thread)
        thread.start()

    def _compression_worker(self, *paths: Path) -> None:
        for path in paths:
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
            replace_file(temporary, target)
            path.unlink()
            fsync_directory(self.log_dir)
        finally:
            temporary.unlink(missing_ok=True)

    def health_snapshot(self) -> ArchiveHealth:
        with self._error_lock:
            errors = tuple(self._compression_errors)
        alive = [thread.name for thread in self._compression_threads if thread.is_alive()]
        if self._closed and alive:
            errors += tuple(f"compression thread still alive: {name}" for name in alive)
        return ArchiveHealth(
            healthy=not errors and not self._integrity_errors,
            closed=self._closed,
            active_handles=len(self._handles),
            compression_errors=errors,
            integrity_errors=tuple(self._integrity_errors),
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
