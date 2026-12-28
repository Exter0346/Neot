"""Crash-safe file primitives shared by the journal, the archive, and experiment locks."""

from __future__ import annotations

import errno
import hashlib
import os
import time
from collections.abc import Callable
from pathlib import Path

_LOCKED_BACKOFF_SECONDS = (0.01, 0.02, 0.05, 0.1, 0.2, 0.4, 0.8)
_HASH_BLOCK_BYTES = 1024 * 1024
_NO_HARD_LINKS = {errno.EPERM, errno.ENOTSUP, errno.EOPNOTSUPP, errno.ENOSYS}


class StorageError(RuntimeError):
    """Base error for durable-storage failures."""


class StorageReplaceError(StorageError, PermissionError):
    """Raised when a target stays locked or read-only for the whole retry window."""


def fingerprint_file(path: Path) -> tuple[int, str]:
    """Return the size and the SHA256 of the same bytes."""

    digest = hashlib.sha256()
    size = 0
    with path.open("rb") as stream:
        while block := stream.read(_HASH_BLOCK_BYTES):
            digest.update(block)
            size += len(block)
    return size, digest.hexdigest()


def sha256_file(path: Path) -> str:
    return fingerprint_file(path)[1]


def _retry_while_locked(operation: Callable[[], None], target: Path) -> None:
    """Windows refuses a rename while any process holds the file, so wait a bounded time."""

    for delay in _LOCKED_BACKOFF_SECONDS:
        try:
            return operation()
        except PermissionError:
            time.sleep(delay)
    try:
        operation()
    except PermissionError as error:
        raise StorageReplaceError(
            f"cannot replace {target.name}: it is held open by a reader or is not writable"
        ) from error


def replace_file(source: Path, target: Path) -> None:
    """Atomically put *source* in place of *target* and persist the directory entry."""

    _retry_while_locked(lambda: os.replace(source, target), target)
    fsync_directory(target.parent)


def publish_file(source: Path, target: Path) -> None:
    """Atomically give *source* its final name; raise FileExistsError if the name is taken.

    POSIX needs a filesystem with hard links. There is no fallback: creating the final name
    directly would leave an incomplete file under it after a crash.
    """

    if os.name == "nt":
        _retry_while_locked(lambda: os.rename(source, target), target)
    else:
        # rename() would silently replace an existing target here; link() never does.
        try:
            os.link(source, target)
        except OSError as error:
            if error.errno not in _NO_HARD_LINKS:
                raise
            raise OSError(
                error.errno,
                "the filesystem refuses hard links, which create-once files need; "
                "use a directory on a filesystem that supports them, such as ext4, XFS, or APFS",
            ) from error
        source.unlink()
    fsync_directory(target.parent)


def fsync_directory(path: Path) -> None:
    """Persist created and renamed entries; Windows offers no equivalent operation."""

    if os.name == "nt":
        return
    descriptor = os.open(path, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    except OSError as error:
        # Some network and FUSE filesystems do not implement fsync for directories.
        if error.errno not in {errno.EINVAL, errno.ENOTSUP}:
            raise
    finally:
        os.close(descriptor)


__all__ = [
    "StorageError",
    "StorageReplaceError",
    "fingerprint_file",
    "fsync_directory",
    "publish_file",
    "replace_file",
    "sha256_file",
]
