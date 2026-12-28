from __future__ import annotations

import errno
import hashlib
import json
import os
from pathlib import Path

import pytest

from neot.storage import atomic
from neot.storage.atomic import (
    StorageReplaceError,
    fingerprint_file,
    fsync_directory,
    publish_file,
    replace_file,
    sha256_file,
)
from neot.storage.durable_writer import StorageError, atomic_write_json


def test_atomic_json_is_synced_and_replaces_the_target_in_one_step(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    target = tmp_path / "state.json"
    atomic_write_json(target, {"version": 1})
    steps: list[object] = []
    real_fsync, real_replace = os.fsync, os.replace

    def fsync(descriptor: int) -> None:
        steps.append(("sync", os.fstat(descriptor).st_size))
        real_fsync(descriptor)

    def replace(source: Path, destination: Path) -> None:
        # Until this moment a reader sees the complete previous version.
        assert json.loads(target.read_bytes()) == {"version": 1}
        assert json.loads(Path(source).read_bytes()) == {"version": 22}
        steps.append("replace")
        real_replace(source, destination)

    monkeypatch.setattr(os, "fsync", fsync)
    monkeypatch.setattr(os, "replace", replace)
    monkeypatch.setattr(atomic, "fsync_directory", lambda path: steps.append(path))
    atomic_write_json(target, {"version": 22})
    assert steps == [("sync", len('{"version":22}')), "replace", tmp_path]
    assert json.loads(target.read_bytes()) == {"version": 22}


def test_failed_replace_keeps_the_previous_version(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    target = tmp_path / "state.json"
    atomic_write_json(target, {"version": 1})

    def fail(_source: Path, _target: Path) -> None:
        raise OSError(errno.ENOSPC, "synthetic full disk")

    monkeypatch.setattr(os, "replace", fail)
    with pytest.raises(OSError, match="synthetic full disk"):
        atomic_write_json(target, {"version": 2})
    assert json.loads(target.read_bytes()) == {"version": 1}
    assert [path.name for path in tmp_path.iterdir()] == ["state.json"]


def test_replace_waits_for_a_reader_and_then_succeeds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    target = tmp_path / "state.json"
    atomic_write_json(target, {"version": 1})
    real_replace = os.replace
    refusals = [PermissionError(), PermissionError()]
    waits: list[float] = []

    def replace(source: Path, destination: Path) -> None:
        if refusals:
            raise refusals.pop()
        real_replace(source, destination)

    monkeypatch.setattr(os, "replace", replace)
    monkeypatch.setattr(atomic.time, "sleep", waits.append)
    atomic_write_json(target, {"version": 2})
    assert json.loads(target.read_bytes()) == {"version": 2}
    assert waits == [0.01, 0.02]


def test_replace_gives_up_with_a_typed_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    target = tmp_path / "state.json"
    atomic_write_json(target, {"version": 1})
    waits: list[float] = []

    def refuse(_source: Path, _target: Path) -> None:
        raise PermissionError("synthetic sharing violation")

    monkeypatch.setattr(os, "replace", refuse)
    monkeypatch.setattr(atomic.time, "sleep", waits.append)
    with pytest.raises(StorageReplaceError, match=r"state\.json") as caught:
        atomic_write_json(target, {"version": 2})
    # Callers that handle StorageError and callers that handle OSError both see it.
    assert isinstance(caught.value, StorageError) and isinstance(caught.value, OSError)
    assert 1.0 < sum(waits) < 2.0
    assert json.loads(target.read_bytes()) == {"version": 1}
    assert [path.name for path in tmp_path.iterdir()] == ["state.json"]


@pytest.mark.skipif(os.name != "nt", reason="only Windows locks a file that is open for reading")
def test_replace_succeeds_after_a_real_reader_closes_the_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    target = tmp_path / "state.json"
    atomic_write_json(target, {"version": 1})
    waits: list[float] = []
    with target.open("rb") as reader:

        def close_reader(delay: float) -> None:
            waits.append(delay)
            reader.close()

        monkeypatch.setattr(atomic.time, "sleep", close_reader)
        atomic_write_json(target, {"version": 2})
    assert waits == [0.01]
    assert json.loads(target.read_bytes()) == {"version": 2}


def test_publish_never_replaces_an_existing_file(tmp_path: Path) -> None:
    source, target = tmp_path / "source", tmp_path / "target"
    source.write_bytes(b"new")
    target.write_bytes(b"old")
    with pytest.raises(FileExistsError):
        publish_file(source, target)
    assert (source.read_bytes(), target.read_bytes()) == (b"new", b"old")
    target.unlink()
    publish_file(source, target)
    assert target.read_bytes() == b"new"
    assert not source.exists()


class PosixWithoutHardLinks:
    """The ``os`` module as seen on a filesystem such as exFAT."""

    name = "posix"

    def __init__(self, code: int) -> None:
        self._code = code

    def __getattr__(self, name: str) -> object:
        return getattr(os, name)

    def link(self, _source: Path, _target: Path) -> None:
        raise OSError(self._code, os.strerror(self._code))


@pytest.mark.parametrize("code", [errno.EPERM, errno.ENOTSUP, errno.EOPNOTSUPP, errno.ENOSYS])
def test_missing_hard_links_are_explained(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, code: int
) -> None:
    source, target = tmp_path / "source", tmp_path / "target"
    source.write_bytes(b"new")
    monkeypatch.setattr(atomic, "os", PosixWithoutHardLinks(code))
    with pytest.raises(OSError, match=r"refuses hard links.* use a directory on") as caught:
        publish_file(source, target)
    assert caught.value.errno == code
    assert not target.exists()

    monkeypatch.setattr(atomic, "os", PosixWithoutHardLinks(errno.EACCES))
    with pytest.raises(PermissionError) as denied:
        publish_file(source, target)
    assert "hard links" not in str(denied.value)


@pytest.mark.parametrize("size", [0, 1, 1024 * 1024, 1024 * 1024 + 1])
def test_file_fingerprint_covers_every_block(tmp_path: Path, size: int) -> None:
    path = tmp_path / "data"
    path.write_bytes(bytes(size))
    digest = hashlib.sha256(bytes(size)).hexdigest()
    assert fingerprint_file(path) == (size, digest)
    assert sha256_file(path) == digest


@pytest.mark.skipif(os.name == "nt", reason="Windows cannot sync a directory")
def test_directory_entries_are_synced(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    synced: list[int] = []
    real_fsync = os.fsync

    def fsync(descriptor: int) -> None:
        synced.append(os.fstat(descriptor).st_ino)
        real_fsync(descriptor)

    monkeypatch.setattr(os, "fsync", fsync)
    source, target = tmp_path / "source", tmp_path / "target"
    for move in (replace_file, publish_file):
        target.unlink(missing_ok=True)
        source.write_bytes(b"x")
        synced.clear()
        move(source, target)
        assert synced == [tmp_path.stat().st_ino]


@pytest.mark.skipif(os.name == "nt", reason="Windows cannot sync a directory")
def test_directory_sync_reports_real_failures_only(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def fail_with(code: int) -> None:
        def fsync(_descriptor: int) -> None:
            raise OSError(code, "synthetic")

        monkeypatch.setattr(os, "fsync", fsync)

    fail_with(errno.EINVAL)
    fsync_directory(tmp_path)
    fail_with(errno.EIO)
    with pytest.raises(OSError, match="synthetic"):
        fsync_directory(tmp_path)
