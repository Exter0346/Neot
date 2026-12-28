from __future__ import annotations

import gzip
import os
from pathlib import Path

import pytest

from neot.storage import raw_archive
from neot.storage.raw_archive import (
    ArchiveClosedError,
    ArchiveIntegrityError,
    RawArchive,
    RawArchiveConfig,
)


def test_config_rejects_invalid_values() -> None:
    with pytest.raises(ValueError, match="rotate_bytes"):
        RawArchiveConfig(rotate_bytes=0)
    with pytest.raises(ValueError, match="compression_level"):
        RawArchiveConfig(compression_level=10)


def test_channel_names_are_constrained(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="channel names"):
        RawArchive(tmp_path, ["../escape"])


def test_append_flush_and_close_preserve_exact_jsonl(tmp_path: Path) -> None:
    archive = RawArchive(
        tmp_path,
        ["events"],
        RawArchiveConfig(rotate_bytes=1024, compress_rotated=False),
    )
    assert archive.append("events", '{"value":"тест"}') == len('{"value":"тест"}\n'.encode())
    archive.flush()
    assert (tmp_path / "events_0000.jsonl").read_text(encoding="utf-8") == ('{"value":"тест"}\n')
    assert archive.close().healthy
    assert archive.close().healthy


def test_rotation_produces_deterministic_gzip_header(tmp_path: Path) -> None:
    archive = RawArchive(
        tmp_path,
        ["events"],
        RawArchiveConfig(rotate_bytes=1, compression_level=1),
    )
    archive.append("events", '{"x":1}')
    assert archive.close().healthy
    target = tmp_path / "events_0000.jsonl.gz"
    assert target.exists()
    assert int.from_bytes(target.read_bytes()[4:8], "little") == 0
    with gzip.open(target, "rt", encoding="utf-8") as stream:
        assert stream.read() == '{"x":1}\n'


def test_reopen_appends_to_uncompressed_current_segment(tmp_path: Path) -> None:
    config = RawArchiveConfig(rotate_bytes=1024, compress_rotated=False)
    first = RawArchive(tmp_path, ["events"], config)
    first.append("events", '{"n":1}')
    first.close()
    second = RawArchive(tmp_path, ["events"], config)
    second.append("events", '{"n":2}')
    second.close()
    assert (tmp_path / "events_0000.jsonl").read_text(encoding="utf-8").splitlines() == [
        '{"n":1}',
        '{"n":2}',
    ]


def test_conflicting_raw_and_compressed_segment_fails_closed(tmp_path: Path) -> None:
    (tmp_path / "events_0000.jsonl").write_text("{}\n", encoding="utf-8")
    (tmp_path / "events_0000.jsonl.gz").write_bytes(b"not-a-gzip")
    with pytest.raises(ArchiveIntegrityError, match="coexist"):
        RawArchive(tmp_path, ["events"])
    (tmp_path / "events_0000.jsonl.gz").write_bytes(gzip.compress(b"{}\n{}\n"))
    with pytest.raises(ArchiveIntegrityError, match="different content"):
        RawArchive(tmp_path, ["events"])
    assert len(list(tmp_path.iterdir())) == 2


def test_verified_duplicate_keeps_only_the_gzip(tmp_path: Path) -> None:
    (tmp_path / "events_0000.jsonl").write_bytes(b"{}\n")
    (tmp_path / "events_0000.jsonl.gz").write_bytes(gzip.compress(b"{}\n"))
    archive = RawArchive(tmp_path, ["events"])
    archive.append("events", '{"n":1}')
    assert archive.close().healthy
    assert sorted(path.name for path in tmp_path.iterdir()) == [
        "events_0000.jsonl.gz",
        "events_0001.jsonl",
    ]


def test_stale_temporary_file_fails_closed(tmp_path: Path) -> None:
    (tmp_path / ".events.tmp").write_text("partial", encoding="utf-8")
    with pytest.raises(ArchiveIntegrityError, match="temporary"):
        RawArchive(tmp_path, ["events"])


def test_unknown_channel_and_literal_newline_are_rejected(tmp_path: Path) -> None:
    archive = RawArchive(tmp_path, ["events"])
    with pytest.raises(ValueError, match="unknown"):
        archive.append("other", "{}")
    with pytest.raises(ValueError, match="newlines"):
        archive.append("events", "{}\n{}")
    archive.close()


def test_append_after_close_is_rejected(tmp_path: Path) -> None:
    archive = RawArchive(tmp_path, ["events"])
    archive.close()
    with pytest.raises(ArchiveClosedError):
        archive.append("events", "{}")


def test_compression_failure_is_reported(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    archive = RawArchive(tmp_path, ["events"], RawArchiveConfig(rotate_bytes=1))

    def fail(_path: Path) -> None:
        raise OSError("synthetic compression failure")

    monkeypatch.setattr(archive, "_compress_file", fail)
    archive.append("events", "{}")
    health = archive.close()
    assert not health.healthy
    assert "synthetic compression failure" in health.compression_errors[0]


def test_own_unfinished_gzip_is_removed(tmp_path: Path) -> None:
    (tmp_path / "events_0000.jsonl").write_bytes(b"{}\n")
    (tmp_path / ".events_0000.jsonl.gz.0123abcd.tmp").write_bytes(b"partial")
    archive = RawArchive(tmp_path, ["events"])
    assert archive.close().healthy
    assert [path.name for path in tmp_path.iterdir()] == ["events_0000.jsonl"]


@pytest.mark.parametrize(
    ("stored", "kept", "torn"),
    [
        (b'{"n":1}\n{"n":2,"pay', b'{"n":1}\n', b'{"n":2,"pay'),
        (b'{"n":1', b"", b'{"n":1'),
        (b'{"n":1}\n\0\0\0', b'{"n":1}\n', b"\0\0\0"),
        (b"0123456789\n" + b"x" * 40, b"0123456789\n", b"x" * 40),
    ],
    ids=["torn-record", "torn-first-record", "zero-filled-blocks", "longer-than-a-block"],
)
def test_torn_tail_is_quarantined_before_the_next_append(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, stored: bytes, kept: bytes, torn: bytes
) -> None:
    monkeypatch.setattr(raw_archive, "_BLOCK_BYTES", 16)
    segment = tmp_path / "events_0000.jsonl"
    segment.write_bytes(stored)
    config = RawArchiveConfig(rotate_bytes=1024)
    archive = RawArchive(tmp_path, ["events"], config)
    assert not archive.health_snapshot().healthy
    archive.append("events", '{"n":3}')
    health = archive.close()
    assert not health.healthy
    assert "events_0000.jsonl" in health.integrity_errors[0]
    assert segment.read_bytes() == kept + b'{"n":3}\n'
    (side,) = tmp_path.glob("events_0000.jsonl.torn-*")
    assert side.read_bytes() == torn
    assert side.name in health.integrity_errors[0]
    assert RawArchive(tmp_path, ["events"], config).close().healthy


def test_torn_bytes_are_synced_before_they_leave_the_segment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    segment = tmp_path / "events_0000.jsonl"
    segment.write_bytes(b'{"n":1}\n{"to')
    synced: list[tuple[int, int]] = []
    real_fsync = os.fsync

    def fsync(descriptor: int) -> None:
        synced.append((os.fstat(descriptor).st_size, segment.stat().st_size))
        real_fsync(descriptor)

    monkeypatch.setattr(os, "fsync", fsync)
    monkeypatch.setattr(raw_archive, "fsync_directory", lambda _path: None)
    RawArchive(tmp_path, ["events"]).close()
    # First the 4 torn bytes while the segment still has all 12, then the cut segment.
    assert synced == [(4, 12), (8, 8)]


def test_resumed_segment_keeps_counting_towards_the_rotation_size(tmp_path: Path) -> None:
    config = RawArchiveConfig(rotate_bytes=16, compress_rotated=False)
    (tmp_path / "events_0000.jsonl").write_bytes(b'{"n":0}\n')
    archive = RawArchive(tmp_path, ["events"], config)
    for number in (1, 2):
        archive.append("events", f'{{"n":{number}}}')
    assert archive.close().healthy
    assert {path.name: path.read_bytes() for path in tmp_path.iterdir()} == {
        "events_0000.jsonl": b'{"n":0}\n{"n":1}\n',
        "events_0001.jsonl": b'{"n":2}\n',
    }


def test_archive_resumes_after_the_newest_segment(tmp_path: Path) -> None:
    (tmp_path / "events_0000.jsonl").write_bytes(b'{"n":0}\n')
    for index in (1, 2):
        payload = gzip.compress(b'{"n":%d}\n' % index)
        (tmp_path / f"events_{index:04d}.jsonl.gz").write_bytes(payload)
    config = RawArchiveConfig(rotate_bytes=8)
    archive = RawArchive(tmp_path, ["events"], config)
    archive.append("events", '{"n":3}')
    assert archive.close().healthy
    assert [
        gzip.decompress((tmp_path / f"events_{index:04d}.jsonl.gz").read_bytes())
        for index in range(4)
    ] == [b'{"n":%d}\n' % index for index in range(4)]
    assert len(list(tmp_path.iterdir())) == 4
    assert RawArchive(tmp_path, ["events"], config).close().healthy


def test_older_raw_segments_stay_raw_when_compression_is_off(tmp_path: Path) -> None:
    for index in range(3):
        (tmp_path / f"events_{index:04d}.jsonl").write_bytes(b"{}\n")
    config = RawArchiveConfig(rotate_bytes=1024, compress_rotated=False)
    archive = RawArchive(tmp_path, ["events"], config)
    archive.append("events", '{"n":1}')
    assert archive.close().healthy
    assert {path.name: path.read_bytes() for path in tmp_path.iterdir()} == {
        "events_0000.jsonl": b"{}\n",
        "events_0001.jsonl": b"{}\n",
        "events_0002.jsonl": b'{}\n{"n":1}\n',
    }


def test_segment_numbers_above_9999_are_recognized(tmp_path: Path) -> None:
    for name in ("events_9999.jsonl.gz", "events_10000.jsonl.gz"):
        (tmp_path / name).write_bytes(gzip.compress(b"{}\n"))
    archive = RawArchive(tmp_path, ["events"], RawArchiveConfig(rotate_bytes=1))
    archive.append("events", '{"n":1}')
    assert archive.close().healthy
    stored = gzip.decompress((tmp_path / "events_10001.jsonl.gz").read_bytes())
    assert stored == b'{"n":1}\n'


def test_raw_segment_is_deleted_only_after_its_gzip_is_in_place(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def fail(_source: Path, _target: Path) -> None:
        raise OSError("synthetic replace failure")

    monkeypatch.setattr(raw_archive, "replace_file", fail)
    archive = RawArchive(tmp_path, ["events"], RawArchiveConfig(rotate_bytes=1))
    archive.append("events", '{"n":1}')
    health = archive.close()
    assert not health.healthy
    assert "synthetic replace failure" in health.compression_errors[0]
    assert [path.name for path in tmp_path.iterdir()] == ["events_0000.jsonl"]
    assert (tmp_path / "events_0000.jsonl").read_bytes() == b'{"n":1}\n'

    monkeypatch.undo()
    assert RawArchive(tmp_path, ["events"], RawArchiveConfig(rotate_bytes=1)).close().healthy


def test_flush_and_compression_sync_before_the_raw_segment_goes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    segment = tmp_path / "events_0000.jsonl"
    steps: list[str] = []
    real_fsync, real_replace = os.fsync, raw_archive.replace_file

    def fsync(descriptor: int) -> None:
        kind = "raw" if os.fstat(descriptor).st_ino == segment.stat().st_ino else "gzip"
        steps.append(f"sync {kind}")
        real_fsync(descriptor)

    def replace(source: Path, target: Path) -> None:
        assert segment.exists()
        steps.append("replace")
        real_replace(source, target)

    monkeypatch.setattr(os, "fsync", fsync)
    monkeypatch.setattr(raw_archive, "replace_file", replace)
    monkeypatch.setattr(raw_archive, "fsync_directory", lambda _path: steps.append("sync names"))
    archive = RawArchive(tmp_path, ["events"], RawArchiveConfig(rotate_bytes=16))
    archive.append("events", '{"n":1}')
    archive.flush()
    assert steps == ["sync names", "sync raw"]
    steps.clear()
    archive.append("events", '{"n":2}')
    assert archive.close().healthy
    assert steps[:3] == ["sync raw", "sync gzip", "replace"]
    assert steps[-1] == "sync names"
    assert not segment.exists()
