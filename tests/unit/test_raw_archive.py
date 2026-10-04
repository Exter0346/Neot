from __future__ import annotations

import gzip
from pathlib import Path

import pytest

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
