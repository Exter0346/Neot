"""Kill a real process at chosen points of the archive life cycle and reopen the directory."""

from __future__ import annotations

import gzip
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

import neot
from neot.storage.raw_archive import RawArchive, RawArchiveConfig

KILLED = 23

# Records are 8 bytes with their newline, so every record fills a segment.
PRELUDE = """
import os, sys, threading
from pathlib import Path
from neot.storage import raw_archive
from neot.storage.raw_archive import RawArchive, RawArchiveConfig

def die(*_args, **_kwargs):
    os._exit(23)

def open_archive(rotate_bytes=8, **options):
    return RawArchive(
        Path(sys.argv[1]), ["events"], RawArchiveConfig(rotate_bytes=rotate_bytes, **options)
    )
"""

SCENARIOS = {
    # Dies with half a gzip in the temporary file.
    "during-compression": """
def copy_some(source, target, length):
    target.write(source.read(3))
    target.fileobj.flush()
    die()

raw_archive.shutil.copyfileobj = copy_some
archive = open_archive()
archive.append("events", '{"n":0}')
archive.close()
""",
    "before-replace": """
raw_archive.replace_file = die
archive = open_archive()
archive.append("events", '{"n":0}')
archive.close()
""",
    # Leaves the raw segment beside its complete gzip.
    "between-replace-and-unlink": """
real_replace = raw_archive.replace_file

def replace_then_die(source, target):
    real_replace(source, target)
    die()

raw_archive.replace_file = replace_then_die
archive = open_archive()
archive.append("events", '{"n":0}')
archive.close()
""",
    # Segment 1 is compressed while segment 0 is still waiting for its thread.
    "older-segment-pending": """
real_compress = RawArchive._compress_file

def compress(self, path):
    if path.name == "events_0000.jsonl":
        threading.Event().wait()
    real_compress(self, path)
    die()

RawArchive._compress_file = compress
archive = open_archive()
archive.append("events", '{"n":0}')
archive.append("events", '{"n":1}')
archive.close()
""",
}


def crash(directory: Path, scenario: str) -> None:
    result = subprocess.run(
        [sys.executable, "-c", PRELUDE + scenario, str(directory)],
        env={**os.environ, "PYTHONPATH": str(Path(neot.__file__).parents[1])},
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == KILLED, result.stderr


def stored_numbers(directory: Path) -> list[int]:
    """Read every segment in order and require one copy of each."""

    segments: dict[int, bytes] = {}
    for path in directory.glob("events_*.jsonl*"):
        if ".torn-" in path.name:
            continue
        index = int(path.name.split("_")[1].split(".")[0])
        assert index not in segments, f"segment {index} is stored twice"
        data = path.read_bytes()
        segments[index] = gzip.decompress(data) if path.suffix == ".gz" else data
    text = b"".join(segments[index] for index in sorted(segments))
    return [json.loads(line)["n"] for line in text.splitlines()]


@pytest.mark.parametrize("name", SCENARIOS)
def test_archive_recovers_from_a_killed_process(tmp_path: Path, name: str) -> None:
    logs = tmp_path / "logs"
    crash(logs, SCENARIOS[name])
    written = [0, 1] if name == "older-segment-pending" else [0]

    config = RawArchiveConfig(rotate_bytes=8)
    archive = RawArchive(logs, ["events"], config)
    for number in (7, 8):
        archive.append("events", f'{{"n":{number}}}')
    health = archive.close()
    assert health.healthy, health
    assert stored_numbers(logs) == [*written, 7, 8]
    # Everything is compressed, and nothing blocks the next start.
    assert {path.suffix for path in logs.iterdir()} == {".gz"}
    assert RawArchive(logs, ["events"], config).close().healthy


def test_archive_quarantines_a_record_torn_by_a_killed_process(tmp_path: Path) -> None:
    logs = tmp_path / "logs"
    crash(
        logs,
        """
archive = open_archive(rotate_bytes=1024)
archive.append("events", '{"n":0}')
handle = archive._handles["events"]
handle.write(b'{"n":1,"pay')
handle.flush()
die()
""",
    )
    config = RawArchiveConfig(rotate_bytes=1024)
    archive = RawArchive(logs, ["events"], config)
    archive.append("events", '{"n":2}')
    health = archive.close()
    assert not health.healthy
    assert "11 bytes" in health.errors[0]
    assert stored_numbers(logs) == [0, 2]
    (side,) = logs.glob("*.torn-*")
    assert side.read_bytes() == b'{"n":1,"pay'

    assert RawArchive(logs, ["events"], config).close().healthy
    assert side.exists()
