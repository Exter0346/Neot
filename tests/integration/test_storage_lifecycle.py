from __future__ import annotations

import json
import sqlite3
from pathlib import Path

from neot.storage import DurableWriter, StorageConfig
from neot.storage.raw_archive import RawArchiveConfig


def test_full_storage_lifecycle(tmp_path: Path) -> None:
    writer = DurableWriter.create(
        tmp_path,
        application_config={"experiment": "synthetic"},
        storage_config=StorageConfig(
            flush_interval_seconds=0.01,
            close_timeout_seconds=5.0,
            archive=RawArchiveConfig(rotate_bytes=4096, compress_rotated=False),
        ),
    )
    for index in range(100):
        assert writer.emit("events", {"index": index}, critical=True)
    assert writer.close() == "completed"

    manifest = json.loads((writer.session_dir / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["records_written"] == 100
    assert manifest["logger_error"] is None
    assert manifest["archive_health"]["healthy"]
    rows = sum(
        len(path.read_text(encoding="utf-8").splitlines())
        for path in (writer.session_dir / "logs").glob("events_*.jsonl")
    )
    assert rows == 100
    with sqlite3.connect(writer.session_dir / "ledger.sqlite3") as connection:
        assert connection.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
    assert not list(writer.session_dir.rglob("*.tmp"))
