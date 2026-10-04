from __future__ import annotations

import datetime as dt
import json
import sqlite3
from pathlib import Path

import pytest

from neot.storage.durable_writer import (
    DurableWriter,
    StorageClosedError,
    StorageConfig,
    StorageIntegrityError,
    sanitize_json_value,
)
from neot.storage.raw_archive import RawArchiveConfig


class FixedClock:
    def __init__(self) -> None:
        self.current = dt.datetime(2026, 10, 1, 12, 0, tzinfo=dt.UTC)

    def utcnow(self) -> dt.datetime:
        return self.current

    def monotonic(self) -> float:
        return 1.0


def config(**changes: object) -> StorageConfig:
    values: dict[str, object] = {
        "archive": RawArchiveConfig(rotate_bytes=1024, compress_rotated=False),
        "flush_interval_seconds": 0.01,
        "close_timeout_seconds": 5.0,
    }
    values.update(changes)
    return StorageConfig(**values)


def trade_payload(net_pnl: float = 1.0) -> dict[str, object]:
    return {
        "trade_id": "trade-1",
        "agent_id": "agent-1",
        "symbol": "BTCUSDT",
        "side": "LONG",
        "opened_ts_ms": 1,
        "closed_ts_ms": 2,
        "entry_price": 100.0,
        "exit_price": 101.0,
        "quantity": 1.0,
        "leverage": 2.0,
        "margin": 50.0,
        "gross_pnl": 1.0,
        "net_pnl": net_pnl,
        "fees": 0.1,
        "funding_pnl": 0.0,
        "max_favorable_pct": 1.2,
        "max_adverse_pct": -0.2,
        "hold_seconds": 60.0,
        "exit_reason": "target",
    }


def test_non_finite_values_become_null() -> None:
    clean, count = sanitize_json_value({"threshold": float("inf"), "nested": [float("nan"), 1.0]})
    assert count == 2
    assert isinstance(clean, dict)
    assert clean["threshold"] is None
    assert clean["nested"][0] is None
    json.dumps(clean, allow_nan=False)


def test_unsupported_values_and_non_string_keys_are_rejected() -> None:
    with pytest.raises(TypeError, match="unsupported"):
        sanitize_json_value(object())
    with pytest.raises(TypeError, match="keys"):
        sanitize_json_value({1: "bad"})


def test_create_uses_injected_root_and_safe_manifest(tmp_path: Path) -> None:
    writer = DurableWriter.create(
        tmp_path,
        application_config={"mode": "test"},
        storage_config=config(),
        clock=FixedClock(),
        session_name="fixed-session",
    )
    manifest = json.loads((writer.session_dir / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["session_name"] == "fixed-session"
    assert str(tmp_path) not in json.dumps(manifest)
    assert writer.close("stopped") == "stopped"


def test_duplicate_session_name_is_not_overwritten(tmp_path: Path) -> None:
    writer = DurableWriter.create(
        tmp_path,
        application_config={},
        storage_config=config(),
        session_name="same",
    )
    with pytest.raises(FileExistsError):
        DurableWriter.create(
            tmp_path,
            application_config={},
            storage_config=config(),
            session_name="same",
        )
    writer.close()


def test_credential_fields_are_never_persisted(tmp_path: Path) -> None:
    with pytest.raises(StorageIntegrityError, match="credential-like"):
        DurableWriter.create(
            tmp_path,
            application_config={"exchange": {"api_key": "must-not-be-written"}},
            storage_config=config(),
        )
    assert not list(tmp_path.rglob("*"))

    writer = DurableWriter.create(tmp_path, application_config={}, storage_config=config())
    with pytest.raises(StorageIntegrityError, match="credential-like"):
        writer.emit("events", {"access-token": "must-not-be-written"})
    assert writer.close() == "completed"
    journal = writer.session_dir / "logs" / "events_0000.jsonl"
    assert not journal.exists() or "must-not-be-written" not in journal.read_text(encoding="utf-8")


def test_bad_record_is_rejected_without_killing_writer(tmp_path: Path) -> None:
    writer = DurableWriter.create(tmp_path, application_config={}, storage_config=config())
    assert not writer.emit("decisions", {"bad": object()})
    assert writer.emit("decisions", {"good": 7})
    assert writer.close() == "completed"
    manifest = json.loads((writer.session_dir / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["rejected_records"] == 1
    assert manifest["records_written"] == 1
    lines = (writer.session_dir / "logs" / "decisions_0000.jsonl").read_text(encoding="utf-8")
    assert '"good":7' in lines


def test_checkpoint_and_report_are_strict_atomic_json(tmp_path: Path) -> None:
    writer = DurableWriter.create(tmp_path, application_config={}, storage_config=config())
    writer.save_checkpoint({"value": float("nan")})
    assert writer.write_emergency_report(reason="test", value=float("inf"))
    checkpoint = json.loads(
        (writer.session_dir / "checkpoints" / "latest.json").read_text(encoding="utf-8")
    )
    report = json.loads(
        (writer.session_dir / "reports" / "integrity_failure.json").read_text(encoding="utf-8")
    )
    assert checkpoint["value"] is None
    assert report["value"] is None
    assert not list(writer.session_dir.rglob("*.tmp"))
    writer.close("stopped")


def test_report_path_traversal_is_rejected(tmp_path: Path) -> None:
    writer = DurableWriter.create(tmp_path, application_config={}, storage_config=config())
    with pytest.raises(ValueError, match="basename"):
        writer.write_json_report("../escape.json", {"bad": True})
    writer.close("stopped")


def test_emit_after_close_is_rejected(tmp_path: Path) -> None:
    writer = DurableWriter.create(tmp_path, application_config={}, storage_config=config())
    writer.close()
    with pytest.raises(StorageClosedError):
        writer.emit("events", {"late": True})


def test_close_is_idempotent_and_health_is_fail_closed(tmp_path: Path) -> None:
    writer = DurableWriter.create(tmp_path, application_config={}, storage_config=config())
    assert writer.healthy
    assert writer.close("stopped") == "stopped"
    assert writer.close("completed") == "stopped"
    health = writer.health_snapshot()
    assert health["closed"]
    assert not health["healthy"]


def test_trade_ledger_accepts_idempotent_retry(tmp_path: Path) -> None:
    writer = DurableWriter.create(tmp_path, application_config={}, storage_config=config())
    payload = trade_payload()
    assert writer.emit("trades", payload, critical=True)
    assert writer.emit("trades", payload, critical=True)
    assert writer.close() == "completed"
    with sqlite3.connect(writer.session_dir / "ledger.sqlite3") as connection:
        count = connection.execute("SELECT COUNT(*) FROM closed_trades").fetchone()[0]
    assert count == 1


def test_trade_ledger_conflict_fails_writer(tmp_path: Path) -> None:
    writer = DurableWriter.create(tmp_path, application_config={}, storage_config=config())
    assert writer.emit("trades", trade_payload(), critical=True)
    assert writer.emit("trades", trade_payload(net_pnl=-5.0), critical=True)
    assert writer.close() == "logger_failed"
    manifest = json.loads((writer.session_dir / "manifest.json").read_text(encoding="utf-8"))
    assert "conflicting payload" in manifest["logger_error"]


def test_logger_failure_cannot_be_reported_as_completed(tmp_path: Path) -> None:
    writer = DurableWriter.create(tmp_path, application_config={}, storage_config=config())
    writer._set_fatal("synthetic writer failure")
    assert writer.close("completed") == "logger_failed"
    manifest = json.loads((writer.session_dir / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["status"] == "logger_failed"
    assert "synthetic writer failure" in manifest["logger_error"]
