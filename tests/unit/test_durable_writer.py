from __future__ import annotations

import datetime as dt
import errno
import io
import json
import sqlite3
import threading
import time
from collections.abc import Callable
from pathlib import Path

import pytest

from neot.storage import atomic, durable_writer
from neot.storage.durable_writer import (
    DurableWriter,
    StorageBackpressureError,
    StorageClosedError,
    StorageConfig,
    StorageFailure,
    StorageIntegrityError,
    StorageRecordError,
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


def test_default_channels_are_generic_and_others_must_be_configured(tmp_path: Path) -> None:
    writer = DurableWriter.create(tmp_path, application_config={}, storage_config=config())
    assert writer.config.channels == (
        *("events", "decisions", "orders", "fills", "trades", "market_raw", "health"),
    )
    with pytest.raises(ValueError, match="unknown log channel"):
        writer.emit("signals", {"n": 1})
    writer.close()
    custom = DurableWriter.create(
        tmp_path, application_config={}, storage_config=config(channels=("signals",))
    )
    assert custom.emit("signals", {"n": 1})
    assert custom.close() == "completed"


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
    writer = DurableWriter.create(
        tmp_path, application_config={}, storage_config=config(flush_interval_seconds=1000.0)
    )
    assert writer.emit("trades", trade_payload(), critical=True)
    assert writer.emit("trades", trade_payload(net_pnl=-5.0), critical=True)
    assert writer.close() == "logger_failed"
    manifest = json.loads((writer.session_dir / "manifest.json").read_text(encoding="utf-8"))
    assert "conflicting payload" in manifest["logger_error"]
    # The refused trade does not take the one before it along.
    assert (manifest["records_written"], manifest["dropped_records"]) == (1, 1)


def test_logger_failure_cannot_be_reported_as_completed(tmp_path: Path) -> None:
    writer = DurableWriter.create(tmp_path, application_config={}, storage_config=config())
    writer._set_fatal("synthetic writer failure")
    assert writer.close("completed") == "logger_failed"
    manifest = json.loads((writer.session_dir / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["status"] == "logger_failed"
    assert "synthetic writer failure" in manifest["logger_error"]


def read_manifest(writer: DurableWriter) -> dict[str, object]:
    value = json.loads((writer.session_dir / "manifest.json").read_text(encoding="utf-8"))
    assert isinstance(value, dict)
    return value


def journal_lines(writer: DurableWriter, channel: str) -> list[dict[str, object]]:
    return [
        json.loads(line)
        for path in sorted((writer.session_dir / "logs").glob(f"{channel}_*.jsonl"))
        for line in path.read_text(encoding="utf-8").splitlines()
    ]


def wait_until(condition: Callable[[], bool]) -> None:
    deadline = time.monotonic() + 20.0
    while not condition():
        assert time.monotonic() < deadline, "condition was not reached"
        time.sleep(0.001)


class Gate:
    """Hold the writer thread inside its first archive append until released."""

    def __init__(self, writer: DurableWriter, monkeypatch: pytest.MonkeyPatch) -> None:
        self.entered = threading.Event()
        self.release = threading.Event()
        real_append = writer.archive.append

        def append(channel: str, serialized: str) -> int:
            self.entered.set()
            assert self.release.wait(20.0)
            return real_append(channel, serialized)

        monkeypatch.setattr(writer.archive, "append", append)


def test_every_record_accepted_during_shutdown_is_written(tmp_path: Path) -> None:
    writer = DurableWriter.create(
        tmp_path,
        application_config={},
        storage_config=config(
            archive=RawArchiveConfig(compress_rotated=False), close_timeout_seconds=20.0
        ),
    )
    accepted = [0] * 6
    started = threading.Barrier(len(accepted) + 1)

    def produce(index: int) -> None:
        number = 0
        try:
            while True:
                if writer.emit("events", {"producer": index, "n": number}, critical=index % 2 == 0):
                    accepted[index] += 1
                if number == 0:
                    started.wait(20.0)
                number += 1
        except StorageClosedError:
            return

    producers = [threading.Thread(target=produce, args=(i,)) for i in range(len(accepted))]
    for thread in producers:
        thread.start()
    started.wait(20.0)
    # The producers never pause, so only refusing them lets the queue run empty.
    assert writer.close() == "completed"
    for thread in producers:
        thread.join(20.0)
        assert not thread.is_alive()

    manifest = read_manifest(writer)
    assert manifest["records_written"] == sum(accepted)
    assert manifest["dropped_records"] == 0
    assert len(journal_lines(writer, "events")) == sum(accepted)
    assert writer.queue.empty()


def test_producer_waiting_for_space_is_served_while_new_ones_are_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    writer = DurableWriter.create(
        tmp_path,
        application_config={},
        storage_config=config(
            queue_capacity=1, enqueue_timeout_seconds=20.0, close_timeout_seconds=20.0
        ),
    )
    gate = Gate(writer, monkeypatch)
    assert writer.emit("events", {"n": 0}, critical=True)
    assert gate.entered.wait(20.0)
    assert writer.emit("events", {"n": 1}, critical=True)

    results: list[object] = []
    waiting = threading.Thread(
        target=lambda: results.append(writer.emit("events", {"n": 2}, critical=True))
    )
    closing = threading.Thread(target=lambda: results.append(writer.close()))
    waiting.start()
    wait_until(lambda: writer._active_producers == 1)
    closing.start()
    wait_until(lambda: writer._closing)
    for critical in (False, True):
        with pytest.raises(StorageClosedError):
            writer.emit("events", {"late": True}, critical=critical)
    assert not writer.healthy

    gate.release.set()
    waiting.join(20.0)
    closing.join(20.0)
    assert results == [True, "completed"]
    assert [line["n"] for line in journal_lines(writer, "events")] == [0, 1, 2]


def test_emit_is_refused_once_the_writer_thread_has_stopped(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    writer = DurableWriter.create(tmp_path, application_config={}, storage_config=config())
    real_close = writer.archive.close
    refused: list[bool] = []

    def close_archive() -> object:
        with pytest.raises(StorageClosedError):
            writer.emit("events", {"late": True}, critical=True)
        refused.append(True)
        return real_close()

    monkeypatch.setattr(writer.archive, "close", close_archive)
    assert writer.close() == "completed"
    assert refused == [True]
    assert read_manifest(writer)["dropped_records"] == 0


def test_close_that_overtakes_an_emit_in_progress_refuses_the_record(tmp_path: Path) -> None:
    class ClosingClock(FixedClock):
        close: Callable[[], object] | None = None

        def utcnow(self) -> dt.datetime:
            # emit() reads the clock after its first check and before it queues the record.
            close, self.close = self.close, None
            if close is not None:
                close()
            return super().utcnow()

    clock = ClosingClock()
    writer = DurableWriter.create(
        tmp_path, application_config={}, storage_config=config(), clock=clock
    )
    clock.close = writer.close
    with pytest.raises(StorageClosedError):
        writer.emit("events", {"late": True})
    assert writer.queue.empty()
    assert read_manifest(writer)["status"] == "completed"


def test_records_lost_after_a_fatal_error_are_counted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    writer = DurableWriter.create(tmp_path, application_config={}, storage_config=config())
    gate = Gate(writer, monkeypatch)
    assert writer.emit("trades", {"trade_id": "incomplete"}, critical=True)
    assert gate.entered.wait(20.0)
    for number in range(5):
        assert writer.emit("events", {"n": number})
    assert writer.dropped_records == 0
    gate.release.set()
    writer.thread.join(20.0)
    with pytest.raises(StorageFailure, match="missing fields"):
        writer.emit("events", {"n": 5})
    # The trade reached the journal but not the ledger, so it was not stored completely.
    assert writer.dropped_records == 6
    assert writer.health_snapshot()["dropped_records"] == 6
    assert writer.close() == "logger_failed"
    manifest = read_manifest(writer)
    assert manifest["status"] == "logger_failed"
    assert manifest["records_written"] == 0
    assert manifest["dropped_records"] == 6
    assert "missing fields" in str(manifest["logger_error"])


def test_writer_blocked_on_disk_cannot_hold_up_close(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    writer = DurableWriter.create(
        tmp_path, application_config={}, storage_config=config(close_timeout_seconds=0.1)
    )
    gate = Gate(writer, monkeypatch)
    for number in range(3):
        assert writer.emit("events", {"n": number})
    assert gate.entered.wait(20.0)
    assert writer.close() == "logger_failed"
    manifest = read_manifest(writer)
    assert manifest["dropped_records"] == 3
    assert "did not stop" in str(manifest["logger_error"])
    gate.release.set()
    writer.thread.join(20.0)
    # The manifest is final, so the thread finishes its record and leaves the rest alone.
    assert len(journal_lines(writer, "events")) == 1


# Records count as written only once a flush has made them durable


def emit_many(writer: DurableWriter, count: int, channel: str = "events") -> int:
    """Return how many records were accepted before the writer failed."""

    accepted = 0
    try:
        for number in range(count):
            payload = {**trade_payload(), "trade_id": f"trade-{number}"}
            accepted += writer.emit(channel, payload, critical=True)
    except StorageFailure:
        pass
    return accepted


def ledger_rows(writer: DurableWriter) -> int:
    with sqlite3.connect(writer.session_dir / "ledger.sqlite3") as connection:
        return int(connection.execute("SELECT COUNT(*) FROM closed_trades").fetchone()[0])


def replace_ledger_connection(
    monkeypatch: pytest.MonkeyPatch, factory: type[sqlite3.Connection]
) -> None:
    """Give the writer thread, and nothing else, another connection class."""

    connect = sqlite3.connect

    def patched(path: Path) -> sqlite3.Connection:
        if threading.current_thread().name == "neot-durable-writer":
            return connect(path, factory=factory)
        return connect(path)

    monkeypatch.setattr(durable_writer.sqlite3, "connect", patched)


# A batch is flushed after 1000 records or when the interval ends, which never happens here.
UNTIMED = {"flush_interval_seconds": 1000.0, "archive": RawArchiveConfig(compress_rotated=False)}


def test_written_waits_for_the_flush(tmp_path: Path) -> None:
    writer = DurableWriter.create(
        tmp_path, application_config={}, storage_config=config(**UNTIMED), clock=FixedClock()
    )
    assert writer.emit("events", {"n": 1})
    writer.queue.join()
    snapshot = writer.health_snapshot()
    assert (snapshot["records"], snapshot["bytes"], snapshot["last_write_utc"]) == (0, 0, None)
    assert snapshot["dropped_records"] == 0
    assert writer.close() == "completed"
    snapshot = writer.health_snapshot()
    line = (writer.session_dir / "logs" / "events_0000.jsonl").read_bytes()
    assert (snapshot["records"], snapshot["bytes"]) == (1, len(line))
    assert snapshot["last_write_utc"] == "2026-10-01T12:00:00.000+00:00"


class FullDisk(io.RawIOBase):
    """Take a limited number of bytes and then fail like a full disk."""

    def __init__(self, path: Path, room: int) -> None:
        super().__init__()
        self._stream = path.open("ab", buffering=0)
        self._room = room

    def writable(self) -> bool:
        return True

    def fileno(self) -> int:
        return self._stream.fileno()

    def write(self, data: object) -> int:
        if self._room <= 0:
            raise OSError(errno.ENOSPC, "No space left on device")
        written = self._stream.write(bytes(memoryview(data)[: self._room]))
        self._room -= written
        return written

    def close(self) -> None:
        self._stream.close()
        super().close()


def test_disk_that_fills_up_in_the_last_flush_leaves_nothing_counted_as_written(
    tmp_path: Path,
) -> None:
    writer = DurableWriter.create(tmp_path, application_config={}, storage_config=config(**UNTIMED))
    path = writer.session_dir / "logs" / "events_0000.jsonl"
    writer.archive._handles["events"] = io.BufferedWriter(FullDisk(path, 5_000), 1 << 20)
    accepted = emit_many(writer, 500)
    assert writer.close() == "logger_failed"
    manifest = read_manifest(writer)
    assert accepted == 500
    assert (manifest["records_written"], manifest["dropped_records"]) == (0, 500)
    assert manifest["bytes_written"] == 0
    assert "No space left" in str(manifest["logger_error"])
    assert 0 < path.read_bytes().count(b"\n") < 500


@pytest.mark.parametrize("failing_flush", [1, 2, 3])
@pytest.mark.parametrize("stage", ["sync", "commit"])
def test_only_confirmed_batches_count_as_written(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, stage: str, failing_flush: int
) -> None:
    calls = 0

    def step() -> None:
        nonlocal calls
        calls += 1
        if calls == failing_flush:
            raise OSError(errno.EIO, f"synthetic {stage} failure")

    class Ledger(sqlite3.Connection):
        def commit(self) -> None:
            if stage == "commit":
                step()
            super().commit()

    replace_ledger_connection(monkeypatch, Ledger)
    writer = DurableWriter.create(tmp_path, application_config={}, storage_config=config(**UNTIMED))
    real_flush = writer.archive.flush

    def flush() -> None:
        if stage == "sync" and threading.current_thread() is writer.thread:
            step()
        real_flush()

    monkeypatch.setattr(writer.archive, "flush", flush)
    accepted = emit_many(writer, 2_500, "trades")
    assert writer.close() == "logger_failed"
    manifest = read_manifest(writer)
    # Flushes follow records 1000 and 2000, and shutdown makes the third. A flush after the
    # failed one succeeds here, which must not bring the lost batch back into the count.
    assert manifest["records_written"] == 1_000 * (failing_flush - 1)
    assert manifest["dropped_records"] == accepted - manifest["records_written"]
    assert f"synthetic {stage} failure" in str(manifest["logger_error"])
    assert len(journal_lines(writer, "trades")) >= manifest["records_written"]
    assert ledger_rows(writer) >= manifest["records_written"]


def test_failed_rotation_makes_the_earlier_records_uncertain(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    archive = RawArchiveConfig(rotate_bytes=4_096, compress_rotated=False)
    writer = DurableWriter.create(
        tmp_path,
        application_config={},
        storage_config=config(flush_interval_seconds=1000.0, archive=archive),
    )
    real_sync = writer.archive._flush_handle
    failures = [OSError(errno.EIO, "synthetic rotation failure")]

    def sync(handle: io.BufferedWriter) -> None:
        if failures:
            raise failures.pop()
        real_sync(handle)

    monkeypatch.setattr(writer.archive, "_flush_handle", sync)
    accepted = emit_many(writer, 200)
    assert writer.close() == "logger_failed"
    manifest = read_manifest(writer)
    assert (manifest["records_written"], manifest["dropped_records"]) == (0, accepted)
    assert "synthetic rotation failure" in str(manifest["logger_error"])


def test_rolled_back_ledger_makes_the_earlier_records_uncertain(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    class Ledger(sqlite3.Connection):
        def execute(self, sql: str, parameters: object = (), /) -> sqlite3.Cursor:
            if sql.startswith("INSERT") and parameters[0] == "trade-20":
                self.rollback()  # SQLite does this by itself when the disk is full.
                raise sqlite3.OperationalError("database or disk is full")
            return super().execute(sql, parameters)

    replace_ledger_connection(monkeypatch, Ledger)
    writer = DurableWriter.create(tmp_path, application_config={}, storage_config=config(**UNTIMED))
    accepted = emit_many(writer, 50, "trades")
    assert writer.close() == "logger_failed"
    manifest = read_manifest(writer)
    assert (manifest["records_written"], manifest["dropped_records"]) == (0, accepted)
    assert ledger_rows(writer) == 0


def test_flush_that_ends_after_close_gave_up_does_not_change_the_final_count(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    writer = DurableWriter.create(
        tmp_path,
        application_config={},
        storage_config=config(close_timeout_seconds=0.1, flush_interval_seconds=1000.0),
    )
    real_flush = writer.archive.flush
    entered, release = threading.Event(), threading.Event()

    def flush() -> None:
        entered.set()
        assert release.wait(20.0)
        real_flush()

    monkeypatch.setattr(writer.archive, "flush", flush)
    for number in range(3):
        assert writer.emit("events", {"n": number})
    assert writer.close() == "logger_failed"
    assert entered.wait(20.0)
    release.set()
    writer.thread.join(20.0)
    assert not writer.thread.is_alive()
    manifest = read_manifest(writer)
    assert (manifest["records_written"], manifest["dropped_records"]) == (0, 3)
    assert (writer.written, writer.dropped_records) == (0, 3)


def test_archive_failure_during_close_is_recorded(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    writer = DurableWriter.create(tmp_path, application_config={}, storage_config=config())

    def fail() -> object:
        raise OSError("synthetic full disk")

    monkeypatch.setattr(writer.archive, "close", fail)
    assert writer.close() == "logger_failed"
    assert "synthetic full disk" in str(read_manifest(writer)["logger_error"])


def test_full_queue_drops_are_visible_and_critical_ones_raise(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    writer = DurableWriter.create(
        tmp_path,
        application_config={},
        storage_config=config(queue_capacity=1, enqueue_timeout_seconds=0.0),
    )
    gate = Gate(writer, monkeypatch)
    assert writer.emit("events", {"n": 0})
    assert gate.entered.wait(20.0)
    assert writer.emit("events", {"n": 1})
    assert not writer.emit("events", {"n": 2})
    with pytest.raises(StorageBackpressureError):
        writer.emit("events", {"n": 3}, critical=True)
    assert writer.dropped_records == 2
    gate.release.set()
    assert writer.close() == "completed"
    manifest = read_manifest(writer)
    assert (manifest["records_written"], manifest["dropped_records"]) == (2, 2)


@pytest.mark.parametrize("bad", [object(), "\ud800"], ids=["object", "surrogate"])
def test_critical_record_that_is_not_json_raises(tmp_path: Path, bad: object) -> None:
    writer = DurableWriter.create(tmp_path, application_config={}, storage_config=config())
    with pytest.raises(StorageRecordError, match="critical record"):
        writer.emit("events", {"value": bad}, critical=True)
    assert not writer.emit("events", {"value": bad})
    assert writer.close() == "completed"
    assert read_manifest(writer)["rejected_records"] == 2


@pytest.mark.parametrize(
    "damage",
    [b"{trunc", b"[]", b"\xff\xfe", b'{"session_name":"other"}', None],
    ids=["truncated", "not-an-object", "not-text", "other-session", "missing"],
)
def test_damaged_manifest_is_kept_aside_and_never_silently_replaced(
    tmp_path: Path, damage: bytes | None
) -> None:
    writer = DurableWriter.create(
        tmp_path, application_config={}, storage_config=config(), session_name="session-1"
    )
    path = writer.session_dir / "manifest.json"
    created = read_manifest(writer)["created_utc"]
    if damage is None:
        path.unlink()
    else:
        path.write_bytes(damage)
    with pytest.raises(StorageIntegrityError, match=r"manifest\.json"):
        writer.update_manifest(note="x")

    kept = [item.read_bytes() for item in writer.session_dir.glob("manifest.damaged-*.json")]
    assert kept == ([] if damage is None else [damage])
    manifest = read_manifest(writer)
    assert (manifest["session_name"], manifest["created_utc"]) == ("session-1", created)
    assert manifest["note"] == "x"
    assert "manifest.json" in str(manifest["manifest_damage"])
    assert manifest["status"] == "logger_failed"
    with pytest.raises(StorageFailure):
        writer.emit("events", {"n": 1})
    assert writer.close() == "logger_failed"
    assert read_manifest(writer)["status"] == "logger_failed"


def test_manifest_damaged_before_close_cannot_end_as_completed(tmp_path: Path) -> None:
    writer = DurableWriter.create(
        tmp_path, application_config={}, storage_config=config(), session_name="session-1"
    )
    (writer.session_dir / "manifest.json").write_bytes(b"")
    assert writer.close() == "logger_failed"
    manifest = read_manifest(writer)
    assert manifest["status"] == "logger_failed"
    assert manifest["session_name"] == "session-1"
    assert len(list(writer.session_dir.glob("manifest.damaged-*.json"))) == 1


def test_locked_manifest_is_reported_and_leaves_an_emergency_report(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    writer = DurableWriter.create(tmp_path, application_config={}, storage_config=config())
    real_replace = atomic.os.replace

    def replace(source: Path, target: Path) -> None:
        if Path(target).name == "manifest.json":
            raise PermissionError("synthetic sharing violation")
        real_replace(source, target)

    monkeypatch.setattr(atomic.os, "replace", replace)
    monkeypatch.setattr(atomic, "_LOCKED_BACKOFF_SECONDS", ())
    assert writer.close() == "logger_failed"
    report = json.loads(
        (writer.session_dir / "reports" / "integrity_failure.json").read_text(encoding="utf-8")
    )
    assert "manifest" in report["logger_error"]


@pytest.mark.parametrize(
    "name",
    [
        "api_key",
        "apiKey",
        "API KEY",
        "binance_api_key",
        "X-MBX-APIKEY",
        "secretKey",
        "api_secret_key",
        "passphrase",
        "Password",
        "accessToken",
        "token",
        "Authorization",
        "signature",
        "privateKey",
    ],
)
def test_credential_like_names_are_refused_at_any_depth(tmp_path: Path, name: str) -> None:
    writer = DurableWriter.create(tmp_path, application_config={}, storage_config=config())
    nested = {"request": [{"headers": {name: "must-not-be-written"}}]}
    with pytest.raises(StorageIntegrityError, match="credential-like"):
        writer.emit("events", nested)
    with pytest.raises(StorageIntegrityError, match="credential-like"):
        writer.save_checkpoint(nested)
    with pytest.raises(StorageIntegrityError, match="credential-like"):
        writer.update_manifest(**{name: "must-not-be-written"})
    with pytest.raises(StorageIntegrityError, match="credential-like"):
        writer.write_json_report("report.json", nested)
    assert writer.close() == "completed"
    for path in writer.session_dir.rglob("*"):
        assert path.is_dir() or b"must-not-be-written" not in path.read_bytes()


CREDENTIAL_NAMES = (
    *("token", "tokens", "access_token", "access_tokens", "refresh_token", "refresh_token_v2"),
    *("id_token", "IDToken", "auth_token", "OAuthToken", "X-Auth-Token", "bearer"),
    *("api_key", "apiKeys", "APIKey", "apikey", "api_key_2", "x_mbx_apikey", "aws_access_key"),
    *("secret", "secret_key", "clientSecret", "private_key", "listen_key", "listenKey"),
    *("listenkey", "LISTENKEY", "password", "user_passwords", "passwd", "pwd", "passphrase"),
    *("X-Signature", "Proxy-Authorization", "cookie", "Set-Cookie", "cookies", "jwt"),
)
ORDINARY_NAMES = (
    *("quote_token", "base_token", "baseToken", "next_page_token", "token_symbol", "token_count"),
    *("signature_valid", "secretariat", "tokenized", "authorization_status", "password_policy"),
    *("keyboard", "seed", "key", "auth", "access", "symbol", "trade_id", "2", "_", "\u20ac"),
)


def test_credential_check_compares_whole_names_and_words(tmp_path: Path) -> None:
    writer = DurableWriter.create(tmp_path, application_config={}, storage_config=config())
    for name in CREDENTIAL_NAMES:
        # Also for a record that is not critical, and without stopping the writer.
        with pytest.raises(StorageIntegrityError, match="credential-like") as caught:
            writer.emit("events", {name: "must-not-be-written"})
        assert "must-not-be-written" not in str(caught.value)
    assert writer.emit("events", dict.fromkeys(ORDINARY_NAMES, "kept"))
    assert writer.close() == "completed"
    (line,) = journal_lines(writer, "events")
    assert set(ORDINARY_NAMES) < set(line)
