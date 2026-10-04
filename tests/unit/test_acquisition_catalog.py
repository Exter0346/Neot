from __future__ import annotations

import datetime as dt
import json
from dataclasses import replace
from pathlib import Path

import pytest

from neot.data.acquisition.catalog import (
    ArtifactDescriptor,
    AtomicCatalog,
    CatalogEntry,
    CatalogIntegrityError,
    SealedRange,
    SealedRangeGuard,
    SealedRangeViolation,
    dates_in_text,
    safe_relative_path,
)


def artifact(**changes: object) -> ArtifactDescriptor:
    values: dict[str, object] = {
        "source_id": "binance_public",
        "revision": "v1",
        "remote_path": "BTCUSDT/trades-2026-09-01.zip",
        "url": "https://example.test/trades.zip",
        "expected_bytes": 10,
    }
    values.update(changes)
    return ArtifactDescriptor(**values)  # type: ignore[arg-type]


def entry(**changes: object) -> CatalogEntry:
    values: dict[str, object] = {
        "source_id": "binance_public",
        "revision": "v1",
        "remote_path": "BTCUSDT/trades-2026-09-01.zip",
        "sha256": "a" * 64,
        "bytes": 10,
        "object_key": f"objects_sha256/aa/{'a' * 64}",
        "quality_key": "quality_source/binance_public/v1/BTCUSDT/trades.zip",
        "audit_receipt_key": "receipts/audit/binance_public/id.json",
    }
    values.update(changes)
    return CatalogEntry(**values)  # type: ignore[arg-type]


def test_safe_relative_path_rejects_traversal_and_absolute_paths() -> None:
    assert safe_relative_path(r"BTCUSDT\2026-09-01.zip").as_posix() == "BTCUSDT/2026-09-01.zip"
    for unsafe in ("../secret", "/absolute", r"..\secret"):
        with pytest.raises(ValueError, match="unsafe"):
            safe_relative_path(unsafe)


def test_dates_in_text_supports_dashed_and_compact_days() -> None:
    assert dates_in_text("x-2026-09-01-y_20260902.zip") == (
        dt.date(2026, 9, 1),
        dt.date(2026, 9, 2),
    )
    assert dates_in_text("invalid-2026-99-99.zip") == ()


def test_sealed_guard_rejects_path_date_and_half_open_period() -> None:
    guard = SealedRangeGuard(
        (SealedRange("historical", dt.date(2023, 10, 15), dt.date(2023, 12, 10)),)
    )
    with pytest.raises(SealedRangeViolation, match="historical"):
        guard.ensure_allowed(
            artifact(remote_path="BTCUSDT/trades-20231101.zip", expected_bytes=None)
        )
    with pytest.raises(SealedRangeViolation, match="historical"):
        guard.ensure_allowed(
            artifact(
                remote_path="undated.zip",
                period_start=dt.date(2023, 12, 9),
                period_end_exclusive=dt.date(2023, 12, 11),
            )
        )
    guard.ensure_allowed(
        artifact(
            remote_path="undated.zip",
            period_start=dt.date(2023, 12, 10),
            period_end_exclusive=dt.date(2023, 12, 11),
        )
    )


def test_sealed_guard_fails_closed_when_period_cannot_be_resolved() -> None:
    guard = SealedRangeGuard((SealedRange("protected", dt.date(2026, 1, 1), dt.date(2026, 2, 1)),))
    with pytest.raises(SealedRangeViolation, match="cannot prove"):
        guard.ensure_allowed(artifact(remote_path="undated.zip"))


def test_descriptor_validates_checksums_and_period_contract() -> None:
    with pytest.raises(ValueError, match="expected_sha256"):
        artifact(expected_sha256="not-a-hash")
    with pytest.raises(ValueError, match="supplied together"):
        artifact(period_start=dt.date(2026, 1, 1))


def test_atomic_catalog_is_idempotent_sorted_and_leaves_no_temp(tmp_path: Path) -> None:
    fixed = dt.datetime(2026, 10, 4, 12, 0, tzinfo=dt.UTC)
    catalog = AtomicCatalog(tmp_path / "catalog.json", clock=lambda: fixed)
    second = entry(remote_path="ETHUSDT/trades-2026-09-02.zip", sha256="b" * 64)
    first = entry()
    assert catalog.record(second)
    assert catalog.record(first)
    assert not catalog.record(first)
    value = json.loads(catalog.path.read_text(encoding="utf-8"))
    assert value["generation"] == 2
    assert list(value["entries"]) == sorted(value["entries"])
    assert value["updated_at"] == fixed.isoformat()
    assert not list(tmp_path.glob("*.tmp"))


def test_catalog_rejects_identity_reassignment(tmp_path: Path) -> None:
    catalog = AtomicCatalog(tmp_path / "catalog.json")
    original = entry()
    catalog.record(original)
    with pytest.raises(CatalogIntegrityError, match="different content"):
        catalog.record(replace(original, sha256="c" * 64))


def test_catalog_rejects_malformed_existing_state(tmp_path: Path) -> None:
    path = tmp_path / "catalog.json"
    path.write_text('{"schema":"wrong","entries":{}}', encoding="utf-8")
    with pytest.raises(CatalogIntegrityError, match="unsupported"):
        AtomicCatalog(path).load()
