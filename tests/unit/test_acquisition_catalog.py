from __future__ import annotations

import datetime as dt
import json
import os
import threading
from dataclasses import asdict, replace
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
        "verification": "sha256",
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
    guard = SealedRangeGuard((SealedRange("historical", dt.date(2020, 1, 1), dt.date(2020, 2, 1)),))
    with pytest.raises(SealedRangeViolation, match="historical"):
        guard.ensure_allowed(
            artifact(remote_path="BTCUSDT/trades-20200115.zip", expected_bytes=None)
        )
    with pytest.raises(SealedRangeViolation, match="historical"):
        guard.ensure_allowed(
            artifact(
                remote_path="undated.zip",
                period_start=dt.date(2020, 1, 31),
                period_end_exclusive=dt.date(2020, 2, 2),
            )
        )
    guard.ensure_allowed(
        artifact(
            remote_path="undated.zip",
            period_start=dt.date(2020, 2, 1),
            period_end_exclusive=dt.date(2020, 2, 2),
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


def test_identity_parts_cannot_run_into_each_other() -> None:
    for changes in (
        {"source_id": "a@b"},
        {"source_id": "a\\b"},
        {"revision": "v1:x"},
        {"revision": "../v1"},
        {"url": "https:///no-host"},
    ):
        with pytest.raises(ValueError, match=r"source_id|unsafe|host"):
            artifact(**changes)


SEPTEMBER_BLOCK = SealedRangeGuard(
    (SealedRange("sealed", dt.date(2026, 9, 10), dt.date(2026, 9, 20)),)
)


@pytest.mark.parametrize(
    "remote_path",
    [
        "BTCUSDT-2026-09-15.zip",
        "BTCUSDT-20260915.zip",
        "BTCUSDT-20260915123000.zip",
        "2026/09/15/BTCUSDT.zip",
        "2026/09/15.zip",
        "BTCUSDT-2026-09-01_2026-09-30.zip",
        "BTCUSDT/20260901-20260930.csv",
        "BTCUSDT-2026-09.zip",
        "BTCUSDT-202609.zip",
        "2026-10-01/BTCUSDT-2026-09.zip",
        "2026-09-01/BTCUSDT-2026-09.zip",
        "2026-09-01/2026-09-30.zip",
    ],
)
@pytest.mark.parametrize("declared", [True, False])
def test_named_dates_that_reach_a_sealed_range_are_refused(
    remote_path: str, declared: bool
) -> None:
    # A declaration cannot overrule what the name itself says.
    period = (dt.date(2026, 8, 1), dt.date(2026, 8, 2)) if declared else (None, None)
    item = artifact(remote_path=remote_path, period_start=period[0], period_end_exclusive=period[1])
    with pytest.raises(SealedRangeViolation, match="overlaps sealed"):
        SEPTEMBER_BLOCK.ensure_allowed(item)


@pytest.mark.parametrize(
    "remote_path",
    [
        "BTCUSDT.zip",
        "2026-10-01/BTCUSDT.zip",
        "2026-10-01/BTCUSDT-2026.zip",
        "BTCUSDT-2026-2026-10-01.zip",
        "BTCUSDT-2026-09-01_09-30.zip",
        "BTCUSDT-2026-09-01_30.zip",
        "BTCUSDT-20260901to30.zip",
        "BTCUSDT-0901-20260930.zip",
        "BTCUSDT-2026-Q3.zip",
        "BTCUSDT-2026-08.zip",
        "BTCUSDT-2026-08-01_2026-08-03.zip",
        "BTCUSDT-2026-99-99.zip",
    ],
)
def test_name_without_exactly_one_day_needs_a_declared_period(remote_path: str) -> None:
    with pytest.raises(SealedRangeViolation, match="cannot prove"):
        SEPTEMBER_BLOCK.ensure_allowed(artifact(remote_path=remote_path))
    declared = artifact(
        remote_path=remote_path,
        period_start=dt.date(2026, 8, 1),
        period_end_exclusive=dt.date(2026, 8, 2),
    )
    SEPTEMBER_BLOCK.ensure_allowed(declared)
    relaxed = SealedRangeGuard(SEPTEMBER_BLOCK.ranges, require_resolved_period=False)
    relaxed.ensure_allowed(artifact(remote_path=remote_path))
    SealedRangeGuard().ensure_allowed(artifact(remote_path=remote_path))


@pytest.mark.parametrize(
    "remote_path",
    [
        "BTCUSDT-trades-2026-09-01.zip",
        "BTCUSDT2026-09-20.csv.gz",
        "BTCUSDT-1m-20260901T000000Z.csv",
        "2026-09/BTCUSDT-2026-09-01.zip",
        "2026/09/BTCUSDT-2026-09-01.zip",
        "2026-09-01/BTCUSDT-2026-09-01.zip",
        "2026/09/01.zip",
    ],
)
def test_name_with_exactly_one_open_day_needs_no_declaration(remote_path: str) -> None:
    SEPTEMBER_BLOCK.ensure_allowed(artifact(remote_path=remote_path))


@pytest.mark.parametrize("directory", ["2026-09", "2026-08_2026-10", "20260901-20260930"])
def test_partition_directory_may_contain_the_declared_day(directory: str) -> None:
    period = {"period_start": dt.date(2026, 9, 1), "period_end_exclusive": dt.date(2026, 9, 2)}
    SEPTEMBER_BLOCK.ensure_allowed(artifact(remote_path=f"{directory}/BTCUSDT.zip", **period))
    with pytest.raises(SealedRangeViolation, match="overlaps"):
        SEPTEMBER_BLOCK.ensure_allowed(artifact(remote_path=f"{directory}/BTCUSDT.zip"))


@pytest.mark.parametrize(
    ("url", "message"),
    [
        ("https://data.test/BTCUSDT-2026-09-15.zip", "overlaps"),
        ("https://data.test/BTCUSDT-2026%2D09%2D15.zip", "overlaps"),
        ("https://data.test/2026-09/BTCUSDT.zip", "overlaps"),
        ("https://data.test/get?from=2026-09-01&to=2026-09-30", "overlaps"),
        ("https://data.test/BTCUSDT-2026-08-02.zip", "cannot prove"),
        ("https://data.test/BTCUSDT-2026.zip", "cannot prove"),
    ],
)
def test_url_is_read_as_well_as_the_path(url: str, message: str) -> None:
    item = artifact(remote_path="BTCUSDT-2026-08-01.zip", url=url)
    with pytest.raises(SealedRangeViolation, match=message):
        SEPTEMBER_BLOCK.ensure_allowed(item)


def test_signature_date_in_a_query_does_not_widen_the_period() -> None:
    url = "https://data.test/BTCUSDT-2026-08-01.zip?X-Date=20261227T000000Z"
    SEPTEMBER_BLOCK.ensure_allowed(artifact(remote_path="BTCUSDT-2026-08-01.zip", url=url))


def test_instances_of_one_catalog_file_do_not_lose_entries(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    paths = [tmp_path / "catalog.json", Path("catalog.json"), tmp_path / "." / "catalog.json"]
    if os.name == "nt":
        paths.append(Path(str(tmp_path).upper()) / "CATALOG.JSON")
    ready = threading.Barrier(len(paths))
    failures: list[Exception] = []

    def write(worker: int, path: Path) -> None:
        catalog = AtomicCatalog(path)
        ready.wait()
        try:
            for index in range(20):
                assert catalog.record(entry(remote_path=f"{worker}/{index}.zip"))
        except Exception as exc:
            failures.append(exc)

    threads = [
        threading.Thread(target=write, args=(worker, path)) for worker, path in enumerate(paths)
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert not failures
    value = AtomicCatalog(paths[0]).load()
    assert isinstance(value["entries"], dict)
    assert len(value["entries"]) == value["generation"] == 20 * len(paths)


@pytest.mark.parametrize("refusals", [3, 1000])
def test_locked_catalog_file_is_retried_a_bounded_number_of_times(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, refusals: int
) -> None:
    catalog = AtomicCatalog(tmp_path / "catalog.json")
    catalog.record(entry())
    before = catalog.path.read_bytes()
    real_replace = os.replace
    attempts: list[int] = []

    def replace_when_free(source: Path, destination: Path) -> None:
        attempts.append(1)
        if len(attempts) <= refusals:
            raise PermissionError("the file is open elsewhere")
        real_replace(source, destination)

    monkeypatch.setattr(os, "replace", replace_when_free)
    monkeypatch.setattr("time.sleep", lambda _: None)
    second = entry(remote_path="second.zip")
    if refusals == 3:
        assert catalog.record(second)
        assert len(attempts) == 4
    else:
        with pytest.raises(CatalogIntegrityError, match="cannot be written"):
            catalog.record(second)
        assert len(attempts) < 20
        assert catalog.path.read_bytes() == before
    assert not list(tmp_path.glob("*.tmp"))


@pytest.mark.parametrize("content", [b"{", b"[]", b"\xff\xfe", b""])
def test_unreadable_catalog_is_a_typed_error(tmp_path: Path, content: bytes) -> None:
    path = tmp_path / "catalog.json"
    path.write_bytes(content)
    with pytest.raises(CatalogIntegrityError, match="cannot be read"):
        AtomicCatalog(path).record(entry())
    assert path.read_bytes() == content


def test_malformed_catalog_entry_is_a_typed_error(tmp_path: Path) -> None:
    catalog = AtomicCatalog(tmp_path / "catalog.json")
    catalog.record(entry())
    value = json.loads(catalog.path.read_text(encoding="utf-8"))
    del value["entries"][entry().identity]["bytes"]
    catalog.path.write_text(json.dumps(value), encoding="utf-8")
    with pytest.raises(CatalogIntegrityError, match="malformed catalog entry"):
        catalog.record(entry())


def test_same_content_adds_metadata_and_never_loses_it(tmp_path: Path) -> None:
    catalog = AtomicCatalog(tmp_path / "catalog.json")
    plain = entry(quality_key=None, unverified_key="unverified_source/x", verification="none")
    assert catalog.record(plain)
    assert catalog.record(replace(plain, etag="seen"))
    assert not catalog.record(plain)

    verified = entry(audit_receipt_key="receipts/audit/binance_public/later.json")
    assert catalog.record(verified)
    assert not catalog.record(plain)
    entries = catalog.load()["entries"]
    assert isinstance(entries, dict)
    assert entries == {verified.identity: asdict(replace(verified, etag="seen"))}


def test_quality_key_requires_verified_content() -> None:
    for changes in (
        {"verification": "none"},
        {"verification": "size"},
        {"quality_key": None},
        {"quality_key": None, "unverified_key": "unverified_source/x"},
        {"unverified_key": "unverified_source/x"},
    ):
        with pytest.raises(ValueError, match=r"quality key|verification level"):
            entry(**changes)


def test_rebuild_replaces_the_catalog(tmp_path: Path) -> None:
    catalog = AtomicCatalog(tmp_path / "catalog.json")
    catalog.record(entry(remote_path="old.zip"))
    kept = entry(remote_path="kept.zip")
    catalog.rebuild({kept.identity: kept})
    assert catalog.load()["entries"] == {kept.identity: asdict(kept)}
