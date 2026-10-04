from __future__ import annotations

import datetime as dt
import hashlib
import io
import json
import zipfile
from collections.abc import Mapping
from pathlib import Path
from types import TracebackType
from typing import Self

import pytest

from neot.data.acquisition.audit import AuditPolicy, AuditResult, audit_artifact
from neot.data.acquisition.catalog import ArtifactDescriptor, SealedRange, SealedRangeGuard
from neot.data.acquisition.content_store import ContentAddressedStore, PromotionError
from neot.data.acquisition.http import HttpRequest, HttpResponse, RetryPolicy


def zip_bytes(name: str = "trades.csv", body: bytes = b"ts,price\n1,100\n") -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        archive.writestr(name, body)
    return buffer.getvalue()


class OneResponse:
    def __init__(self, body: bytes, etag: str = "etag-1") -> None:
        self.body = io.BytesIO(body)
        self.status = 200
        self.headers: Mapping[str, str] = {"ETag": etag}

    def read(self, size: int = -1) -> bytes:
        return self.body.read(size)

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        return None


class OneTransport:
    def __init__(self, body: bytes) -> None:
        self.body = body
        self.calls = 0

    def open(self, request: HttpRequest) -> HttpResponse:
        self.calls += 1
        return OneResponse(self.body)


def descriptor(
    data: bytes, remote_path: str = "BTCUSDT/trades-2026-09-01.zip"
) -> ArtifactDescriptor:
    return ArtifactDescriptor(
        source_id="binance_public",
        revision="v1",
        remote_path=remote_path,
        url="https://example.test/archive.zip",
        expected_bytes=len(data),
        expected_sha256=hashlib.sha256(data).hexdigest(),
        expected_md5=hashlib.md5(data, usedforsecurity=False).hexdigest(),
        expected_etag="etag-1",
    )


def test_valid_zip_passes_crc_and_structure_audit(tmp_path: Path) -> None:
    path = tmp_path / "valid.zip"
    path.write_bytes(zip_bytes())
    result = audit_artifact(path)
    assert result.passed
    assert result.members == 1
    assert result.sample_header == "ts,price"


def test_malformed_and_unsafe_archives_fail(tmp_path: Path) -> None:
    malformed = tmp_path / "bad.zip"
    malformed.write_bytes(b"not a zip")
    assert audit_artifact(malformed).errors == ("invalid_zip",)

    unsafe = tmp_path / "unsafe.zip"
    unsafe.write_bytes(zip_bytes("../escape.csv"))
    result = audit_artifact(unsafe)
    assert not result.passed
    assert "unsafe_archive_member_path" in result.errors


def test_archive_expansion_limit_is_enforced(tmp_path: Path) -> None:
    path = tmp_path / "large.zip"
    path.write_bytes(zip_bytes(body=b"0" * 10_000))
    result = audit_artifact(path, policy=AuditPolicy(max_uncompressed_bytes=100))
    assert "uncompressed_size_limit_exceeded" in result.errors


def test_failed_audit_cannot_be_promoted(tmp_path: Path) -> None:
    data = b"broken"
    item = descriptor(data)
    store = ContentAddressedStore(tmp_path, guard=SealedRangeGuard())
    store.initialize()
    store.quarantine_path(item).parent.mkdir(parents=True)
    store.quarantine_path(item).write_bytes(data)
    failed = AuditResult("FAIL", "zip", len(data), "a" * 64, "b" * 32, ("bad",), ())
    with pytest.raises(PromotionError, match="audit rejected"):
        store.promote(item, failed)


def test_pipeline_promotes_via_content_addressed_copy_and_atomic_catalog(tmp_path: Path) -> None:
    data = zip_bytes()
    item = descriptor(data)
    store = ContentAddressedStore(tmp_path, guard=SealedRangeGuard())
    result = store.acquire(
        item,
        transport=OneTransport(data),
        retry=RetryPolicy(attempts=1, base_delay_seconds=0, block_bytes=7),
    )
    assert result.audit.passed
    object_path = tmp_path / result.promotion.object_key
    quality_path = tmp_path / result.promotion.quality_key
    assert object_path.read_bytes() == quality_path.read_bytes() == data

    store.quarantine_path(item).write_bytes(b"mutated quarantine")
    assert object_path.read_bytes() == quality_path.read_bytes() == data
    catalog = json.loads((tmp_path / "catalog.json").read_text(encoding="utf-8"))
    assert len(catalog["entries"]) == 1
    assert str(tmp_path) not in json.dumps(catalog)
    assert not list(tmp_path.rglob("*.tmp"))


def test_content_duplicate_reuses_one_object_but_keeps_two_logical_entries(tmp_path: Path) -> None:
    data = zip_bytes()
    store = ContentAddressedStore(tmp_path, guard=SealedRangeGuard())
    first = store.acquire(
        descriptor(data, "BTCUSDT/trades-2026-09-01.zip"),
        transport=OneTransport(data),
        retry=RetryPolicy(attempts=1),
    )
    second = store.acquire(
        descriptor(data, "ETHUSDT/trades-2026-09-01.zip"),
        transport=OneTransport(data),
        retry=RetryPolicy(attempts=1),
    )
    assert first.promotion.object_key == second.promotion.object_key
    assert first.promotion.quality_key != second.promotion.quality_key
    assert len(list((tmp_path / "objects_sha256").rglob(first.audit.sha256))) == 1


def test_guard_runs_again_before_promotion(tmp_path: Path) -> None:
    data = zip_bytes()
    item = descriptor(data, "BTCUSDT/trades-2026-09-01.zip")
    open_store = ContentAddressedStore(tmp_path, guard=SealedRangeGuard())
    open_store.initialize()
    source = open_store.quarantine_path(item)
    source.parent.mkdir(parents=True)
    source.write_bytes(data)
    audit = audit_artifact(source)
    sealed = SealedRange("late_lock", dt.date(2026, 9, 1), dt.date(2026, 9, 2))
    locked_store = ContentAddressedStore(
        tmp_path,
        guard=SealedRangeGuard((sealed,)),
    )
    with pytest.raises(RuntimeError, match="late_lock"):
        locked_store.promote(item, audit)
