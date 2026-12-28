from __future__ import annotations

import datetime as dt
import errno
import hashlib
import io
import json
import shutil
import threading
import zipfile
from collections.abc import Callable, Mapping
from dataclasses import asdict
from pathlib import Path
from types import TracebackType
from typing import BinaryIO, Self

import pytest

from neot.data.acquisition import content_store
from neot.data.acquisition.audit import AuditPolicy, AuditResult, audit_artifact
from neot.data.acquisition.catalog import (
    ArtifactDescriptor,
    CatalogIntegrityError,
    SealedRange,
    SealedRangeGuard,
    SealedRangeViolation,
)
from neot.data.acquisition.content_store import (
    AcquisitionResult,
    ContentAddressedStore,
    PromotionError,
    StoreLayout,
    StorePathError,
)
from neot.data.acquisition.http import (
    AcquisitionError,
    DownloadExhausted,
    DownloadIntegrityError,
    DownloadResult,
    HttpRequest,
    HttpResponse,
    RetryPolicy,
)


def zip_bytes(name: str = "trades.csv", body: bytes = b"ts,price\n1,100\n") -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        archive.writestr(name, body)
    return buffer.getvalue()


class OneResponse:
    def __init__(self, body: bytes, etag: str = "etag-1") -> None:
        self.body = io.BytesIO(body)
        self.status = 200
        self.headers: Mapping[str, str] = {"ETag": etag, "Content-Length": str(len(body))}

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


def undeclared(remote_path: str = "BTCUSDT/trades.csv", **changes: object) -> ArtifactDescriptor:
    values: dict[str, object] = {
        "source_id": "source",
        "revision": "v1",
        "remote_path": remote_path,
        "url": f"https://example.test/{remote_path}",
        **changes,
    }
    return ArtifactDescriptor(**values)  # type: ignore[arg-type]


def acquire(
    store: ContentAddressedStore, item: ArtifactDescriptor, body: bytes
) -> AcquisitionResult:
    return store.acquire(item, transport=OneTransport(body), retry=RetryPolicy(attempts=1))


def receipts(store: ContentAddressedStore, kind: str) -> list[dict[str, object]]:
    paths = sorted((store.receipt_root / kind).rglob("*.json"))
    return [json.loads(path.read_text(encoding="utf-8")) for path in paths]


def snapshot(root: Path) -> dict[str, bytes]:
    return {
        path.relative_to(root).as_posix(): path.read_bytes()
        for path in root.rglob("*")
        if path.is_file()
    }


def catalog_entries(store: ContentAddressedStore) -> dict[str, dict[str, object]]:
    entries = store.catalog.load()["entries"]
    assert isinstance(entries, dict)
    return entries


def test_content_without_a_declared_hash_never_reaches_the_quality_tree(tmp_path: Path) -> None:
    store = ContentAddressedStore(tmp_path, guard=SealedRangeGuard())
    body = b"ts,price\n1,100\n"
    result = acquire(store, undeclared(expected_bytes=len(body), expected_etag="etag-1"), body)
    promotion = result.promotion
    assert (promotion.state, promotion.quality_key) == ("stored_unverified", None)
    assert promotion.verification == "none"
    assert promotion.unverified_key is not None
    assert (tmp_path / promotion.unverified_key).read_bytes() == body
    assert promotion.unverified_key.startswith("unverified_source/")
    assert not [path for path in store.quality_root.rglob("*") if path.is_file()]
    assert [item["status"] for item in receipts(store, "promotion")] == ["STORED_UNVERIFIED"]


def test_md5_is_recorded_as_the_weaker_verification(tmp_path: Path) -> None:
    store = ContentAddressedStore(tmp_path, guard=SealedRangeGuard())
    digest = hashlib.md5(b"payload", usedforsecurity=False).hexdigest()
    promotion = acquire(store, undeclared(expected_md5=digest), b"payload").promotion
    assert (promotion.state, promotion.verification) == ("promoted", "md5")


def test_later_declared_metadata_upgrades_the_entry_and_agrees_with_the_receipt(
    tmp_path: Path,
) -> None:
    store = ContentAddressedStore(tmp_path, guard=SealedRangeGuard())
    acquire(store, undeclared(), b"payload")
    kept = snapshot(store.receipt_root)

    acquire(store, undeclared(expected_etag="etag-1"), b"unused")
    assert [entry["etag"] for entry in catalog_entries(store).values()] == ["etag-1"]
    sha256 = hashlib.sha256(b"payload").hexdigest()
    verified = acquire(store, undeclared(expected_sha256=sha256), b"unused").promotion
    assert (verified.state, verified.verification) == ("promoted", "sha256")
    assert verified.quality_key is not None
    assert (tmp_path / verified.quality_key).read_bytes() == b"payload"

    # Repeating the undeclared request cannot take the verification back.
    repeated = acquire(store, undeclared(), b"unused").promotion
    assert (repeated.state, repeated.quality_key) == ("already_promoted", verified.quality_key)

    (entry,) = catalog_entries(store).values()
    assert (entry["etag"], entry["verification"]) == ("etag-1", "sha256")
    receipt = json.loads((tmp_path / verified.receipt_key).read_text(encoding="utf-8"))
    assert receipt["entry"] == entry
    assert snapshot(store.receipt_root).items() >= kept.items()


def test_repeated_run_keeps_every_earlier_receipt(tmp_path: Path) -> None:
    data = zip_bytes()
    item = descriptor(data)
    store = ContentAddressedStore(tmp_path, guard=SealedRangeGuard())
    acquire(store, item, data)
    first = snapshot(store.receipt_root)
    download = json.loads(store.receipt_path("download", item).read_text(encoding="utf-8"))
    promotion = json.loads(store.receipt_path("promotion", item).read_text(encoding="utf-8"))
    assert (download["state"], download["etag"], download["attempts"]) == (
        "downloaded",
        "etag-1",
        1,
    )
    assert promotion["object_created"] is True

    assert acquire(store, item, data).promotion.state == "already_promoted"
    second = snapshot(store.receipt_root)
    assert second.items() >= first.items()
    assert acquire(store, item, data).download.state == "already_present"
    assert snapshot(store.receipt_root) == second


def test_conflicting_content_changes_neither_receipt_nor_catalog(tmp_path: Path) -> None:
    store = ContentAddressedStore(tmp_path, guard=SealedRangeGuard())
    item = undeclared()
    acquire(store, item, b"first content")
    store.quarantine_path(item).unlink()
    catalog = store.catalog.path.read_bytes()
    promotions = snapshot(store.receipt_root / "promotion")
    objects = snapshot(store.object_root)
    with pytest.raises(CatalogIntegrityError, match="different content"):
        acquire(store, item, b"other content")
    assert store.catalog.path.read_bytes() == catalog
    assert snapshot(store.receipt_root / "promotion") == promotions
    assert snapshot(store.object_root) == objects
    assert [item["stage"] for item in receipts(store, "rejection")] == ["promotion"]


def test_receipt_directory_of_the_layout_is_used(tmp_path: Path) -> None:
    layout = StoreLayout(receipts="evidence")
    store = ContentAddressedStore(tmp_path, guard=SealedRangeGuard(), layout=layout)
    promotion = acquire(store, undeclared(), b"payload").promotion
    assert promotion.receipt_key.startswith("evidence/promotion/")
    assert {path.name for path in (tmp_path / "evidence").iterdir()} == {
        "audit",
        "download",
        "promotion",
    }
    assert not (tmp_path / "receipts").exists()
    (entry,) = catalog_entries(store).values()
    assert str(entry["audit_receipt_key"]).startswith("evidence/audit/")
    with pytest.raises(ValueError, match="distinct"):
        StoreLayout(unverified="Quality_Source")


@pytest.mark.parametrize(
    ("first", "second"),
    [
        (undeclared("BTC.csv"), undeclared("btc.csv")),
        (undeclared("BTC/x.csv"), undeclared("btc/x.csv")),
        (
            undeclared("x.csv", source_id="a/b", revision="c"),
            undeclared("x.csv", source_id="a", revision="b/c"),
        ),
        (undeclared("x.csv"), undeclared("x.csv/y.csv")),
    ],
)
def test_different_artifacts_never_share_a_file(
    tmp_path: Path, first: ArtifactDescriptor, second: ArtifactDescriptor
) -> None:
    store = ContentAddressedStore(tmp_path, guard=SealedRangeGuard())
    results = [acquire(store, first, b"first"), acquire(store, second, b"second")]
    assert [result.download.state for result in results] == ["downloaded", "downloaded"]
    keys = [result.promotion.unverified_key for result in results]
    assert None not in keys
    assert [(tmp_path / str(key)).read_bytes() for key in keys] == [b"first", b"second"]
    # Distinct names are not enough: they must stay distinct where case is ignored.
    for paths in (
        [str(key) for key in keys],
        [str(store.quarantine_path(item)) for item in (first, second)],
        [str(store.receipt_path("audit", item)) for item in (first, second)],
    ):
        assert len({path.casefold() for path in paths}) == 2
    assert len(catalog_entries(store)) == 2


def test_quarantine_file_of_another_identity_is_not_reused(tmp_path: Path) -> None:
    store = ContentAddressedStore(tmp_path, guard=SealedRangeGuard())
    first, second = undeclared("a.csv"), undeclared("b.csv")
    acquire(store, first, b"first")
    source, target = store.quarantine_path(first), store.quarantine_path(second)
    target.parent.mkdir(parents=True)
    shutil.copy(source, target)
    shutil.copy(source.with_name("a.csv.source.json"), target.with_name("b.csv.source.json"))
    with pytest.raises(DownloadIntegrityError, match="another artifact"):
        acquire(store, second, b"second")


def test_corrupted_copy_is_detected_after_writing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def corrupting_copy(source: BinaryIO, destination: BinaryIO, length: int = 0) -> None:
        destination.write(source.read()[:-1] + b"?")

    store = ContentAddressedStore(tmp_path, guard=SealedRangeGuard())
    monkeypatch.setattr(shutil, "copyfileobj", corrupting_copy)
    with pytest.raises(PromotionError, match="post-copy SHA256"):
        acquire(store, undeclared(), b"payload")
    assert not snapshot(store.object_root)
    assert not catalog_entries(store)


def test_quarantine_edit_after_the_audit_is_detected(tmp_path: Path) -> None:
    data = zip_bytes()
    item = descriptor(data)
    store = ContentAddressedStore(tmp_path, guard=SealedRangeGuard())
    source = store.quarantine_path(item)
    source.parent.mkdir(parents=True)
    source.write_bytes(data)
    audit = audit_artifact(source)
    source.write_bytes(data + b"edited")
    with pytest.raises(PromotionError, match="changed after audit"):
        store.promote(item, audit)
    assert not snapshot(store.object_root)


def test_edit_between_download_and_audit_is_detected(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    real_download = content_store.download_to_quarantine

    def download_then_edit(
        artifact: ArtifactDescriptor, target: Path, **options: object
    ) -> DownloadResult:
        result = real_download(artifact, target, **options)  # type: ignore[arg-type]
        target.write_bytes(b"shortened")
        return result

    monkeypatch.setattr(content_store, "download_to_quarantine", download_then_edit)
    store = ContentAddressedStore(tmp_path, guard=SealedRangeGuard())
    with pytest.raises(PromotionError, match="sha256_mismatch, size_mismatch"):
        acquire(store, undeclared(), b"payload that was complete")
    assert not catalog_entries(store)


@pytest.mark.parametrize("tree", ["object_key", "unverified_key"])
def test_existing_store_files_are_verified_before_reuse(tmp_path: Path, tree: str) -> None:
    store = ContentAddressedStore(tmp_path, guard=SealedRangeGuard())
    item = undeclared()
    promotion = asdict(acquire(store, item, b"payload").promotion)
    damaged = tmp_path / str(promotion[tree])
    damaged.write_bytes(b"damaged")
    with pytest.raises(PromotionError, match="already holds different content"):
        acquire(store, item, b"payload")
    assert damaged.read_bytes() == b"damaged"


def test_declared_hash_is_compared_with_the_audited_content(tmp_path: Path) -> None:
    store = ContentAddressedStore(tmp_path, guard=SealedRangeGuard())
    item = undeclared(expected_sha256="0" * 64)
    source = store.quarantine_path(item)
    source.parent.mkdir(parents=True)
    source.write_bytes(b"payload")
    with pytest.raises(PromotionError, match="declared sha256"):
        store.promote(item, audit_artifact(source))


def test_audit_failure_leaves_a_receipt_and_the_next_run_downloads_again(tmp_path: Path) -> None:
    store = ContentAddressedStore(tmp_path, guard=SealedRangeGuard())
    item = undeclared()
    with pytest.raises(PromotionError, match="content_type_mismatch"):
        acquire(store, item, b"<html>Please log in</html>")
    (audit,) = receipts(store, "audit")
    assert isinstance(audit["audit"], dict)
    assert audit["audit"]["status"] == "FAIL"
    (rejection,) = receipts(store, "rejection")
    assert (rejection["status"], rejection["stage"]) == ("FAIL", "audit")
    assert not catalog_entries(store)

    result = acquire(store, item, b"ts,price\n1,100\n")
    assert (result.download.state, result.audit.status) == ("downloaded", "PASS")
    assert store.receipt_path("audit", item).exists()
    assert len(receipts(store, "audit")) == 2


class FailingTransport:
    def __init__(self, failure: Callable[[], Exception]) -> None:
        self.failure = failure

    def open(self, request: HttpRequest) -> HttpResponse:
        raise self.failure()


@pytest.mark.parametrize(
    ("failure", "expected"),
    [
        (lambda: OSError("connection reset"), DownloadExhausted),
        (lambda: OSError(errno.ENOSPC, "No space left"), AcquisitionError),
        (lambda: DownloadIntegrityError("refused redirect"), DownloadIntegrityError),
    ],
)
def test_download_failure_leaves_a_receipt(
    tmp_path: Path, failure: Callable[[], Exception], expected: type[Exception]
) -> None:
    store = ContentAddressedStore(tmp_path, guard=SealedRangeGuard())
    with pytest.raises(expected) as caught:
        store.acquire(
            undeclared(), transport=FailingTransport(failure), retry=RetryPolicy(attempts=1)
        )
    (rejection,) = receipts(store, "rejection")
    assert (rejection["status"], rejection["stage"]) == ("FAIL", "download")
    assert (rejection["error"], rejection["reason"]) == (
        type(caught.value).__name__,
        str(caught.value),
    )


def test_sealed_artifact_leaves_a_receipt_and_no_request(tmp_path: Path) -> None:
    sealed = SealedRange("late_lock", dt.date(2026, 9, 1), dt.date(2026, 9, 2))
    store = ContentAddressedStore(tmp_path, guard=SealedRangeGuard((sealed,)))
    transport = OneTransport(b"payload")
    with pytest.raises(SealedRangeViolation):
        store.acquire(undeclared("trades-2026-09-01.csv"), transport=transport)
    assert transport.calls == 0
    assert [item["stage"] for item in receipts(store, "rejection")] == ["guard"]


def test_local_storage_failure_during_promotion_is_typed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def full_disk(source: BinaryIO, destination: BinaryIO, length: int = 0) -> None:
        raise OSError(errno.ENOSPC, "No space left on device")

    store = ContentAddressedStore(tmp_path, guard=SealedRangeGuard())
    monkeypatch.setattr(shutil, "copyfileobj", full_disk)
    with pytest.raises(PromotionError, match="local storage failed"):
        acquire(store, undeclared(), b"payload")
    assert not [path for path in snapshot(tmp_path) if path.endswith(".tmp")]


@pytest.mark.parametrize("blocked", ["", "objects_sha256"])
def test_store_that_cannot_be_created_is_a_typed_error(tmp_path: Path, blocked: str) -> None:
    root = tmp_path / "store"
    if blocked:
        root.mkdir()
    (root / blocked).write_text("a file where a directory belongs", encoding="utf-8")
    store = ContentAddressedStore(root, guard=SealedRangeGuard())
    transport = OneTransport(b"payload")
    with pytest.raises(PromotionError, match="local storage failed") as caught:
        store.acquire(undeclared(), transport=transport)
    assert transport.calls == 0
    if blocked:
        assert [item["stage"] for item in receipts(store, "rejection")] == ["initialize"]
    else:
        # The receipt has no place either, which the error says.
        assert "rejection receipt could not be written" in caught.value.__notes__[0]


def test_no_store_file_contains_credentials_or_local_directories(tmp_path: Path) -> None:
    secret = "https://user:USERSECRET@example.test/a.csv?token=CALLERSECRET"
    store = ContentAddressedStore(tmp_path, guard=SealedRangeGuard())
    acquire(store, undeclared("a.csv", url=secret), b"ts,price\n")
    with pytest.raises(PromotionError):
        acquire(store, undeclared("b.csv", url=secret), b"<html>Log in</html>")
    failure = FailingTransport(lambda: OSError(f"no route to {secret}"))
    with pytest.raises(DownloadExhausted):
        store.acquire(
            undeclared("c.csv", url=secret), transport=failure, retry=RetryPolicy(attempts=1)
        )
    files = snapshot(tmp_path)
    assert {name.split("/")[1] for name in files if name.startswith("receipts/")} == {
        *("audit", "download", "promotion", "rejection"),
    }
    for name, content in files.items():
        assert b"SECRET" not in content, name
        assert tmp_path.name.encode() not in content, name


def test_edited_quarantine_file_is_replaced_and_the_receipt_says_so(tmp_path: Path) -> None:
    data = zip_bytes()
    item = descriptor(data)
    store = ContentAddressedStore(tmp_path, guard=SealedRangeGuard())
    acquire(store, item, data)
    store.quarantine_path(item).write_bytes(b"edited")
    result = acquire(store, item, data)
    assert (result.download.state, result.promotion.state) == ("downloaded", "already_promoted")
    reasons = {entry["replaced"] for entry in receipts(store, "download")}
    assert reasons == {None, "existing target has an unexpected size"}
    assert store.quarantine_path(item).read_bytes() == data


def test_unwritable_rejection_receipt_does_not_hide_the_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def refuse(path: Path, payload: object, *, pretty: bool = False) -> int:
        raise OSError(errno.ENOSPC, "No space left on device")

    store = ContentAddressedStore(tmp_path, guard=SealedRangeGuard())
    monkeypatch.setattr(content_store, "atomic_write_json", refuse)
    with pytest.raises(DownloadExhausted) as caught:
        store.acquire(
            undeclared(),
            transport=FailingTransport(lambda: OSError("reset")),
            retry=RetryPolicy(attempts=1),
        )
    assert "rejection receipt could not be written" in caught.value.__notes__[0]


def test_store_paths_outside_the_root_are_a_typed_error(tmp_path: Path) -> None:
    layout = StoreLayout(quarantine="../elsewhere")
    with pytest.raises(StorePathError):
        ContentAddressedStore(tmp_path, guard=SealedRangeGuard(), layout=layout)


def run_together(*tasks: Callable[[], None]) -> None:
    ready = threading.Barrier(len(tasks))
    failures: list[Exception] = []

    def run(task: Callable[[], None]) -> None:
        ready.wait()
        try:
            task()
        except Exception as exc:
            failures.append(exc)

    threads = [threading.Thread(target=run, args=(task,)) for task in tasks]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert not failures


def test_two_stores_on_one_new_root_keep_every_entry(tmp_path: Path) -> None:
    stores = [ContentAddressedStore(tmp_path, guard=SealedRangeGuard()) for _ in range(2)]

    def fill(worker: int) -> None:
        for index in range(12):
            acquire(stores[worker], undeclared(f"{worker}-{index}.csv"), b"payload")

    run_together(lambda: fill(0), lambda: fill(1))
    assert len(catalog_entries(stores[0])) == 24


def test_paths_resolve_while_another_thread_creates_the_first_files(tmp_path: Path) -> None:
    for attempt in range(10):
        store = ContentAddressedStore(tmp_path / str(attempt), guard=SealedRangeGuard())
        finished = threading.Event()

        def create(store: ContentAddressedStore = store, done: threading.Event = finished) -> None:
            try:
                acquire(store, undeclared(), b"payload")
            finally:
                done.set()

        def resolve(store: ContentAddressedStore = store, done: threading.Event = finished) -> None:
            while not done.is_set():
                store.quarantine_path(undeclared())

        run_together(create, resolve)
        assert len(catalog_entries(store)) == 1
