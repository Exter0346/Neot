from __future__ import annotations

import hashlib
import json
import os
import shutil
import uuid
from dataclasses import asdict, dataclass
from pathlib import Path

from neot.data.acquisition.audit import AuditPolicy, AuditResult, audit_artifact
from neot.data.acquisition.catalog import (
    ArtifactDescriptor,
    AtomicCatalog,
    CatalogEntry,
    CatalogIntegrityError,
    SealedRangeGuard,
    identity_digest,
    read_json_object,
    receipt_key,
    safe_relative_path,
)
from neot.data.acquisition.http import (
    AcquisitionError,
    DownloadResult,
    HttpTransport,
    RetryPolicy,
    download_to_quarantine,
    local_storage,
    normalize_etag,
    set_aside,
)
from neot.data.path_safety import contained_path
from neot.storage.atomic import replace_file, sha256_file
from neot.storage.durable_writer import atomic_write_json


class PromotionError(RuntimeError):
    """Raised when an artifact cannot move from quarantine to the content store."""


class StorePathError(PromotionError, ValueError):
    """Raised when a path would leave the owned store tree."""


@dataclass(frozen=True, slots=True)
class StoreLayout:
    quarantine: str = "quarantine"
    objects: str = "objects_sha256"
    quality: str = "quality_source"
    receipts: str = "receipts"
    catalog: str = "catalog.json"
    unverified: str = "unverified_source"

    def __post_init__(self) -> None:
        names = {str(name).casefold() for name in asdict(self).values()}
        if len(names) != len(asdict(self)):
            raise ValueError("store layout names must be distinct")


@dataclass(frozen=True, slots=True)
class PromotionResult:
    """Where the content went; ``quality_key`` is None unless a declared hash matched."""

    state: str
    sha256: str
    object_key: str
    quality_key: str | None
    receipt_key: str
    catalog_changed: bool
    unverified_key: str | None = None
    verification: str = "none"

    def to_dict(self) -> dict[str, object]:
        return asdict(self)


@dataclass(frozen=True, slots=True)
class AcquisitionResult:
    download: DownloadResult
    audit: AuditResult
    promotion: PromotionResult


def _owned_path(root: Path, key: str) -> Path:
    try:
        return contained_path(root, key)
    except ValueError as exc:
        raise StorePathError(str(exc)) from exc


def _verification(artifact: ArtifactDescriptor, audit: AuditResult) -> str:
    """Return the strongest declared hash that the audited bytes match."""

    level = "none"
    for name, expected, actual in (
        ("md5", artifact.expected_md5, audit.md5),
        ("sha256", artifact.expected_sha256, audit.sha256),
    ):
        if expected is not None:
            if expected.lower() != actual:
                raise PromotionError(f"audited content does not match the declared {name}")
            level = name
    return level


class ContentAddressedStore:
    """Quarantine/audit/promotion store with immutable content objects.

    Only content that matched a declared SHA256 or MD5 reaches the quality tree. Everything
    else that passes the audit is kept in a separate unverified tree.
    """

    def __init__(
        self,
        root: Path,
        *,
        guard: SealedRangeGuard,
        layout: StoreLayout | None = None,
    ) -> None:
        self.root = root
        self.guard = guard
        self.layout = layout or StoreLayout()
        self.quarantine_root = _owned_path(root, self.layout.quarantine)
        self.object_root = _owned_path(root, self.layout.objects)
        self.quality_root = _owned_path(root, self.layout.quality)
        self.unverified_root = _owned_path(root, self.layout.unverified)
        self.receipt_root = _owned_path(root, self.layout.receipts)
        self.catalog = AtomicCatalog(_owned_path(root, self.layout.catalog))

    def initialize(self) -> None:
        for path in (
            self.quarantine_root,
            self.object_root,
            self.quality_root,
            self.unverified_root,
            self.receipt_root,
        ):
            path.mkdir(parents=True, exist_ok=True)

    def quarantine_path(self, artifact: ArtifactDescriptor) -> Path:
        name = safe_relative_path(artifact.remote_path).name
        key = f"{artifact.source_id}/{identity_digest(artifact)}/{name}"
        return _owned_path(self.quarantine_root, key)

    def receipt_path(self, kind: str, artifact: ArtifactDescriptor) -> Path:
        """Return the path of the first receipt of a kind; later ones sit beside it."""

        return _owned_path(self.root, receipt_key(kind, artifact, self.layout.receipts))

    def _write_receipt(
        self, kind: str, artifact: ArtifactDescriptor, payload: dict[str, object]
    ) -> str:
        """Write a receipt once and return its key; an earlier receipt is never replaced."""

        text = json.dumps(payload, sort_keys=True)
        key = receipt_key(kind, artifact, self.layout.receipts)
        with self.catalog.locked():
            path = _owned_path(self.root, key)
            if path.exists():
                try:
                    unchanged = read_json_object(path) == json.loads(text)
                except ValueError:
                    unchanged = False
                if unchanged:
                    return key
                variant = hashlib.sha256(text.encode("utf-8")).hexdigest()[:16]
                key = f"{key.removesuffix('.json')}.{variant}.json"
                path = _owned_path(self.root, key)
            if not path.exists():
                atomic_write_json(path, payload, pretty=True)
        return key

    def _record_audit(self, artifact: ArtifactDescriptor, audit: AuditResult) -> str:
        return self._write_receipt(
            "audit",
            artifact,
            {
                "schema": "neot_acquisition_audit_receipt/v1",
                "identity": artifact.identity,
                "artifact": {
                    "source_id": artifact.source_id,
                    "revision": artifact.revision,
                    "remote_path": artifact.remote_path.replace("\\", "/"),
                },
                "audit": audit.to_dict(),
            },
        )

    def write_audit_receipt(
        self,
        artifact: ArtifactDescriptor,
        audit: AuditResult,
    ) -> Path:
        return _owned_path(self.root, self._record_audit(artifact, audit))

    def _record_rejection(self, artifact: ArtifactDescriptor, stage: str, error: Exception) -> None:
        payload: dict[str, object] = {
            "schema": "neot_acquisition_rejection_receipt/v1",
            "status": "FAIL",
            "identity": artifact.identity,
            "stage": stage,
            "error": type(error).__name__,
            "reason": str(error),
        }
        try:
            self._write_receipt("rejection", artifact, payload)
        except (OSError, PromotionError) as exc:
            error.add_note(f"the rejection receipt could not be written: {exc}")

    @staticmethod
    def _copy_atomic_verified(source: Path, destination: Path, expected_sha256: str) -> bool:
        destination.parent.mkdir(parents=True, exist_ok=True)
        if destination.exists():
            if sha256_file(destination) != expected_sha256:
                raise PromotionError(
                    f"immutable path already holds different content: {destination.name}"
                )
            return False
        temporary = destination.with_name(f".{uuid.uuid4().hex}.tmp")
        try:
            with source.open("rb") as input_stream, temporary.open("xb") as output_stream:
                shutil.copyfileobj(input_stream, output_stream, length=8 * 1024 * 1024)
                output_stream.flush()
                os.fsync(output_stream.fileno())
            if sha256_file(temporary) != expected_sha256:
                raise PromotionError("copied object failed post-copy SHA256 verification")
            replace_file(temporary, destination)
        finally:
            temporary.unlink(missing_ok=True)
        return True

    def _entry(self, artifact: ArtifactDescriptor, audit: AuditResult) -> CatalogEntry:
        verification = _verification(artifact, audit)
        # The identity digest keeps names apart that differ only in case, or only in where
        # source_id ends and revision begins.
        remote_path = safe_relative_path(artifact.remote_path).as_posix()
        location = (
            f"{artifact.source_id}/{artifact.revision}/{identity_digest(artifact)}/{remote_path}"
        )
        verified = verification != "none"
        return CatalogEntry(
            source_id=artifact.source_id,
            revision=artifact.revision,
            remote_path=remote_path,
            sha256=audit.sha256,
            bytes=audit.bytes,
            object_key=f"{self.layout.objects}/{audit.sha256[:2]}/{audit.sha256}",
            quality_key=f"{self.layout.quality}/{location}" if verified else None,
            audit_receipt_key=self._record_audit(artifact, audit),
            etag=normalize_etag(artifact.expected_etag),
            unverified_key=None if verified else f"{self.layout.unverified}/{location}",
            verification=verification,
        )

    def promote(
        self,
        artifact: ArtifactDescriptor,
        audit: AuditResult,
    ) -> PromotionResult:
        """Copy audited content into the store and catalogue it.

        The promotion receipt repeats the catalog entry and is written just before it, after
        the catalog accepted the content. A crash in between leaves a receipt without an
        entry, and promoting again completes the catalog.
        """

        self.guard.ensure_allowed(artifact)
        if not audit.passed:
            raise PromotionError(f"audit rejected artifact: {', '.join(audit.errors)}")
        with local_storage(PromotionError), self.catalog.locked():
            source = self.quarantine_path(artifact)
            if not source.is_file():
                raise PromotionError("quarantine source is missing")
            if sha256_file(source) != audit.sha256:
                raise PromotionError("quarantine content changed after audit")
            entry = self.catalog.resolve(self._entry(artifact, audit))
            object_path = _owned_path(self.root, entry.object_key)
            object_created = self._copy_atomic_verified(source, object_path, audit.sha256)
            logical_path = _owned_path(self.root, entry.logical_key)
            self._copy_atomic_verified(object_path, logical_path, audit.sha256)
            verified = entry.quality_key is not None
            promotion_key = self._write_receipt(
                "promotion",
                artifact,
                {
                    "schema": "neot_acquisition_promotion_receipt/v2",
                    "status": "PROMOTED" if verified else "STORED_UNVERIFIED",
                    "identity": artifact.identity,
                    "entry": asdict(entry),
                    "object_created": object_created,
                },
            )
            catalog_changed = self.catalog.record(entry)
        if not verified:
            state = "stored_unverified"
        else:
            state = "promoted" if catalog_changed else "already_promoted"
        return PromotionResult(
            state=state,
            sha256=audit.sha256,
            object_key=entry.object_key,
            quality_key=entry.quality_key,
            receipt_key=promotion_key,
            catalog_changed=catalog_changed,
            unverified_key=entry.unverified_key,
            verification=entry.verification,
        )

    def acquire(
        self,
        artifact: ArtifactDescriptor,
        *,
        transport: HttpTransport | None = None,
        retry: RetryPolicy | None = None,
        audit_policy: AuditPolicy | None = None,
    ) -> AcquisitionResult:
        """Run the bounded quarantine -> audit -> promotion pipeline.

        Every rejection raises a typed error and leaves a FAIL receipt.
        """

        stage = "initialize"
        try:
            with local_storage(PromotionError):
                self.initialize()
            stage = "guard"
            self.guard.ensure_allowed(artifact)
            stage = "download"
            target = self.quarantine_path(artifact)
            download = download_to_quarantine(
                artifact,
                target,
                guard=self.guard,
                transport=transport,
                retry=retry,
            )
            with local_storage(PromotionError):
                self._write_receipt(
                    "download",
                    artifact,
                    {
                        "schema": "neot_acquisition_download_receipt/v1",
                        "identity": artifact.identity,
                        **download.to_dict(),
                    },
                )
                stage = "audit"
                # The downloaded size and hash stand in for undeclared ones, so bytes that
                # changed since the transfer cannot pass.
                audit = audit_artifact(
                    target,
                    expected_bytes=download.bytes,
                    expected_sha256=download.sha256,
                    expected_md5=download.md5,
                    policy=audit_policy,
                )
                self._record_audit(artifact, audit)
                if audit.passed:
                    stage = "promotion"
                else:
                    # A rejected file must not be mistaken for a finished download later.
                    set_aside(target)
            promotion = self.promote(artifact, audit)
        except (AcquisitionError, CatalogIntegrityError, PromotionError) as exc:
            self._record_rejection(artifact, stage, exc)
            raise
        return AcquisitionResult(download, audit, promotion)
