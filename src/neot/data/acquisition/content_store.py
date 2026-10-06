from __future__ import annotations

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
    SealedRangeGuard,
    receipt_key,
    safe_relative_path,
)
from neot.data.acquisition.http import (
    DownloadResult,
    HttpTransport,
    RetryPolicy,
    download_to_quarantine,
    sha256_file,
)
from neot.data.path_safety import contained_path
from neot.storage.durable_writer import atomic_write_json


class PromotionError(RuntimeError):
    """Raised when an artifact cannot move from quarantine to the quality store."""


@dataclass(frozen=True, slots=True)
class StoreLayout:
    quarantine: str = "quarantine"
    objects: str = "objects_sha256"
    quality: str = "quality_source"
    receipts: str = "receipts"
    catalog: str = "catalog.json"


@dataclass(frozen=True, slots=True)
class PromotionResult:
    state: str
    sha256: str
    object_key: str
    quality_key: str
    receipt_key: str
    catalog_changed: bool

    def to_dict(self) -> dict[str, object]:
        return asdict(self)


@dataclass(frozen=True, slots=True)
class AcquisitionResult:
    download: DownloadResult
    audit: AuditResult
    promotion: PromotionResult


class ContentAddressedStore:
    """Quarantine/audit/promotion store with immutable content objects."""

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
        self.quarantine_root = contained_path(root, self.layout.quarantine)
        self.object_root = contained_path(root, self.layout.objects)
        self.quality_root = contained_path(root, self.layout.quality)
        self.receipt_root = contained_path(root, self.layout.receipts)
        self.catalog = AtomicCatalog(contained_path(root, self.layout.catalog))

    def initialize(self) -> None:
        for path in (
            self.quarantine_root,
            self.object_root,
            self.quality_root,
            self.receipt_root,
        ):
            path.mkdir(parents=True, exist_ok=True)

    def quarantine_path(self, artifact: ArtifactDescriptor) -> Path:
        key = "/".join(
            str(safe_relative_path(value)).replace("\\", "/")
            for value in (artifact.source_id, artifact.revision, artifact.remote_path)
        )
        return contained_path(self.quarantine_root, key)

    def receipt_path(self, kind: str, artifact: ArtifactDescriptor) -> Path:
        return contained_path(self.root, receipt_key(kind, artifact))

    def write_audit_receipt(
        self,
        artifact: ArtifactDescriptor,
        audit: AuditResult,
    ) -> Path:
        key = receipt_key("audit", artifact)
        path = contained_path(self.root, key)
        payload = {
            "schema": "neot_acquisition_audit_receipt/v1",
            "identity": artifact.identity,
            "artifact": {
                "source_id": artifact.source_id,
                "revision": artifact.revision,
                "remote_path": artifact.remote_path.replace("\\", "/"),
            },
            "audit": audit.to_dict(),
        }
        atomic_write_json(path, payload, pretty=True)
        return path

    @staticmethod
    def _copy_atomic_verified(source: Path, destination: Path, expected_sha256: str) -> bool:
        destination.parent.mkdir(parents=True, exist_ok=True)
        if destination.exists():
            if sha256_file(destination) != expected_sha256:
                raise PromotionError(f"immutable object collision: {destination.name}")
            return False
        temporary = destination.with_name(f".{destination.name}.{uuid.uuid4().hex}.tmp")
        try:
            with source.open("rb") as input_stream, temporary.open("xb") as output_stream:
                shutil.copyfileobj(input_stream, output_stream, length=8 * 1024 * 1024)
                output_stream.flush()
                os.fsync(output_stream.fileno())
            if sha256_file(temporary) != expected_sha256:
                raise PromotionError("copied object failed post-copy SHA256 verification")
            os.replace(temporary, destination)
        finally:
            temporary.unlink(missing_ok=True)
        return True

    def promote(
        self,
        artifact: ArtifactDescriptor,
        audit: AuditResult,
    ) -> PromotionResult:
        self.guard.ensure_allowed(artifact)
        if not audit.passed:
            raise PromotionError(f"audit rejected artifact: {', '.join(audit.errors)}")
        source = self.quarantine_path(artifact)
        if not source.is_file():
            raise PromotionError("quarantine source is missing")
        if sha256_file(source) != audit.sha256:
            raise PromotionError("quarantine content changed after audit")

        object_relative = Path(self.layout.objects) / audit.sha256[:2] / audit.sha256
        object_path = contained_path(self.root, object_relative.as_posix())
        object_created = self._copy_atomic_verified(source, object_path, audit.sha256)

        quality_relative = (
            Path(self.layout.quality)
            / safe_relative_path(artifact.source_id)
            / safe_relative_path(artifact.revision)
            / safe_relative_path(artifact.remote_path)
        )
        quality_path = contained_path(self.root, quality_relative.as_posix())
        if quality_path.exists():
            if sha256_file(quality_path) != audit.sha256:
                raise PromotionError("logical quality path already points to different content")
        else:
            self._copy_atomic_verified(object_path, quality_path, audit.sha256)

        audit_key = receipt_key("audit", artifact)
        promotion_key = receipt_key("promotion", artifact)
        entry = CatalogEntry(
            source_id=artifact.source_id,
            revision=artifact.revision,
            remote_path=artifact.remote_path.replace("\\", "/"),
            sha256=audit.sha256,
            bytes=audit.bytes,
            object_key=object_relative.as_posix(),
            quality_key=quality_relative.as_posix(),
            audit_receipt_key=audit_key,
            etag=artifact.expected_etag,
        )
        receipt_payload = {
            "schema": "neot_acquisition_promotion_receipt/v1",
            "status": "PROMOTED",
            "identity": artifact.identity,
            "entry": asdict(entry),
            "object_created": object_created,
        }
        atomic_write_json(contained_path(self.root, promotion_key), receipt_payload, pretty=True)
        catalog_changed = self.catalog.record(entry)
        return PromotionResult(
            state="promoted" if catalog_changed else "already_promoted",
            sha256=audit.sha256,
            object_key=entry.object_key,
            quality_key=entry.quality_key,
            receipt_key=promotion_key,
            catalog_changed=catalog_changed,
        )

    def acquire(
        self,
        artifact: ArtifactDescriptor,
        *,
        transport: HttpTransport | None = None,
        retry: RetryPolicy | None = None,
        audit_policy: AuditPolicy | None = None,
    ) -> AcquisitionResult:
        """Run the bounded quarantine -> audit -> promotion pipeline."""

        self.initialize()
        self.guard.ensure_allowed(artifact)
        target = self.quarantine_path(artifact)
        download = download_to_quarantine(
            artifact,
            target,
            guard=self.guard,
            transport=transport,
            retry=retry,
            receipt_path=self.receipt_path("download", artifact),
        )
        audit = audit_artifact(
            target,
            expected_bytes=artifact.expected_bytes,
            expected_sha256=artifact.expected_sha256,
            expected_md5=artifact.expected_md5,
            policy=audit_policy,
        )
        self.write_audit_receipt(artifact, audit)
        promotion = self.promote(artifact, audit)
        return AcquisitionResult(download, audit, promotion)
