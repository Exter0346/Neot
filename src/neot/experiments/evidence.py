"""Immutable, exact evidence bundles and fail-closed run status semantics."""

from __future__ import annotations

import json
import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path

from neot.experiments.lock import LockedProtocol, ProtocolError
from neot.experiments.provenance import (
    FileManifest,
    FileRole,
    JsonValue,
    ProvenanceError,
    build_file_manifest,
    canonical_json_bytes,
    create_immutable_file,
    read_sha256_sidecar,
    sha256_bytes,
    sha256_file,
    verify_file_manifest,
)

EVIDENCE_SCHEMA = "neot/evidence-bundle/v1"
_IDENTIFIER = re.compile(r"^[a-z0-9][a-z0-9._-]{0,127}$")


class EvidenceError(ProvenanceError):
    """Raised when evidence cannot prove its exact locked lineage."""


class RunStatus(StrEnum):
    PASS = "PASS"
    FAIL = "FAIL"
    INVALID_RUN = "INVALID_RUN"


@dataclass(frozen=True, slots=True)
class EvidenceBundle:
    run_id: str
    protocol_id: str
    lock_sha256: str
    requested_status: RunStatus
    status: RunStatus
    integrity_errors: tuple[str, ...]
    artifacts: FileManifest
    schema: str = EVIDENCE_SCHEMA

    def __post_init__(self) -> None:
        if self.schema != EVIDENCE_SCHEMA:
            raise EvidenceError(f"unsupported evidence schema: {self.schema!r}")
        if not _IDENTIFIER.fullmatch(self.run_id):
            raise EvidenceError(f"invalid run_id: {self.run_id!r}")
        if not _IDENTIFIER.fullmatch(self.protocol_id):
            raise EvidenceError(f"invalid protocol_id: {self.protocol_id!r}")
        if not re.fullmatch(r"[a-f0-9]{64}", self.lock_sha256):
            raise EvidenceError("lock_sha256 must be lowercase hexadecimal")
        canonical_errors = tuple(sorted(set(self.integrity_errors)))
        if self.integrity_errors != canonical_errors or any(not item for item in canonical_errors):
            raise EvidenceError("integrity_errors must be non-empty, unique, and sorted")
        should_be_invalid = (
            bool(self.integrity_errors) or self.requested_status is RunStatus.INVALID_RUN
        )
        if should_be_invalid != (self.status is RunStatus.INVALID_RUN):
            raise EvidenceError("integrity violations must force INVALID_RUN")
        if self.status is RunStatus.INVALID_RUN and not self.integrity_errors:
            raise EvidenceError("INVALID_RUN requires at least one explicit integrity error")

    def to_dict(self) -> dict[str, JsonValue]:
        return {
            "artifacts": self.artifacts.to_dict(),
            "integrity_errors": list(self.integrity_errors),
            "lock_sha256": self.lock_sha256,
            "protocol_id": self.protocol_id,
            "requested_status": self.requested_status.value,
            "run_id": self.run_id,
            "schema": self.schema,
            "status": self.status.value,
        }

    @classmethod
    def from_mapping(cls, value: object) -> EvidenceBundle:
        if not isinstance(value, Mapping) or set(value) != {
            "artifacts",
            "integrity_errors",
            "lock_sha256",
            "protocol_id",
            "requested_status",
            "run_id",
            "schema",
            "status",
        }:
            raise EvidenceError("invalid evidence bundle fields")
        strings = (
            value["lock_sha256"],
            value["protocol_id"],
            value["requested_status"],
            value["run_id"],
            value["schema"],
            value["status"],
        )
        if not all(isinstance(item, str) for item in strings):
            raise EvidenceError("invalid evidence bundle value types")
        errors = value["integrity_errors"]
        if not isinstance(errors, list) or not all(isinstance(item, str) for item in errors):
            raise EvidenceError("integrity_errors must be a string list")
        try:
            requested = RunStatus(value["requested_status"])
            status = RunStatus(value["status"])
        except ValueError as exc:
            raise EvidenceError("unknown run status") from exc
        return cls(
            run_id=value["run_id"],
            protocol_id=value["protocol_id"],
            lock_sha256=value["lock_sha256"],
            requested_status=requested,
            status=status,
            integrity_errors=tuple(errors),
            artifacts=FileManifest.from_mapping(value["artifacts"]),
            schema=value["schema"],
        )


def build_evidence_bundle(
    root: Path,
    locked: LockedProtocol,
    *,
    run_id: str,
    requested_status: RunStatus,
    output_files: Iterable[Path] = (),
    evidence_files: Iterable[Path] = (),
    integrity_errors: Iterable[str] = (),
) -> EvidenceBundle:
    """Build exact evidence; any explicit integrity fault dominates PASS/FAIL."""

    locked.verify()
    errors = tuple(sorted(set(integrity_errors)))
    if any(not item for item in errors):
        raise EvidenceError("integrity errors cannot be empty strings")
    if requested_status is RunStatus.INVALID_RUN and not errors:
        raise EvidenceError("an explicitly invalid run requires an integrity reason")
    status = RunStatus.INVALID_RUN if errors else requested_status
    artifacts = build_file_manifest(
        root,
        {FileRole.OUTPUT: output_files, FileRole.EVIDENCE: evidence_files},
    )
    return EvidenceBundle(
        run_id=run_id,
        protocol_id=locked.protocol.protocol_id,
        lock_sha256=locked.sha256,
        requested_status=requested_status,
        status=status,
        integrity_errors=errors,
        artifacts=artifacts,
    )


def evidence_sidecar_path(path: Path) -> Path:
    return path.with_name(f"{path.name}.sha256")


def seal_evidence_bundle(bundle: EvidenceBundle, path: Path) -> str:
    payload = canonical_json_bytes(bundle.to_dict())
    digest = sha256_bytes(payload)
    sidecar = evidence_sidecar_path(path)
    if path.exists() or sidecar.exists():
        raise EvidenceError("evidence bundle or sidecar already exists")
    create_immutable_file(path, payload)
    try:
        create_immutable_file(sidecar, f"{digest}\n".encode("ascii"))
    except BaseException:
        path.unlink(missing_ok=True)
        raise
    return digest


def load_evidence_bundle(
    root: Path,
    path: Path,
    locked: LockedProtocol,
) -> EvidenceBundle:
    """Validate bundle bytes, exact artifacts, and the immutable parent lock."""

    locked.verify()
    expected = read_sha256_sidecar(evidence_sidecar_path(path))
    if sha256_file(path) != expected:
        raise EvidenceError("evidence bundle hash does not match its sidecar")
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise EvidenceError("evidence bundle is not valid UTF-8 JSON") from exc
    bundle = EvidenceBundle.from_mapping(raw)
    if path.read_bytes() != canonical_json_bytes(bundle.to_dict()):
        raise EvidenceError("evidence bundle is not canonical JSON")
    if bundle.lock_sha256 != locked.sha256 or bundle.protocol_id != locked.protocol.protocol_id:
        raise ProtocolError("evidence belongs to a different immutable protocol")
    try:
        verify_file_manifest(root, bundle.artifacts)
    except ProvenanceError as exc:
        raise EvidenceError(str(exc)) from exc
    return bundle
