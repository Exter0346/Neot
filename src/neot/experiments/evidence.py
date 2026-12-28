"""Immutable, exact evidence bundles and fail-closed run status semantics."""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path

from neot.experiments.lock import (
    AccessMode,
    LockedProtocol,
    ProtocolError,
    validate_opening,
)
from neot.experiments.provenance import (
    FileManifest,
    FileRole,
    JsonValue,
    ProvenanceError,
    build_file_manifest,
    canonical_digest,
    canonical_json_bytes,
    read_sealed_json,
    seal_immutable_pair,
    verify_file_manifest,
)

EVIDENCE_SCHEMA = "neot/evidence-bundle/v2"
_IDENTIFIER = re.compile(r"^[a-z0-9][a-z0-9._-]{0,127}$")
_SHA256 = re.compile(r"^[a-f0-9]{64}$")


class EvidenceError(ProvenanceError):
    """Raised when evidence cannot prove its exact locked lineage."""


class RunStatus(StrEnum):
    PASS = "PASS"
    FAIL = "FAIL"
    INVALID_RUN = "INVALID_RUN"


@dataclass(frozen=True, slots=True)
class EvidenceBundle:
    """Outcome of one run, the allocations it evaluated, and the openings that allowed it."""

    run_id: str
    protocol_id: str
    lock_sha256: str
    requested_status: RunStatus
    status: RunStatus
    integrity_errors: tuple[str, ...]
    artifacts: FileManifest
    evaluated_roles: tuple[str, ...]
    opening_sha256: dict[str, str]
    schema: str = EVIDENCE_SCHEMA

    def __post_init__(self) -> None:
        if self.schema != EVIDENCE_SCHEMA:
            raise EvidenceError(f"unsupported evidence schema: {self.schema!r}")
        if not _IDENTIFIER.fullmatch(self.run_id):
            raise EvidenceError(f"invalid run_id: {self.run_id!r}")
        if not _IDENTIFIER.fullmatch(self.protocol_id):
            raise EvidenceError(f"invalid protocol_id: {self.protocol_id!r}")
        if not all(_SHA256.fullmatch(i) for i in (self.lock_sha256, *self.opening_sha256.values())):
            raise EvidenceError("lock and opening hashes must be lowercase hexadecimal SHA256")
        if self.evaluated_roles != tuple(sorted(set(self.evaluated_roles))):
            raise EvidenceError("evaluated_roles must be unique and sorted")
        if not set(self.opening_sha256) <= set(self.evaluated_roles):
            raise EvidenceError("an opening is recorded for a role that was not evaluated")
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
        if self.status is not RunStatus.INVALID_RUN and not self.evaluated_roles:
            raise EvidenceError(f"{self.status.value} requires at least one evaluated role")
        if self.status is RunStatus.PASS and not self.artifacts.entries:
            raise EvidenceError("PASS requires at least one output or evidence file")

    def to_dict(self) -> dict[str, JsonValue]:
        return {
            "artifacts": self.artifacts.to_dict(),
            "evaluated_roles": list(self.evaluated_roles),
            "integrity_errors": list(self.integrity_errors),
            "lock_sha256": self.lock_sha256,
            "opening_sha256": dict(self.opening_sha256),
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
            "evaluated_roles",
            "integrity_errors",
            "lock_sha256",
            "opening_sha256",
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
        roles = value["evaluated_roles"]
        for items in (errors, roles):
            if not isinstance(items, list) or not all(isinstance(item, str) for item in items):
                raise EvidenceError("integrity_errors and evaluated_roles must be string lists")
        openings = value["opening_sha256"]
        if not isinstance(openings, dict) or not all(
            isinstance(item, str) for item in (*openings, *openings.values())
        ):
            raise EvidenceError("opening_sha256 must map roles to hashes")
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
            evaluated_roles=tuple(roles),
            opening_sha256=dict(openings),
            schema=value["schema"],
        )


def _collect_openings(
    locked: LockedProtocol, evaluated_roles: tuple[str, ...]
) -> tuple[dict[str, str], list[str]]:
    """Return marker hashes of valid openings and the violations of all other roles."""

    openings: dict[str, str] = {}
    violations: list[str] = []
    for role in evaluated_roles:
        access = locked.protocol.allocation(role).access
        if access is AccessMode.PROTECTED:
            violations.append(f"protected allocation was evaluated: {role}")
        elif access is AccessMode.SEALED:
            try:
                openings[role] = validate_opening(locked, role)
            except ProvenanceError as exc:
                violations.append(f"sealed allocation without a valid opening: {role}: {exc}")
    return openings, violations


def build_evidence_bundle(
    root: Path,
    locked: LockedProtocol,
    *,
    run_id: str,
    requested_status: RunStatus,
    evaluated_roles: Iterable[str],
    output_files: Iterable[Path] = (),
    evidence_files: Iterable[Path] = (),
    integrity_errors: Iterable[str] = (),
) -> EvidenceBundle:
    """Build exact evidence; any integrity fault dominates the requested PASS or FAIL.

    ``evaluated_roles`` names every allocation whose labels or evaluator the run used. A lock
    that no longer verifies, a sealed role without a valid official opening, and a protected role
    are recorded as integrity errors of an ``INVALID_RUN`` bundle instead of being raised.
    """

    errors = set(integrity_errors)
    if "" in errors:
        raise EvidenceError("integrity errors cannot be empty strings")
    if requested_status is RunStatus.INVALID_RUN and not errors:
        raise EvidenceError("an explicitly invalid run requires an integrity reason")
    try:
        locked.verify()
    except ProvenanceError as exc:
        errors.add(f"protocol verification failed: {exc}")
    roles = tuple(sorted(set(evaluated_roles)))
    openings, violations = _collect_openings(locked, roles)
    errors.update(violations)
    artifacts = build_file_manifest(
        root,
        {FileRole.OUTPUT: output_files, FileRole.EVIDENCE: evidence_files},
    )
    return EvidenceBundle(
        run_id=run_id,
        protocol_id=locked.protocol.protocol_id,
        lock_sha256=locked.sha256,
        requested_status=requested_status,
        status=RunStatus.INVALID_RUN if errors else requested_status,
        integrity_errors=tuple(sorted(errors)),
        artifacts=artifacts,
        evaluated_roles=roles,
        opening_sha256=openings,
    )


def evidence_sidecar_path(path: Path) -> Path:
    return path.with_name(f"{path.name}.sha256")


def seal_evidence_bundle(bundle: EvidenceBundle, path: Path) -> str:
    """Write the bundle exactly once; an identical bundle completes an interrupted write."""

    try:
        return seal_immutable_pair(
            path, canonical_json_bytes(bundle.to_dict()), evidence_sidecar_path(path)
        )
    except ProvenanceError as exc:
        raise EvidenceError(str(exc)) from exc


def load_evidence_bundle(
    root: Path,
    path: Path,
    locked: LockedProtocol,
) -> EvidenceBundle:
    """Validate bundle bytes, exact artifacts, the parent lock, and the recorded openings.

    An ``INVALID_RUN`` bundle records that the lock or an opening failed, so it is returned
    without requiring them to be valid now.
    """

    try:
        raw, digest = read_sealed_json(path, evidence_sidecar_path(path))
        bundle = EvidenceBundle.from_mapping(raw)
        if canonical_digest(bundle.to_dict()) != digest:
            raise EvidenceError("evidence bundle is not canonical JSON")
        verify_file_manifest(root, bundle.artifacts)
    except EvidenceError:
        raise
    except ProvenanceError as exc:
        raise EvidenceError(str(exc)) from exc
    if bundle.lock_sha256 != locked.sha256 or bundle.protocol_id != locked.protocol.protocol_id:
        raise ProtocolError("evidence belongs to a different immutable protocol")
    if bundle.status is not RunStatus.INVALID_RUN:
        locked.verify()
        openings, violations = _collect_openings(locked, bundle.evaluated_roles)
        if violations:
            raise EvidenceError("; ".join(violations))
        if openings != bundle.opening_sha256:
            raise EvidenceError("an official opening differs from the one the evidence recorded")
    return bundle
