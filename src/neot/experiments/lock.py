"""Generic immutable experiment protocol and one-shot opening controls."""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from itertools import pairwise
from pathlib import Path

from neot.experiments.provenance import (
    FileManifest,
    JsonValue,
    ProvenanceError,
    canonical_json_bytes,
    create_immutable_file,
    read_sha256_sidecar,
    sha256_bytes,
    sha256_file,
    verify_file_manifest,
)

PROTOCOL_SCHEMA = "neot/experiment-protocol/v1"
OPENING_SCHEMA = "neot/official-opening/v1"
_IDENTIFIER = re.compile(r"^[a-z0-9][a-z0-9._-]{0,127}$")
_UTC_INSTANT = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$")


class ProtocolError(ProvenanceError):
    """Raised when a protocol or protected access violates its contract."""


class AccessMode(StrEnum):
    DEVELOPMENT = "development"
    SEALED = "sealed"
    PROTECTED = "protected"


class ResourceKind(StrEnum):
    INPUT = "input"
    LABELS = "labels"
    EVALUATOR = "evaluator"


def _parse_utc(value: str, name: str) -> datetime:
    if not _UTC_INSTANT.fullmatch(value):
        raise ProtocolError(f"{name} must use canonical UTC seconds: YYYY-MM-DDTHH:MM:SSZ")
    try:
        return datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=UTC)
    except ValueError as exc:
        raise ProtocolError(f"invalid {name}: {value!r}") from exc


def _identifier(value: str, name: str) -> str:
    if not _IDENTIFIER.fullmatch(value):
        raise ProtocolError(f"invalid {name}: {value!r}")
    return value


@dataclass(frozen=True, slots=True)
class Allocation:
    """One deterministic, end-exclusive time allocation."""

    role: str
    start_utc: str
    end_utc_exclusive: str
    access: AccessMode

    def __post_init__(self) -> None:
        _identifier(self.role, "allocation role")
        start = _parse_utc(self.start_utc, "start_utc")
        end = _parse_utc(self.end_utc_exclusive, "end_utc_exclusive")
        if start >= end:
            raise ProtocolError(f"allocation {self.role!r} is empty or reversed")

    def to_dict(self) -> dict[str, JsonValue]:
        return {
            "access": self.access.value,
            "end_utc_exclusive": self.end_utc_exclusive,
            "role": self.role,
            "start_utc": self.start_utc,
        }

    @classmethod
    def from_mapping(cls, value: object) -> Allocation:
        if not isinstance(value, Mapping) or set(value) != {
            "access",
            "end_utc_exclusive",
            "role",
            "start_utc",
        }:
            raise ProtocolError("invalid allocation fields")
        fields = (value["role"], value["start_utc"], value["end_utc_exclusive"])
        if not all(isinstance(item, str) for item in fields) or not isinstance(
            value["access"], str
        ):
            raise ProtocolError("invalid allocation value types")
        try:
            access = AccessMode(value["access"])
        except ValueError as exc:
            raise ProtocolError(f"unknown allocation access: {value['access']!r}") from exc
        role, start, end = fields
        return cls(role, start, end, access)


def _validate_allocations(allocations: tuple[Allocation, ...]) -> None:
    canonical = tuple(
        sorted(allocations, key=lambda item: (item.start_utc, item.end_utc_exclusive))
    )
    if allocations != canonical:
        raise ProtocolError("allocations are not in deterministic chronological order")
    roles = [item.role for item in allocations]
    if len(roles) != len(set(roles)):
        raise ProtocolError("allocation roles must be unique")
    for left, right in pairwise(allocations):
        if _parse_utc(left.end_utc_exclusive, "end") > _parse_utc(right.start_utc, "start"):
            raise ProtocolError(f"allocations overlap: {left.role!r} and {right.role!r}")


@dataclass(frozen=True, slots=True)
class ExperimentProtocol:
    """Model-agnostic protocol sealed before an official evaluation opens."""

    protocol_id: str
    allocations: tuple[Allocation, ...]
    files: FileManifest
    config: dict[str, JsonValue]
    schema: str = PROTOCOL_SCHEMA

    def __post_init__(self) -> None:
        if self.schema != PROTOCOL_SCHEMA:
            raise ProtocolError(f"unsupported protocol schema: {self.schema!r}")
        _identifier(self.protocol_id, "protocol_id")
        _validate_allocations(self.allocations)
        # Canonical serialization validates nested config values and non-finite floats.
        canonical_json_bytes(self.config)

    def allocation(self, role: str) -> Allocation:
        for item in self.allocations:
            if item.role == role:
                return item
        raise ProtocolError(f"unknown allocation role: {role!r}")

    def to_dict(self) -> dict[str, JsonValue]:
        return {
            "allocations": [item.to_dict() for item in self.allocations],
            "config": self.config,
            "files": self.files.to_dict(),
            "protocol_id": self.protocol_id,
            "schema": self.schema,
        }

    @classmethod
    def from_mapping(cls, value: object) -> ExperimentProtocol:
        if not isinstance(value, Mapping) or set(value) != {
            "allocations",
            "config",
            "files",
            "protocol_id",
            "schema",
        }:
            raise ProtocolError("invalid experiment protocol fields")
        allocations = value["allocations"]
        config = value["config"]
        protocol_id = value["protocol_id"]
        schema = value["schema"]
        if (
            not isinstance(allocations, list)
            or not isinstance(config, dict)
            or not isinstance(protocol_id, str)
            or not isinstance(schema, str)
        ):
            raise ProtocolError("invalid experiment protocol value types")
        parsed_config = canonical_json_bytes(config)
        decoded_config = json.loads(parsed_config.decode("utf-8"))
        if not isinstance(decoded_config, dict):  # pragma: no cover - defended above
            raise ProtocolError("protocol config must be an object")
        return cls(
            protocol_id=protocol_id,
            allocations=tuple(Allocation.from_mapping(item) for item in allocations),
            files=FileManifest.from_mapping(value["files"]),
            config=decoded_config,
            schema=schema,
        )


@dataclass(frozen=True, slots=True)
class LockedProtocol:
    root: Path
    lock_path: Path
    sha256_path: Path
    sha256: str
    protocol: ExperimentProtocol

    def verify(self) -> None:
        try:
            material = canonical_json_bytes(self.protocol.to_dict())
            if sha256_bytes(material) != self.sha256:
                raise ProtocolError("in-memory protocol/config serialization was mutated")
            expected = read_sha256_sidecar(self.sha256_path)
            actual = sha256_file(self.lock_path)
            if expected != self.sha256 or actual != self.sha256:
                raise ProtocolError("protocol lock or SHA256 sidecar was mutated")
            verify_file_manifest(self.root, self.protocol.files)
        except ProvenanceError as exc:
            if isinstance(exc, ProtocolError):
                raise
            raise ProtocolError(str(exc)) from exc


def lock_sidecar_path(lock_path: Path) -> Path:
    return lock_path.with_name(f"{lock_path.name}.sha256")


def seal_protocol(root: Path, protocol: ExperimentProtocol, lock_path: Path) -> LockedProtocol:
    """Verify source files and write an immutable canonical protocol exactly once."""

    verify_file_manifest(root, protocol.files)
    payload = canonical_json_bytes(protocol.to_dict())
    digest = sha256_bytes(payload)
    sidecar = lock_sidecar_path(lock_path)
    if lock_path.exists() or sidecar.exists():
        raise ProtocolError("protocol lock or sidecar already exists")
    create_immutable_file(lock_path, payload)
    try:
        create_immutable_file(sidecar, f"{digest}\n".encode("ascii"))
    except BaseException:
        lock_path.unlink(missing_ok=True)
        raise
    return LockedProtocol(root.resolve(), lock_path.resolve(), sidecar.resolve(), digest, protocol)


def load_locked_protocol(root: Path, lock_path: Path) -> LockedProtocol:
    sidecar = lock_sidecar_path(lock_path)
    expected = read_sha256_sidecar(sidecar)
    actual = sha256_file(lock_path)
    if actual != expected:
        raise ProtocolError("protocol lock hash does not match its sidecar")
    try:
        raw = json.loads(lock_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise ProtocolError("protocol lock is not valid UTF-8 JSON") from exc
    protocol = ExperimentProtocol.from_mapping(raw)
    if lock_path.read_bytes() != canonical_json_bytes(protocol.to_dict()):
        raise ProtocolError("protocol lock is not canonical JSON")
    locked = LockedProtocol(
        root.resolve(), lock_path.resolve(), sidecar.resolve(), actual, protocol
    )
    locked.verify()
    return locked


def opening_marker_path(openings_root: Path, role: str) -> Path:
    _identifier(role, "allocation role")
    return openings_root / f"{role}.official-opening.json"


def _opening_sidecar(marker: Path) -> Path:
    return marker.with_name(f"{marker.name}.sha256")


def open_official(
    locked: LockedProtocol,
    role: str,
    *,
    openings_root: Path,
    opened_at_utc: str,
) -> Path:
    """Create the one and only official opening marker for a sealed allocation."""

    locked.verify()
    allocation = locked.protocol.allocation(role)
    if allocation.access is not AccessMode.SEALED:
        raise ProtocolError("official opening is valid only for a sealed allocation")
    opened = _parse_utc(opened_at_utc, "opened_at_utc")
    if opened < _parse_utc(allocation.end_utc_exclusive, "end_utc_exclusive"):
        raise ProtocolError("sealed allocation cannot open before its end-exclusive boundary")
    marker = opening_marker_path(openings_root, role)
    sidecar = _opening_sidecar(marker)
    if marker.exists() or sidecar.exists():
        raise ProtocolError(f"official opening already exists for role {role!r}")
    body: dict[str, JsonValue] = {
        "allocation": allocation.to_dict(),
        "file_manifest_sha256": locked.protocol.files.digest,
        "lock_sha256": locked.sha256,
        "opened_at_utc": opened_at_utc,
        "protocol_id": locked.protocol.protocol_id,
        "resource_authority": [ResourceKind.LABELS.value, ResourceKind.EVALUATOR.value],
        "schema": OPENING_SCHEMA,
    }
    payload = canonical_json_bytes(body)
    digest = sha256_bytes(payload)
    create_immutable_file(marker, payload)
    try:
        create_immutable_file(sidecar, f"{digest}\n".encode("ascii"))
    except BaseException:
        marker.unlink(missing_ok=True)
        raise
    return marker


def validate_opening(locked: LockedProtocol, role: str, openings_root: Path) -> None:
    marker = opening_marker_path(openings_root, role)
    sidecar = _opening_sidecar(marker)
    try:
        expected = read_sha256_sidecar(sidecar)
    except ProvenanceError as exc:
        raise ProtocolError(f"official opening is absent or invalid for role {role!r}") from exc
    if sha256_file(marker) != expected:
        raise ProtocolError("official opening marker was mutated")
    try:
        raw = json.loads(marker.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise ProtocolError("official opening marker is invalid") from exc
    allocation = locked.protocol.allocation(role)
    expected_fields: dict[str, JsonValue] = {
        "allocation": allocation.to_dict(),
        "file_manifest_sha256": locked.protocol.files.digest,
        "lock_sha256": locked.sha256,
        "opened_at_utc": raw.get("opened_at_utc") if isinstance(raw, dict) else None,
        "protocol_id": locked.protocol.protocol_id,
        "resource_authority": [ResourceKind.LABELS.value, ResourceKind.EVALUATOR.value],
        "schema": OPENING_SCHEMA,
    }
    if not isinstance(raw, dict) or raw != expected_fields:
        raise ProtocolError("official opening marker does not match the locked protocol")
    opened = raw["opened_at_utc"]
    if not isinstance(opened, str):
        raise ProtocolError("official opening time is invalid")
    if _parse_utc(opened, "opened_at_utc") < _parse_utc(
        allocation.end_utc_exclusive, "end_utc_exclusive"
    ):
        raise ProtocolError("official opening predates the sealed allocation boundary")
    if marker.read_bytes() != canonical_json_bytes(raw):
        raise ProtocolError("official opening marker is not canonical JSON")


def authorize_access(
    locked: LockedProtocol,
    role: str,
    resource: ResourceKind,
    *,
    openings_root: Path,
) -> None:
    """Fail closed unless the immutable protocol authorizes the requested resource."""

    locked.verify()
    allocation = locked.protocol.allocation(role)
    if allocation.access is AccessMode.PROTECTED:
        raise ProtocolError(f"protected allocation {role!r} cannot be accessed")
    if allocation.access is AccessMode.DEVELOPMENT or resource is ResourceKind.INPUT:
        return
    validate_opening(locked, role, openings_root)
