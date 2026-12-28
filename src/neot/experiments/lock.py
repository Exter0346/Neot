"""Generic immutable experiment protocol and one-shot opening controls."""

from __future__ import annotations

import json
import re
import uuid
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from itertools import pairwise
from pathlib import Path

from neot.data.path_safety import contained_path, portable_relative_key
from neot.experiments.provenance import (
    PYTHON_KEY,
    FileManifest,
    JsonValue,
    ProvenanceError,
    canonical_json_bytes,
    capture_environment,
    read_sealed_json,
    read_sha256_sidecar,
    seal_immutable_pair,
    sha256_bytes,
    sha256_file,
    verify_exact_directories,
    verify_file_manifest,
)
from neot.storage.durable_writer import utc_now

PROTOCOL_SCHEMA = "neot/experiment-protocol/v2"
OPENING_SCHEMA = "neot/official-opening/v2"
_IDENTIFIER = re.compile(r"^[a-z0-9][a-z0-9._-]{0,127}$")
_UTC_INSTANT = re.compile(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$")
_UTC_FORMAT = "%Y-%m-%dT%H:%M:%SZ"
_OPENING_ID = re.compile(r"^[a-f0-9]{32}$")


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


@contextmanager
def _protocol_errors() -> Iterator[None]:
    """Report every provenance fault of a protocol operation as ProtocolError."""

    try:
        yield
    except ProtocolError:
        raise
    except ProvenanceError as exc:
        raise ProtocolError(str(exc)) from exc


def _parse_utc(value: str, name: str) -> datetime:
    if not _UTC_INSTANT.fullmatch(value):
        raise ProtocolError(f"{name} must use canonical UTC seconds: YYYY-MM-DDTHH:MM:SSZ")
    try:
        return datetime.strptime(value, _UTC_FORMAT).replace(tzinfo=UTC)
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
        if not isinstance(self.access, AccessMode):
            raise ProtocolError(f"allocation access must be an AccessMode: {self.access!r}")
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


def _portable_key(value: str, name: str) -> str:
    try:
        canonical = portable_relative_key(value)
    except ValueError as exc:
        raise ProtocolError(f"invalid {name}: {value!r}: {exc}") from exc
    if canonical != value:
        raise ProtocolError(f"{name} must be a relative POSIX path: {value!r}")
    return canonical


def _is_within(key: str, directory: str) -> bool:
    return f"{key}/".casefold().startswith(f"{directory}/".casefold())


@dataclass(frozen=True, slots=True)
class ExperimentProtocol:
    """Model-agnostic protocol sealed before an official evaluation opens.

    ``openings_dir`` is the only place where official openings of this protocol are accepted.
    Directories in ``exact_directories`` may hold no file that the manifest does not list. A
    non-empty ``environment``, see ``capture_environment``, binds the interpreter and packages.
    All paths are relative to the experiment root.
    """

    protocol_id: str
    allocations: tuple[Allocation, ...]
    files: FileManifest
    config: dict[str, JsonValue]
    schema: str = PROTOCOL_SCHEMA
    openings_dir: str = "openings"
    exact_directories: tuple[str, ...] = ()
    environment: dict[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if self.schema != PROTOCOL_SCHEMA:
            raise ProtocolError(f"unsupported protocol schema: {self.schema!r}")
        _identifier(self.protocol_id, "protocol_id")
        _validate_allocations(self.allocations)
        _portable_key(self.openings_dir, "openings_dir")
        roles = [item.role for item in self.allocations]
        markers = [*map(self.opening_key, roles), *map(self.opening_sidecar_key, roles)]
        for marker in markers:
            _portable_key(marker, "opening marker path")
        if self.exact_directories != tuple(sorted(set(self.exact_directories))):
            raise ProtocolError("exact_directories must be unique and sorted")
        for directory in self.exact_directories:
            _portable_key(directory, "exact directory")
            if any(_is_within(marker, directory) for marker in markers):
                raise ProtocolError("official openings cannot be inside an exact directory")
        if self.environment and PYTHON_KEY not in self.environment:
            raise ProtocolError(f"environment must include the {PYTHON_KEY!r} version")
        with _protocol_errors():
            # Canonical serialization validates nested config values and non-finite floats.
            canonical_json_bytes(self.config)

    def opening_key(self, role: str) -> str:
        """Return the root-relative path of the official opening marker for *role*."""

        return f"{self.openings_dir}/{self.protocol_id}/{role}.official-opening.json"

    def opening_sidecar_key(self, role: str) -> str:
        """Return the root-relative path of the marker's SHA256 sidecar.

        It names the protocol, not the lock file, so every copy of a lock under one root shares
        one opening. It is outside ``openings_dir``, so emptying that does not allow another.
        """

        marker = f"{self.protocol_id}/{role}.official-opening.json"
        return f"{self.openings_dir}-sidecars/{marker}.sha256"

    def allocation(self, role: str) -> Allocation:
        for item in self.allocations:
            if item.role == role:
                return item
        raise ProtocolError(f"unknown allocation role: {role!r}")

    def to_dict(self) -> dict[str, JsonValue]:
        return {
            "allocations": [item.to_dict() for item in self.allocations],
            "config": self.config,
            "environment": dict(self.environment),
            "exact_directories": list(self.exact_directories),
            "files": self.files.to_dict(),
            "openings_dir": self.openings_dir,
            "protocol_id": self.protocol_id,
            "schema": self.schema,
        }

    @classmethod
    def from_mapping(cls, value: object) -> ExperimentProtocol:
        if not isinstance(value, Mapping) or set(value) != {
            "allocations",
            "config",
            "environment",
            "exact_directories",
            "files",
            "openings_dir",
            "protocol_id",
            "schema",
        }:
            raise ProtocolError(f"protocol fields do not match schema {PROTOCOL_SCHEMA!r}")
        allocations = value["allocations"]
        config = value["config"]
        environment = value["environment"]
        directories = value["exact_directories"]
        strings = (value["protocol_id"], value["schema"], value["openings_dir"])
        if (
            not isinstance(allocations, list)
            or not isinstance(config, dict)
            or not isinstance(environment, dict)
            or not isinstance(directories, list)
            or not all(
                isinstance(item, str)
                for item in (*strings, *directories, *environment, *environment.values())
            )
        ):
            raise ProtocolError("invalid experiment protocol value types")
        protocol_id, schema, openings_dir = strings
        with _protocol_errors():
            return cls(
                protocol_id=protocol_id,
                allocations=tuple(Allocation.from_mapping(item) for item in allocations),
                files=FileManifest.from_mapping(value["files"]),
                config=json.loads(canonical_json_bytes(config)),
                schema=schema,
                openings_dir=openings_dir,
                exact_directories=tuple(directories),
                environment=dict(environment),
            )


def _verify_sealed_state(root: Path, protocol: ExperimentProtocol) -> None:
    """Compare the files, exact directories, and environment with the protocol."""

    if not protocol.files.entries:
        raise ProtocolError("a protocol with an empty file manifest protects nothing")
    verify_file_manifest(root, protocol.files)
    verify_exact_directories(root, protocol.files, protocol.exact_directories)
    if protocol.environment:
        current = capture_environment(
            name for name in sorted(protocol.environment) if name != PYTHON_KEY
        )
        changed = [
            f"{name} {protocol.environment[name]} is now {current[name]}"
            for name in sorted(current)
            if current[name] != protocol.environment[name]
        ]
        if changed:
            raise ProtocolError(f"environment differs from the lock: {', '.join(changed)}")


@dataclass(frozen=True, slots=True)
class LockedProtocol:
    root: Path
    lock_path: Path
    sha256_path: Path
    sha256: str
    protocol: ExperimentProtocol
    clock: Callable[[], datetime] = field(default=utc_now, compare=False, repr=False)

    def now(self) -> datetime:
        """Read the clock that decides whether a sealed allocation may open."""

        value = self.clock()
        if value.tzinfo is None:
            raise ProtocolError("the opening clock must return a timezone-aware datetime")
        return value.astimezone(UTC).replace(microsecond=0)

    def verify(self) -> None:
        with _protocol_errors():
            material = canonical_json_bytes(self.protocol.to_dict())
            if sha256_bytes(material) != self.sha256:
                raise ProtocolError("in-memory protocol/config serialization was mutated")
            expected = read_sha256_sidecar(self.sha256_path)
            actual = sha256_file(self.lock_path)
            if expected != self.sha256 or actual != self.sha256:
                raise ProtocolError("protocol lock or SHA256 sidecar was mutated")
            _verify_sealed_state(self.root, self.protocol)


def lock_sidecar_path(lock_path: Path) -> Path:
    return lock_path.with_name(f"{lock_path.name}.sha256")


def seal_protocol(
    root: Path,
    protocol: ExperimentProtocol,
    lock_path: Path,
    *,
    clock: Callable[[], datetime] = utc_now,
) -> LockedProtocol:
    """Verify the sealed state and write an immutable canonical protocol exactly once.

    Sealing the same protocol again completes a lock whose sidecar a crash prevented.
    """

    with _protocol_errors():
        _verify_sealed_state(root, protocol)
        resolved_root = root.resolve()
        resolved_lock = lock_path.resolve()
        for directory in protocol.exact_directories:
            if resolved_lock.is_relative_to(resolved_root / directory):
                raise ProtocolError("the lock cannot be inside an exact directory")
        payload = canonical_json_bytes(protocol.to_dict())
        sidecar = lock_sidecar_path(resolved_lock)
        digest = seal_immutable_pair(resolved_lock, payload, sidecar)
    return LockedProtocol(resolved_root, resolved_lock, sidecar, digest, protocol, clock)


def load_locked_protocol(
    root: Path,
    lock_path: Path,
    *,
    clock: Callable[[], datetime] = utc_now,
    verify: bool = True,
) -> LockedProtocol:
    """Load a sealed protocol and verify everything it binds.

    ``verify=False`` still checks the lock against its sidecar but not the files, directories, or
    environment. Use it only to record an ``INVALID_RUN`` for a lock that no longer verifies:
    access and opening requests verify again and are refused.
    """

    resolved_lock = lock_path.resolve()
    sidecar = lock_sidecar_path(resolved_lock)
    with _protocol_errors():
        raw, digest = read_sealed_json(resolved_lock, sidecar)
        protocol = ExperimentProtocol.from_mapping(raw)
    locked = LockedProtocol(root.resolve(), resolved_lock, sidecar, digest, protocol, clock)
    if verify:
        locked.verify()
    return locked


def _opening_path(locked: LockedProtocol, key: str) -> Path:
    try:
        return contained_path(locked.root, key)
    except ValueError as exc:
        raise ProtocolError(f"openings directory leaves the experiment root: {exc}") from exc


def opening_marker_path(locked: LockedProtocol, role: str) -> Path:
    """Return the only accepted marker location, inside the sealed openings directory."""

    locked.protocol.allocation(role)
    return _opening_path(locked, locked.protocol.opening_key(role))


def opening_sidecar_path(locked: LockedProtocol, role: str) -> Path:
    """Return the only accepted location of the marker's SHA256 sidecar."""

    locked.protocol.allocation(role)
    return _opening_path(locked, locked.protocol.opening_sidecar_key(role))


def _sealed_allocation(locked: LockedProtocol, role: str) -> Allocation:
    allocation = locked.protocol.allocation(role)
    if allocation.access is not AccessMode.SEALED:
        raise ProtocolError("official opening is valid only for a sealed allocation")
    return allocation


def _check_opening(locked: LockedProtocol, role: str, value: object) -> None:
    """Accept only a marker of this lock, opened after the boundary and not in the future."""

    allocation = _sealed_allocation(locked, role)
    texts = {"opened_at_utc", "opening_id", "recorded_at_utc"}
    fixed: dict[str, JsonValue] = {
        "allocation": allocation.to_dict(),
        "file_manifest_sha256": locked.protocol.files.digest,
        "lock_sha256": locked.sha256,
        "protocol_id": locked.protocol.protocol_id,
        "resource_authority": [ResourceKind.LABELS.value, ResourceKind.EVALUATOR.value],
        "schema": OPENING_SCHEMA,
    }
    if (
        not isinstance(value, dict)
        or {k: v for k, v in value.items() if k not in {*texts, "system_clock"}} != fixed
        or not all(isinstance(value.get(key), str) for key in texts)
        or not isinstance(value.get("system_clock"), bool)
        or not _OPENING_ID.fullmatch(value["opening_id"])
    ):
        raise ProtocolError("official opening marker does not match the locked protocol")
    opened = _parse_utc(value["opened_at_utc"], "opened_at_utc")
    recorded = _parse_utc(value["recorded_at_utc"], "recorded_at_utc")
    if opened < _parse_utc(allocation.end_utc_exclusive, "end_utc_exclusive"):
        raise ProtocolError("official opening is dated before the sealed allocation boundary")
    if not opened <= recorded <= locked.now():
        raise ProtocolError("official opening is dated in the future")


def open_official(
    locked: LockedProtocol,
    role: str,
    *,
    opened_at_utc: str | None = None,
) -> Path:
    """Create the one and only official opening marker for a sealed allocation.

    The clock of *locked* must have passed the end-exclusive boundary. ``opened_at_utc`` defaults
    to that clock; a declared time must lie between the boundary and the clock, and the marker
    records both, and whether the clock was the default one. Calling again after a crash between
    the marker and its sidecar completes the interrupted opening with its original marker.
    """

    locked.verify()
    allocation = _sealed_allocation(locked, role)
    now = locked.now()
    boundary = _parse_utc(allocation.end_utc_exclusive, "end_utc_exclusive")
    opened = now if opened_at_utc is None else _parse_utc(opened_at_utc, "opened_at_utc")
    if min(opened, now) < boundary:
        raise ProtocolError("sealed allocation cannot open before its end-exclusive boundary")
    if opened > now:
        raise ProtocolError("opened_at_utc is in the future")
    marker = opening_marker_path(locked, role)
    sidecar = opening_sidecar_path(locked, role)
    if sidecar.exists():
        state = "" if marker.exists() else ", but its marker is missing"
        raise ProtocolError(f"official opening already exists for role {role!r}{state}")
    body: dict[str, JsonValue] = {
        "allocation": allocation.to_dict(),
        "file_manifest_sha256": locked.protocol.files.digest,
        "lock_sha256": locked.sha256,
        "opened_at_utc": opened.strftime(_UTC_FORMAT),
        "opening_id": uuid.uuid4().hex,
        "protocol_id": locked.protocol.protocol_id,
        "recorded_at_utc": now.strftime(_UTC_FORMAT),
        "resource_authority": [ResourceKind.LABELS.value, ResourceKind.EVALUATOR.value],
        "schema": OPENING_SCHEMA,
        "system_clock": locked.clock is utc_now,
    }
    with _protocol_errors():
        payload = canonical_json_bytes(body)
        if marker.exists():
            payload = _interrupted_opening(locked, role, marker)
        seal_immutable_pair(marker, payload, sidecar)
    return marker


def _interrupted_opening(locked: LockedProtocol, role: str, marker: Path) -> bytes:
    try:
        payload = marker.read_bytes()
        value: object = json.loads(payload)
    except (OSError, ValueError) as exc:
        raise ProtocolError("official opening marker is invalid") from exc
    _check_opening(locked, role, value)
    if canonical_json_bytes(value) != payload:
        raise ProtocolError("official opening marker is not canonical JSON")
    return payload


def validate_opening(locked: LockedProtocol, role: str) -> str:
    """Return the marker SHA256 of a valid official opening, or fail closed."""

    marker = opening_marker_path(locked, role)
    sidecar = opening_sidecar_path(locked, role)
    if not marker.exists() or not sidecar.exists():
        raise ProtocolError(f"official opening is absent or incomplete for role {role!r}")
    with _protocol_errors():
        value, digest = read_sealed_json(marker, sidecar)
    _check_opening(locked, role, value)
    return digest


def authorize_access(locked: LockedProtocol, role: str, resource: ResourceKind) -> None:
    """Fail closed unless the immutable protocol authorizes the requested resource."""

    locked.verify()
    allocation = locked.protocol.allocation(role)
    if allocation.access is AccessMode.PROTECTED:
        raise ProtocolError(f"protected allocation {role!r} cannot be accessed")
    if allocation.access is AccessMode.DEVELOPMENT or resource is ResourceKind.INPUT:
        return
    validate_opening(locked, role)
