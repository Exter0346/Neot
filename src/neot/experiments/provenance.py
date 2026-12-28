"""Deterministic file provenance for immutable experiments.

Manifests contain repository-relative POSIX paths, byte sizes, roles, and
SHA-256 digests.  They intentionally contain no wall-clock timestamp, so the
same files and roles always rebuild to the same canonical JSON and digest.
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import platform
import re
import stat
import uuid
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from enum import StrEnum
from importlib import metadata
from pathlib import Path, PurePosixPath
from typing import TypeAlias

from neot.data.path_safety import portable_relative_key
from neot.storage.atomic import fingerprint_file, publish_file

JsonScalar: TypeAlias = bool | int | float | str | None
JsonValue: TypeAlias = JsonScalar | list["JsonValue"] | dict[str, "JsonValue"]

MANIFEST_SCHEMA = "neot/file-manifest/v1"
PYTHON_KEY = "python"
_SHA256 = re.compile(r"^[a-f0-9]{64}$")
_MOUNT_POINT_TAG = 0xA0000003  # stat.IO_REPARSE_TAG_MOUNT_POINT exists only on Windows


class ProvenanceError(ValueError):
    """Raised when provenance is malformed or no longer matches the files."""


class ImmutableWriteError(ProvenanceError):
    """Raised when an immutable artifact already exists or cannot be sealed."""


class FileRole(StrEnum):
    INPUT = "input"
    CODE = "code"
    CONFIG = "config"
    OUTPUT = "output"
    EVIDENCE = "evidence"


def _validated_json(value: object, path: str = "value") -> JsonValue:
    if value is None or isinstance(value, (str, bool, int)):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ProvenanceError(f"{path} contains a non-finite float")
        return value
    if isinstance(value, list):
        return [_validated_json(item, f"{path}[{index}]") for index, item in enumerate(value)]
    if isinstance(value, Mapping):
        result: dict[str, JsonValue] = {}
        for key, item in value.items():
            if not isinstance(key, str):
                raise ProvenanceError(f"{path} contains a non-string key")
            result[key] = _validated_json(item, f"{path}.{key}")
        return result
    raise ProvenanceError(f"{path} contains unsupported type {type(value).__name__}")


def canonical_json_bytes(value: object) -> bytes:
    """Encode a JSON value with one deterministic, fail-closed representation."""

    validated = _validated_json(value)
    try:
        return json.dumps(
            validated,
            ensure_ascii=False,
            allow_nan=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
    except ValueError as exc:
        raise ProvenanceError(f"value has no canonical UTF-8 JSON form: {exc}") from exc


def sha256_bytes(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def canonical_digest(value: object) -> str:
    return sha256_bytes(canonical_json_bytes(value))


def _fingerprint(path: Path) -> tuple[int, str]:
    try:
        return fingerprint_file(path)
    except OSError as exc:
        raise ProvenanceError(f"cannot read file: {path.name}") from exc


def sha256_file(path: Path) -> str:
    """Hash a file and report an unreadable one as ProvenanceError."""

    return _fingerprint(path)[1]


def _is_link(path: Path) -> bool:
    """Recognize symbolic links and Windows directory junctions."""

    info = os.lstat(path)
    return stat.S_ISLNK(info.st_mode) or getattr(info, "st_reparse_tag", 0) == _MOUNT_POINT_TAG


def _canonical_relative_path(root: Path, path: Path) -> tuple[Path, str]:
    try:
        root_resolved = root.resolve(strict=True)
        candidate = path if path.is_absolute() else root_resolved / path
        resolved = candidate.resolve(strict=True)
    except (OSError, RuntimeError) as exc:
        raise ProvenanceError(f"provenance file is missing or unreadable: {path}") from exc
    try:
        relative = resolved.relative_to(root_resolved)
    except ValueError as exc:
        raise ProvenanceError(f"file is outside provenance root: {path}") from exc
    for part in (candidate, *candidate.parents):
        if part == root_resolved or part.resolve() == root_resolved:
            break
        if _is_link(part):
            raise ProvenanceError(f"symbolic links are not valid provenance inputs: {path}")
    if not resolved.is_file():
        raise ProvenanceError(f"provenance path is not a file: {path}")
    posix = relative.as_posix()
    if not posix or PurePosixPath(posix).is_absolute() or ".." in PurePosixPath(posix).parts:
        raise ProvenanceError(f"invalid relative provenance path: {posix!r}")
    return resolved, posix


@dataclass(frozen=True, slots=True)
class FileRecord:
    path: str
    role: FileRole
    sha256: str
    size_bytes: int

    def __post_init__(self) -> None:
        try:
            canonical = portable_relative_key(self.path)
        except ValueError as error:
            raise ProvenanceError(str(error)) from error
        if canonical != self.path:
            raise ProvenanceError(f"file record path must be relative POSIX: {self.path!r}")
        if not _SHA256.fullmatch(self.sha256):
            raise ProvenanceError("file record sha256 must be lowercase hexadecimal")
        if self.size_bytes < 0:
            raise ProvenanceError("file record size_bytes must be non-negative")

    def to_dict(self) -> dict[str, JsonValue]:
        return {
            "path": self.path,
            "role": self.role.value,
            "sha256": self.sha256,
            "size_bytes": self.size_bytes,
        }

    @classmethod
    def from_mapping(cls, value: object) -> FileRecord:
        if not isinstance(value, Mapping) or set(value) != {
            "path",
            "role",
            "sha256",
            "size_bytes",
        }:
            raise ProvenanceError("invalid file record fields")
        path = value["path"]
        role = value["role"]
        digest = value["sha256"]
        size = value["size_bytes"]
        if not isinstance(path, str) or not isinstance(role, str) or not isinstance(digest, str):
            raise ProvenanceError("invalid file record value types")
        if isinstance(size, bool) or not isinstance(size, int):
            raise ProvenanceError("file record size_bytes must be an integer")
        try:
            parsed_role = FileRole(role)
        except ValueError as exc:
            raise ProvenanceError(f"unknown file role: {role!r}") from exc
        return cls(path=path, role=parsed_role, sha256=digest, size_bytes=size)


@dataclass(frozen=True, slots=True)
class FileManifest:
    entries: tuple[FileRecord, ...]
    schema: str = MANIFEST_SCHEMA

    def __post_init__(self) -> None:
        if self.schema != MANIFEST_SCHEMA:
            raise ProvenanceError(f"unsupported manifest schema: {self.schema!r}")
        ordered = tuple(sorted(self.entries, key=lambda item: (item.role.value, item.path)))
        if self.entries != ordered:
            raise ProvenanceError("file manifest entries are not canonically ordered")
        paths = [entry.path for entry in self.entries]
        if len(paths) != len(set(paths)):
            raise ProvenanceError("file manifest contains duplicate paths")

    @property
    def digest(self) -> str:
        return canonical_digest(self.to_dict())

    def to_dict(self) -> dict[str, JsonValue]:
        return {"entries": [item.to_dict() for item in self.entries], "schema": self.schema}

    @classmethod
    def from_mapping(cls, value: object) -> FileManifest:
        if not isinstance(value, Mapping) or set(value) != {"entries", "schema"}:
            raise ProvenanceError("invalid file manifest fields")
        schema = value["schema"]
        entries = value["entries"]
        if not isinstance(schema, str) or not isinstance(entries, list):
            raise ProvenanceError("invalid file manifest value types")
        return cls(tuple(FileRecord.from_mapping(item) for item in entries), schema=schema)


def build_file_manifest(
    root: Path,
    files_by_role: Mapping[FileRole, Iterable[Path]],
) -> FileManifest:
    """Hash selected files under *root* into a deterministic exact manifest."""

    records: list[FileRecord] = []
    seen: set[str] = set()
    for role, paths in files_by_role.items():
        if not isinstance(role, FileRole):
            raise ProvenanceError(f"invalid manifest role: {role!r}")
        for path in paths:
            resolved, relative = _canonical_relative_path(root, Path(path))
            if relative in seen:
                raise ProvenanceError(f"file assigned more than once: {relative}")
            seen.add(relative)
            size, digest = _fingerprint(resolved)
            records.append(FileRecord(relative, role, digest, size))
    records.sort(key=lambda item: (item.role.value, item.path))
    return FileManifest(tuple(records))


def verify_file_manifest(root: Path, manifest: FileManifest) -> None:
    """Fail closed if any exact manifest file is missing, resized, or mutated."""

    for record in manifest.entries:
        resolved, relative = _canonical_relative_path(root, Path(record.path))
        if relative != record.path:
            raise ProvenanceError(f"manifest path canonicalization changed: {record.path}")
        size, digest = _fingerprint(resolved)
        if size != record.size_bytes:
            raise ProvenanceError(f"size mismatch for {record.path}")
        if digest != record.sha256:
            raise ProvenanceError(f"sha256 mismatch for {record.path}")


def verify_exact_directories(
    root: Path, manifest: FileManifest, directories: Iterable[str]
) -> None:
    """Fail closed if a directory holds a link or a file that the manifest does not list.

    ``__pycache__`` directories are skipped because running the code creates them.
    """

    listed = {entry.path for entry in manifest.entries}
    resolved_root = root.resolve()

    def fail(error: OSError) -> None:
        raise error

    for directory in directories:
        top = resolved_root / directory
        if top.resolve() != top:
            raise ProvenanceError(f"exact directory is reached through a link: {directory}")
        try:
            for current, names, files in os.walk(top, onerror=fail):
                names[:] = [name for name in names if name != "__pycache__"]
                for name in (*names, *files):
                    path = Path(current, name)
                    relative = path.relative_to(resolved_root).as_posix()
                    if _is_link(path):
                        raise ProvenanceError(f"link in exact directory: {relative}")
                    if name in files and relative not in listed:
                        raise ProvenanceError(f"unlisted file in exact directory: {relative}")
        except OSError as exc:
            raise ProvenanceError(f"cannot list exact directory: {directory}") from exc


def capture_environment(distributions: Iterable[str] = ()) -> dict[str, str]:
    """Record the running Python and the installed versions of the named distributions."""

    result = {PYTHON_KEY: f"{platform.python_implementation()} {platform.python_version()}"}
    for name in distributions:
        try:
            result[name] = metadata.version(name)
        except (metadata.PackageNotFoundError, ValueError) as exc:
            raise ProvenanceError(f"distribution is not installed: {name!r}") from exc
    return result


def create_immutable_file(path: Path, payload: bytes) -> None:
    """Create and fsync *path* exactly once; it appears complete or not at all."""

    temporary = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        try:
            with temporary.open("xb") as handle:
                handle.write(payload)
                handle.flush()
                os.fsync(handle.fileno())
            publish_file(temporary, path)
        finally:
            temporary.unlink(missing_ok=True)
    except FileExistsError as exc:
        raise ImmutableWriteError(f"immutable artifact already exists: {path.name}") from exc
    except OSError as exc:
        # strerror names no path, so the message is safe to keep in evidence.
        raise ImmutableWriteError(
            f"cannot create immutable artifact: {path.name}: {exc.strerror or type(exc).__name__}"
        ) from exc


def seal_immutable_pair(path: Path, payload: bytes, sidecar: Path) -> str:
    """Create *path*, then the SHA256 *sidecar* that commits it, and return the digest.

    A crash between the two leaves *path* without a sidecar. Such a file is never trusted, and
    sealing identical bytes again completes it; different bytes are refused.
    """

    digest = sha256_bytes(payload)
    if sidecar.exists():
        raise ImmutableWriteError(f"immutable artifact already exists: {path.name}")
    if not path.exists():
        create_immutable_file(path, payload)
    elif sha256_file(path) != digest:
        raise ImmutableWriteError(
            f"immutable artifact already exists with different content: {path.name}"
        )
    create_immutable_file(sidecar, f"{digest}\n".encode("ascii"))
    return digest


def read_sealed_json(path: Path, sidecar: Path) -> tuple[object, str]:
    """Return a sealed canonical JSON value and its digest, or fail closed."""

    expected = read_sha256_sidecar(sidecar)
    try:
        payload = path.read_bytes()
    except OSError as exc:
        raise ProvenanceError(f"cannot read sealed file: {path.name}") from exc
    digest = sha256_bytes(payload)
    if digest != expected:
        raise ProvenanceError(f"{path.name} was mutated: its hash does not match the sidecar")
    try:
        value: object = json.loads(payload)
    except ValueError as exc:
        raise ProvenanceError(f"{path.name} is not valid UTF-8 JSON") from exc
    if canonical_json_bytes(value) != payload:
        raise ProvenanceError(f"{path.name} is not canonical JSON")
    return value, digest


def read_sha256_sidecar(path: Path) -> str:
    try:
        value = path.read_text(encoding="ascii").strip()
    except (OSError, UnicodeError) as exc:
        raise ProvenanceError(f"cannot read SHA256 sidecar: {path.name}") from exc
    if not _SHA256.fullmatch(value):
        raise ProvenanceError(f"invalid SHA256 sidecar: {path.name}")
    return value
