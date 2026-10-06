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
import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path, PurePosixPath
from typing import TypeAlias

from neot.data.path_safety import portable_relative_key

JsonScalar: TypeAlias = bool | int | float | str | None
JsonValue: TypeAlias = JsonScalar | list["JsonValue"] | dict[str, "JsonValue"]

MANIFEST_SCHEMA = "neot/file-manifest/v1"
_SHA256 = re.compile(r"^[a-f0-9]{64}$")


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
    return json.dumps(
        validated,
        ensure_ascii=False,
        allow_nan=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")


def sha256_bytes(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def canonical_digest(value: object) -> str:
    return sha256_bytes(canonical_json_bytes(value))


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def _canonical_relative_path(root: Path, path: Path) -> tuple[Path, str]:
    root_resolved = root.resolve(strict=True)
    candidate = path if path.is_absolute() else root_resolved / path
    resolved = candidate.resolve(strict=True)
    try:
        relative = resolved.relative_to(root_resolved)
    except ValueError as exc:
        raise ProvenanceError(f"file is outside provenance root: {path}") from exc
    if candidate.is_symlink() or resolved.is_symlink():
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
            records.append(
                FileRecord(relative, role, sha256_file(resolved), resolved.stat().st_size)
            )
    records.sort(key=lambda item: (item.role.value, item.path))
    return FileManifest(tuple(records))


def verify_file_manifest(root: Path, manifest: FileManifest) -> None:
    """Fail closed if any exact manifest file is missing, resized, or mutated."""

    for record in manifest.entries:
        resolved, relative = _canonical_relative_path(root, Path(record.path))
        if relative != record.path:
            raise ProvenanceError(f"manifest path canonicalization changed: {record.path}")
        size = resolved.stat().st_size
        if size != record.size_bytes:
            raise ProvenanceError(f"size mismatch for {record.path}")
        if sha256_file(resolved) != record.sha256:
            raise ProvenanceError(f"sha256 mismatch for {record.path}")


def create_immutable_file(path: Path, payload: bytes) -> None:
    """Create and fsync *path* exactly once; never replace an existing file."""

    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
    except FileExistsError as exc:
        raise ImmutableWriteError(f"immutable artifact already exists: {path}") from exc
    try:
        with os.fdopen(descriptor, "wb") as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
    except BaseException:
        path.unlink(missing_ok=True)
        raise


def read_sha256_sidecar(path: Path) -> str:
    try:
        value = path.read_text(encoding="ascii").strip()
    except (OSError, UnicodeError) as exc:
        raise ProvenanceError(f"cannot read SHA256 sidecar: {path}") from exc
    if not _SHA256.fullmatch(value):
        raise ProvenanceError(f"invalid SHA256 sidecar: {path}")
    return value
