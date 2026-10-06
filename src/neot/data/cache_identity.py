"""Content-bound cache identities and crash-safe commit receipts."""

from __future__ import annotations

import hashlib
import json
import os
import platform
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path

from neot.data.path_safety import contained_path, portable_relative_key
from neot.storage.durable_writer import atomic_write_json


class CacheIntegrityError(RuntimeError):
    """Raised when cached bytes do not match their frozen identity or receipt."""


class CacheState(StrEnum):
    NEW = "new"
    PARTIAL = "partial"
    COMMITTED = "committed"


_RESERVED_CACHE_NAMES = frozenset({"identity.json", "progress.json", "receipt.json"})


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        while block := stream.read(8 * 1024 * 1024):
            digest.update(block)
    return digest.hexdigest()


def canonical_digest(value: object) -> str:
    encoded = json.dumps(
        value,
        ensure_ascii=False,
        allow_nan=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _safe_relative(value: str) -> str:
    try:
        safe = portable_relative_key(value)
    except ValueError as error:
        raise CacheIntegrityError(str(error)) from error
    if safe in _RESERVED_CACHE_NAMES:
        raise CacheIntegrityError("cache artifact path is reserved metadata")
    return safe


def _contained(root: Path, key: str) -> Path:
    try:
        return contained_path(root, key)
    except ValueError as error:
        raise CacheIntegrityError(str(error)) from error


@dataclass(frozen=True, slots=True)
class ArtifactFingerprint:
    logical_name: str
    sha256: str
    size_bytes: int
    row_count: int | None = None

    def __post_init__(self) -> None:
        _safe_relative(self.logical_name)
        if len(self.sha256) != 64 or any(char not in "0123456789abcdef" for char in self.sha256):
            raise CacheIntegrityError("artifact sha256 must be lowercase hexadecimal")
        if self.size_bytes < 0:
            raise CacheIntegrityError("artifact size cannot be negative")
        if self.row_count is not None and self.row_count < 0:
            raise CacheIntegrityError("artifact row_count cannot be negative")

    def to_dict(self) -> dict[str, object]:
        return {
            "logical_name": self.logical_name,
            "sha256": self.sha256,
            "size_bytes": self.size_bytes,
            "row_count": self.row_count,
        }

    @classmethod
    def from_mapping(cls, value: Mapping[str, object]) -> ArtifactFingerprint:
        row_count = value.get("row_count")
        raw_size = value.get("size_bytes")
        if not isinstance(raw_size, int) or isinstance(raw_size, bool):
            raise CacheIntegrityError("artifact size_bytes must be an integer")
        if row_count is not None and (
            not isinstance(row_count, int) or isinstance(row_count, bool)
        ):
            raise CacheIntegrityError("artifact row_count must be an integer or null")
        return cls(
            logical_name=str(value["logical_name"]),
            sha256=str(value["sha256"]),
            size_bytes=raw_size,
            row_count=row_count,
        )


def fingerprint_file(
    path: Path,
    *,
    logical_name: str,
    row_count: int | None = None,
) -> ArtifactFingerprint:
    if not path.is_file():
        raise CacheIntegrityError(f"artifact does not exist: {path}")
    return ArtifactFingerprint(
        logical_name=_safe_relative(logical_name),
        sha256=sha256_file(path),
        size_bytes=path.stat().st_size,
        row_count=row_count,
    )


@dataclass(frozen=True, slots=True)
class CacheIdentity:
    contract: str
    schema_version: str
    source_artifacts: tuple[ArtifactFingerprint, ...]
    implementation_artifacts: tuple[ArtifactFingerprint, ...]
    config_sha256: str
    python_implementation: str = platform.python_implementation()
    python_version: str = platform.python_version()
    identity_version: str = "neot_cache_identity/v1"

    def __post_init__(self) -> None:
        if not self.contract or not self.schema_version:
            raise CacheIntegrityError("cache contract and schema version are required")
        if not self.source_artifacts or not self.implementation_artifacts:
            raise CacheIntegrityError("cache identity requires source and implementation artifacts")
        if len(self.config_sha256) != 64 or any(
            char not in "0123456789abcdef" for char in self.config_sha256
        ):
            raise CacheIntegrityError("config_sha256 must be a SHA256 digest")
        for group in (self.source_artifacts, self.implementation_artifacts):
            names = [artifact.logical_name for artifact in group]
            if len(names) != len(set(names)):
                raise CacheIntegrityError("cache identity artifact names must be unique")

    def to_dict(self) -> dict[str, object]:
        return {
            "identity_version": self.identity_version,
            "contract": self.contract,
            "schema_version": self.schema_version,
            "source_artifacts": [item.to_dict() for item in self.source_artifacts],
            "implementation_artifacts": [item.to_dict() for item in self.implementation_artifacts],
            "config_sha256": self.config_sha256,
            "python_implementation": self.python_implementation,
            "python_version": self.python_version,
        }

    @property
    def digest(self) -> str:
        return canonical_digest(self.to_dict())

    @classmethod
    def from_mapping(cls, value: Mapping[str, object]) -> CacheIdentity:
        source = value.get("source_artifacts")
        implementation = value.get("implementation_artifacts")
        if not isinstance(source, list) or not isinstance(implementation, list):
            raise CacheIntegrityError("cache identity artifact groups must be arrays")
        if not all(isinstance(item, Mapping) for item in source + implementation):
            raise CacheIntegrityError("cache identity artifacts must be objects")
        return cls(
            identity_version=str(value["identity_version"]),
            contract=str(value["contract"]),
            schema_version=str(value["schema_version"]),
            source_artifacts=tuple(ArtifactFingerprint.from_mapping(item) for item in source),
            implementation_artifacts=tuple(
                ArtifactFingerprint.from_mapping(item) for item in implementation
            ),
            config_sha256=str(value["config_sha256"]),
            python_implementation=str(value["python_implementation"]),
            python_version=str(value["python_version"]),
        )


def build_cache_identity(
    *,
    contract: str,
    schema_version: str,
    source_artifacts: Sequence[ArtifactFingerprint],
    implementation_artifacts: Sequence[ArtifactFingerprint],
    config: Mapping[str, object],
) -> CacheIdentity:
    return CacheIdentity(
        contract=contract,
        schema_version=schema_version,
        source_artifacts=tuple(sorted(source_artifacts, key=lambda item: item.logical_name)),
        implementation_artifacts=tuple(
            sorted(implementation_artifacts, key=lambda item: item.logical_name)
        ),
        config_sha256=canonical_digest(config),
    )


def _load_object(path: Path) -> dict[str, object]:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise CacheIntegrityError(f"invalid cache metadata: {path.name}") from error
    if not isinstance(value, dict):
        raise CacheIntegrityError(f"cache metadata must be an object: {path.name}")
    return value


def _artifact_list(value: object) -> tuple[ArtifactFingerprint, ...]:
    if not isinstance(value, list) or not all(isinstance(item, Mapping) for item in value):
        raise CacheIntegrityError("receipt outputs must be an array of objects")
    return tuple(ArtifactFingerprint.from_mapping(item) for item in value)


def validate_cache_directory(
    path: Path, identity: CacheIdentity
) -> tuple[ArtifactFingerprint, ...]:
    identity_path = path / "identity.json"
    receipt_path = path / "receipt.json"
    if not identity_path.is_file() or not receipt_path.is_file():
        raise CacheIntegrityError("partial cache has no complete identity/receipt pair")
    stored_identity = CacheIdentity.from_mapping(_load_object(identity_path))
    directory_digest = path.name.lstrip(".").removesuffix(".partial")
    if stored_identity != identity or directory_digest != identity.digest:
        raise CacheIntegrityError("cache identity mismatch")
    receipt = _load_object(receipt_path)
    claimed_digest = receipt.pop("receipt_sha256", None)
    if claimed_digest != canonical_digest(receipt):
        raise CacheIntegrityError("cache receipt digest mismatch")
    if receipt.get("identity_digest") != identity.digest or receipt.get("complete") is not True:
        raise CacheIntegrityError("cache receipt is incomplete or belongs to another identity")
    outputs = _artifact_list(receipt.get("outputs"))
    if not outputs:
        raise CacheIntegrityError("committed cache must contain at least one output")
    names = [artifact.logical_name for artifact in outputs]
    if len(names) != len(set(names)):
        raise CacheIntegrityError("cache receipt contains duplicate outputs")
    for artifact in outputs:
        output = _contained(path, artifact.logical_name)
        if not output.is_file():
            raise CacheIntegrityError(f"missing cached output {artifact.logical_name}")
        actual = fingerprint_file(
            output,
            logical_name=artifact.logical_name,
            row_count=artifact.row_count,
        )
        if actual != artifact:
            raise CacheIntegrityError(f"cached output corruption: {artifact.logical_name}")
    return outputs


class CacheTransaction:
    """A recoverable staging directory promoted only after receipt validation."""

    def __init__(self, root: Path, identity: CacheIdentity) -> None:
        self.root = root
        self.identity = identity
        self.final_path = _contained(root, identity.digest)
        self.partial_path = _contained(root, f".{identity.digest}.partial")
        root.mkdir(parents=True, exist_ok=True)
        if self.final_path.exists() and self.partial_path.exists():
            raise CacheIntegrityError("committed and partial cache coexist")
        if self.final_path.exists():
            validate_cache_directory(self.final_path, identity)
            self.state = CacheState.COMMITTED
            return
        if self.partial_path.exists():
            stored = CacheIdentity.from_mapping(_load_object(self.partial_path / "identity.json"))
            if stored != identity:
                raise CacheIntegrityError("partial cache identity mismatch")
            if (self.partial_path / "receipt.json").exists():
                validate_cache_directory(self.partial_path, identity)
                os.replace(self.partial_path, self.final_path)
                self.state = CacheState.COMMITTED
            else:
                self.state = CacheState.PARTIAL
            return
        self.partial_path.mkdir()
        atomic_write_json(self.partial_path / "identity.json", identity.to_dict(), pretty=True)
        self.state = CacheState.NEW

    @property
    def work_path(self) -> Path:
        return self.final_path if self.state is CacheState.COMMITTED else self.partial_path

    def output_path(self, relative_path: str) -> Path:
        if self.state is CacheState.COMMITTED:
            raise CacheIntegrityError("committed cache is immutable")
        safe = _safe_relative(relative_path)
        target = _contained(self.partial_path, safe)
        target.parent.mkdir(parents=True, exist_ok=True)
        return target

    def checkpoint(self, payload: Mapping[str, object]) -> None:
        if self.state is CacheState.COMMITTED:
            raise CacheIntegrityError("committed cache cannot be checkpointed")
        atomic_write_json(self.partial_path / "progress.json", dict(payload), pretty=True)
        self.state = CacheState.PARTIAL

    def commit(
        self,
        outputs: Sequence[tuple[str, int | None]],
        *,
        crash_before_promote: bool = False,
    ) -> tuple[ArtifactFingerprint, ...]:
        if self.state is CacheState.COMMITTED:
            return validate_cache_directory(self.final_path, self.identity)
        artifacts = tuple(
            fingerprint_file(
                _contained(self.partial_path, _safe_relative(name)),
                logical_name=_safe_relative(name),
                row_count=row_count,
            )
            for name, row_count in outputs
        )
        if not artifacts:
            raise CacheIntegrityError("cannot commit an empty cache")
        body: dict[str, object] = {
            "complete": True,
            "identity_digest": self.identity.digest,
            "outputs": [artifact.to_dict() for artifact in artifacts],
        }
        body["receipt_sha256"] = canonical_digest(body)
        atomic_write_json(self.partial_path / "receipt.json", body, pretty=True)
        validate_cache_directory(self.partial_path, self.identity)
        if crash_before_promote:
            raise RuntimeError("injected_crash_after_receipt_before_promotion")
        os.replace(self.partial_path, self.final_path)
        self.state = CacheState.COMMITTED
        return validate_cache_directory(self.final_path, self.identity)


__all__ = [
    "ArtifactFingerprint",
    "CacheIdentity",
    "CacheIntegrityError",
    "CacheState",
    "CacheTransaction",
    "build_cache_identity",
    "canonical_digest",
    "fingerprint_file",
    "sha256_file",
    "validate_cache_directory",
]
