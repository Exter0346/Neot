"""Content-bound cache identities and crash-safe commit receipts."""

from __future__ import annotations

import hashlib
import json
import platform
import re
import shutil
from collections.abc import Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager, suppress
from dataclasses import dataclass, field
from enum import StrEnum
from pathlib import Path

from neot.data.path_safety import contained_path, portable_relative_key
from neot.storage.atomic import replace_file
from neot.storage.durable_writer import atomic_write_json


class CacheIntegrityError(RuntimeError):
    """Raised when cached bytes do not match their frozen identity or receipt."""


class CacheState(StrEnum):
    NEW = "new"
    PARTIAL = "partial"
    COMMITTED = "committed"


_RESERVED_CACHE_NAMES = frozenset({"identity.json", "progress.json", "receipt.json"})
# What atomic_write_json calls a file until it is complete.
_TEMPORARY_NAME = re.compile(r"\..+\.[0-9a-f]{8,}\.tmp")


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        while block := stream.read(8 * 1024 * 1024):
            digest.update(block)
    return digest.hexdigest()


def is_sha256(value: str) -> bool:
    return len(value) == 64 and all(char in "0123456789abcdef" for char in value)


def _require_string_keys(values: Iterable[object]) -> None:
    for value in values:
        if isinstance(value, dict):
            if not all(isinstance(key, str) for key in value):
                raise TypeError("canonical JSON object keys must be strings")
            _require_string_keys(value.values())
        elif isinstance(value, (list, tuple)):
            _require_string_keys(value)


def canonical_digest(value: object) -> str:
    """Hash a JSON value so that different values never share an encoding.

    Accepted values are ``None``, booleans, integers, finite floats, strings, lists, and
    dictionaries with string keys; a tuple is the same array as the equal list.  JSON itself would
    turn a key such as ``1``, ``None``, or ``True`` into text, so other keys raise ``TypeError``.
    """

    _require_string_keys((value,))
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
    # Windows file names ignore case, and metadata cannot double as an output directory.
    if safe.split("/", 1)[0].casefold() in _RESERVED_CACHE_NAMES:
        raise CacheIntegrityError("cache artifact path is reserved metadata")
    return safe


def _contained(root: Path, key: str) -> Path:
    try:
        return contained_path(root, key)
    except ValueError as error:
        raise CacheIntegrityError(str(error)) from error


def _required_text(value: Mapping[str, object], name: str) -> str:
    text = value.get(name)
    if not isinstance(text, str):
        raise CacheIntegrityError(f"cache metadata {name} must be a string")
    return text


@dataclass(frozen=True, slots=True)
class ArtifactFingerprint:
    """Name, hash, and size of one file; ``row_count`` is diagnostic and never compared."""

    logical_name: str
    sha256: str
    size_bytes: int
    row_count: int | None = field(default=None, compare=False)

    def __post_init__(self) -> None:
        _safe_relative(self.logical_name)
        if not is_sha256(self.sha256):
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
            logical_name=_required_text(value, "logical_name"),
            sha256=_required_text(value, "sha256"),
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
    """Everything that determines cached content.

    The order in which artifacts are listed and their diagnostic row counts are not part of it.
    """

    contract: str
    schema_version: str
    source_artifacts: tuple[ArtifactFingerprint, ...]
    implementation_artifacts: tuple[ArtifactFingerprint, ...]
    config_sha256: str
    python_implementation: str = platform.python_implementation()
    python_version: str = platform.python_version()
    identity_version: str = "neot_cache_identity/v2"

    def __post_init__(self) -> None:
        if not self.contract or not self.schema_version:
            raise CacheIntegrityError("cache contract and schema version are required")
        if not self.source_artifacts or not self.implementation_artifacts:
            raise CacheIntegrityError("cache identity requires source and implementation artifacts")
        if not is_sha256(self.config_sha256):
            raise CacheIntegrityError("config_sha256 must be a SHA256 digest")
        for field_name in ("source_artifacts", "implementation_artifacts"):
            group = sorted(getattr(self, field_name), key=lambda item: item.logical_name)
            if len(group) != len({artifact.logical_name for artifact in group}):
                raise CacheIntegrityError("cache identity artifact names must be unique")
            object.__setattr__(self, field_name, tuple(group))

    def to_dict(self) -> dict[str, object]:
        return {
            "identity_version": self.identity_version,
            "contract": self.contract,
            "schema_version": self.schema_version,
            "source_artifacts": _content(self.source_artifacts),
            "implementation_artifacts": _content(self.implementation_artifacts),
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
            identity_version=_required_text(value, "identity_version"),
            contract=_required_text(value, "contract"),
            schema_version=_required_text(value, "schema_version"),
            source_artifacts=tuple(ArtifactFingerprint.from_mapping(item) for item in source),
            implementation_artifacts=tuple(
                ArtifactFingerprint.from_mapping(item) for item in implementation
            ),
            config_sha256=_required_text(value, "config_sha256"),
            python_implementation=_required_text(value, "python_implementation"),
            python_version=_required_text(value, "python_version"),
        )


def _content(artifacts: Sequence[ArtifactFingerprint]) -> list[dict[str, object]]:
    return [
        {"logical_name": item.logical_name, "sha256": item.sha256, "size_bytes": item.size_bytes}
        for item in artifacts
    ]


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
        source_artifacts=tuple(source_artifacts),
        implementation_artifacts=tuple(implementation_artifacts),
        config_sha256=canonical_digest(config),
    )


def _reject_constant(name: str) -> object:
    raise ValueError(f"{name} is not valid JSON")


def _load_object(path: Path) -> dict[str, object]:
    try:
        value = json.loads(path.read_text(encoding="utf-8"), parse_constant=_reject_constant)
    except (OSError, ValueError) as error:
        raise CacheIntegrityError(f"invalid cache metadata: {path.name}") from error
    if not isinstance(value, dict):
        raise CacheIntegrityError(f"cache metadata must be an object: {path.name}")
    return value


def _artifact_list(value: object) -> tuple[ArtifactFingerprint, ...]:
    if not isinstance(value, list) or not all(isinstance(item, Mapping) for item in value):
        raise CacheIntegrityError("receipt outputs must be an array of objects")
    return tuple(ArtifactFingerprint.from_mapping(item) for item in value)


def _validate_stored_identity(path: Path, identity: CacheIdentity) -> None:
    if CacheIdentity.from_mapping(_load_object(path / "identity.json")) != identity:
        raise CacheIntegrityError("cache identity mismatch")


def _validate_outputs(path: Path, outputs: Sequence[ArtifactFingerprint]) -> None:
    """Require a non-empty, unambiguous output list that names every file in the directory.

    Only an unfinished temporary file may be left unnamed: a killed writer leaves one behind.
    """

    if not outputs:
        raise CacheIntegrityError("cache must contain at least one output")
    names = {artifact.logical_name for artifact in outputs}
    if len(outputs) != len({name.casefold() for name in names}):
        raise CacheIntegrityError("cache contains duplicate outputs")
    files = {
        item.relative_to(path).as_posix()
        for item in path.rglob("*")
        if not item.is_dir() and not _TEMPORARY_NAME.fullmatch(item.name)
    }
    unlisted = sorted(files - names - _RESERVED_CACHE_NAMES)
    if unlisted:
        raise CacheIntegrityError(f"cache contains unlisted files: {', '.join(unlisted)}")


def validate_cache_directory(
    path: Path, identity: CacheIdentity
) -> tuple[ArtifactFingerprint, ...]:
    receipt_path = path / "receipt.json"
    if not (path / "identity.json").is_file() or not receipt_path.is_file():
        raise CacheIntegrityError("partial cache has no complete identity/receipt pair")
    _validate_stored_identity(path, identity)
    if path.name.lstrip(".").removesuffix(".partial") != identity.digest:
        raise CacheIntegrityError("cache identity mismatch")
    receipt = _load_object(receipt_path)
    claimed_digest = receipt.pop("receipt_sha256", None)
    if claimed_digest != canonical_digest(receipt):
        raise CacheIntegrityError("cache receipt digest mismatch")
    if receipt.get("identity_digest") != identity.digest or receipt.get("complete") is not True:
        raise CacheIntegrityError("cache receipt is incomplete or belongs to another identity")
    outputs = _artifact_list(receipt.get("outputs"))
    _validate_outputs(path, outputs)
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
    """A recoverable staging directory promoted only after receipt validation.

    One identity has one staging directory, so it needs one writer at a time; nothing locks it. If
    there are two, the first commit wins: the other transaction finds it, refuses further output,
    and returns the committed result. Whatever is left in staging is then discarded.
    """

    def __init__(self, root: Path, identity: CacheIdentity) -> None:
        self.root = root
        self.identity = identity
        self.final_path = _contained(root, identity.digest)
        self.partial_path = _contained(root, f".{identity.digest}.partial")
        self.state = CacheState.NEW
        root.mkdir(parents=True, exist_ok=True)
        with self._unless_committed():
            if not self.final_path.exists():
                self.state = self._open_staging()
                return
        self._adopt_committed()

    def _open_staging(self) -> CacheState:
        """Resume or start staging without deleting anything: a file may belong to a live writer."""

        self.partial_path.mkdir(exist_ok=True)
        # Without any finished file, an earlier run crashed before its identity was written.
        if all(_TEMPORARY_NAME.fullmatch(item.name) for item in self.partial_path.iterdir()):
            identity = self.identity.to_dict()
            atomic_write_json(self.partial_path / "identity.json", identity, pretty=True)
            return CacheState.NEW
        _validate_stored_identity(self.partial_path, self.identity)
        if not (self.partial_path / "receipt.json").exists():
            return CacheState.PARTIAL
        validate_cache_directory(self.partial_path, self.identity)
        replace_file(self.partial_path, self.final_path)
        return CacheState.COMMITTED

    @contextmanager
    def _unless_committed(self) -> Iterator[None]:
        """Ignore a failure if another writer has committed the shared directory meanwhile."""

        try:
            yield
        except (CacheIntegrityError, OSError):
            if not self.final_path.exists():
                raise

    def _adopt_committed(self) -> tuple[ArtifactFingerprint, ...]:
        outputs = validate_cache_directory(self.final_path, self.identity)
        shutil.rmtree(self.partial_path, ignore_errors=True)
        self.state = CacheState.COMMITTED
        return outputs

    def _require_staging(self) -> None:
        if self.state is not CacheState.COMMITTED and self.final_path.exists():
            self._adopt_committed()
        if self.state is CacheState.COMMITTED:
            raise CacheIntegrityError("committed cache is immutable")

    @property
    def work_path(self) -> Path:
        return self.final_path if self.state is CacheState.COMMITTED else self.partial_path

    def output_path(self, relative_path: str) -> Path:
        self._require_staging()
        safe = _safe_relative(relative_path)
        target = _contained(self.partial_path, safe)
        target.parent.mkdir(parents=True, exist_ok=True)
        return target

    def checkpoint(self, payload: Mapping[str, object]) -> None:
        self._require_staging()
        atomic_write_json(self.partial_path / "progress.json", dict(payload), pretty=True)
        self.state = CacheState.PARTIAL

    def commit(
        self,
        outputs: Sequence[tuple[str, int | None]],
        *,
        crash_before_promote: bool = False,
    ) -> tuple[ArtifactFingerprint, ...]:
        """Promote the staged outputs, or return those that another writer already committed."""

        with self._unless_committed():
            if self.state is not CacheState.COMMITTED and not self.final_path.exists():
                self._stage_receipt(outputs)
                if crash_before_promote:
                    raise RuntimeError("injected_crash_after_receipt_before_promotion")
                replace_file(self.partial_path, self.final_path)
        return self._adopt_committed()

    def _stage_receipt(self, outputs: Sequence[tuple[str, int | None]]) -> None:
        artifacts = tuple(
            fingerprint_file(
                _contained(self.partial_path, _safe_relative(name)),
                logical_name=_safe_relative(name),
                row_count=row_count,
            )
            for name, row_count in outputs
        )
        # A receipt marks the directory as complete, so check everything else before writing it.
        _validate_stored_identity(self.partial_path, self.identity)
        _validate_outputs(self.partial_path, artifacts)
        body: dict[str, object] = {
            "complete": True,
            "identity_digest": self.identity.digest,
            "outputs": [artifact.to_dict() for artifact in artifacts],
        }
        body["receipt_sha256"] = canonical_digest(body)
        atomic_write_json(self.partial_path / "receipt.json", body, pretty=True)
        validate_cache_directory(self.partial_path, self.identity)
        # The commit claims the directory, so temporary files of killed writers can go now.
        listed = {artifact.logical_name for artifact in artifacts}
        for item in tuple(self.partial_path.rglob(".*.tmp")):
            name = item.relative_to(self.partial_path).as_posix()
            if _TEMPORARY_NAME.fullmatch(item.name) and name not in listed:
                with suppress(OSError):
                    item.unlink()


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
