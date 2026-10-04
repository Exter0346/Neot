from __future__ import annotations

import gzip
import os
import stat
import tarfile
import zipfile
from dataclasses import asdict, dataclass
from pathlib import Path, PurePosixPath

from neot.data.acquisition.http import md5_file, sha256_file


@dataclass(frozen=True, slots=True)
class AuditPolicy:
    max_members: int = 1_000_000
    max_uncompressed_bytes: int = 2 * 1024**4
    max_expansion_ratio: float = 1_000.0
    sample_bytes: int = 64 * 1024
    stream_block_bytes: int = 4 * 1024 * 1024

    def __post_init__(self) -> None:
        if self.max_members <= 0 or self.max_uncompressed_bytes <= 0:
            raise ValueError("archive limits must be positive")
        if self.max_expansion_ratio <= 0 or self.sample_bytes < 0 or self.stream_block_bytes <= 0:
            raise ValueError("audit limits are invalid")


@dataclass(frozen=True, slots=True)
class AuditResult:
    status: str
    format: str
    bytes: int
    sha256: str
    md5: str
    errors: tuple[str, ...]
    warnings: tuple[str, ...]
    members: int = 0
    uncompressed_bytes: int = 0
    sample_header: str | None = None

    @property
    def passed(self) -> bool:
        return self.status == "PASS"

    def to_dict(self) -> dict[str, object]:
        return asdict(self)


def _unsafe_member(name: str) -> bool:
    pure = PurePosixPath(name.replace("\\", "/"))
    return pure.is_absolute() or ".." in pure.parts or not pure.parts


def _header(sample: bytes) -> str | None:
    if not sample:
        return None
    return sample.splitlines()[0][:500].decode("utf-8", "replace")


def _ratio_error(compressed: int, uncompressed: int, policy: AuditPolicy) -> bool:
    return uncompressed / max(1, compressed) > policy.max_expansion_ratio


def _audit_zip(
    path: Path, policy: AuditPolicy
) -> tuple[list[str], list[str], int, int, str | None]:
    errors: list[str] = []
    warnings: list[str] = []
    if not zipfile.is_zipfile(path):
        return ["invalid_zip"], warnings, 0, 0, None
    sample = b""
    try:
        with zipfile.ZipFile(path) as archive:
            members = archive.infolist()
            total = sum(member.file_size for member in members)
            if not members:
                errors.append("empty_archive")
            if len(members) > policy.max_members:
                errors.append("too_many_archive_members")
            if total > policy.max_uncompressed_bytes:
                errors.append("uncompressed_size_limit_exceeded")
            if _ratio_error(path.stat().st_size, total, policy):
                errors.append("archive_expansion_ratio_exceeded")
            names: set[str] = set()
            for member in members:
                if _unsafe_member(member.filename):
                    errors.append("unsafe_archive_member_path")
                if member.filename in names:
                    errors.append("duplicate_archive_member")
                names.add(member.filename)
                if member.flag_bits & 0x1:
                    errors.append("encrypted_archive_member")
                unix_mode = (member.external_attr >> 16) & 0xFFFF
                if unix_mode and stat.S_ISLNK(unix_mode):
                    errors.append("archive_link_member")
            if not errors and members:
                first = next((member for member in members if not member.is_dir()), None)
                if first is not None:
                    with archive.open(first) as stream:
                        sample = stream.read(policy.sample_bytes)
                corrupt = archive.testzip()
                if corrupt is not None:
                    errors.append("zip_crc_failure")
    except (OSError, EOFError, zipfile.BadZipFile, RuntimeError):
        errors.append("zip_read_error")
        return errors, warnings, 0, 0, _header(sample)
    return sorted(set(errors)), warnings, len(members), total, _header(sample)


def _audit_tar(
    path: Path, policy: AuditPolicy
) -> tuple[list[str], list[str], int, int, str | None]:
    errors: list[str] = []
    warnings: list[str] = []
    sample = b""
    total_read = 0
    member_count = 0
    try:
        with tarfile.open(path, "r:*") as archive:
            members = archive.getmembers()
            member_count = len(members)
            declared_total = sum(member.size for member in members if member.isfile())
            if not members:
                errors.append("empty_archive")
            if member_count > policy.max_members:
                errors.append("too_many_archive_members")
            if declared_total > policy.max_uncompressed_bytes:
                errors.append("uncompressed_size_limit_exceeded")
            if _ratio_error(path.stat().st_size, declared_total, policy):
                errors.append("archive_expansion_ratio_exceeded")
            names: set[str] = set()
            for member in members:
                if _unsafe_member(member.name):
                    errors.append("unsafe_archive_member_path")
                if member.name in names:
                    errors.append("duplicate_archive_member")
                names.add(member.name)
                if member.issym() or member.islnk() or member.isdev():
                    errors.append("archive_link_or_device_member")
            if not errors:
                for member in members:
                    if not member.isfile():
                        continue
                    stream = archive.extractfile(member)
                    if stream is None:
                        errors.append("tar_member_unreadable")
                        break
                    with stream:
                        while block := stream.read(policy.stream_block_bytes):
                            if not sample:
                                sample = block[: policy.sample_bytes]
                            total_read += len(block)
                            if total_read > policy.max_uncompressed_bytes:
                                errors.append("uncompressed_size_limit_exceeded")
                                break
                    if errors:
                        break
                if total_read != declared_total and not errors:
                    errors.append("tar_declared_size_mismatch")
    except (OSError, EOFError, tarfile.TarError):
        errors.append("tar_read_error")
    return sorted(set(errors)), warnings, member_count, total_read, _header(sample)


def _audit_gzip(
    path: Path, policy: AuditPolicy
) -> tuple[list[str], list[str], int, int, str | None]:
    errors: list[str] = []
    sample = b""
    total = 0
    try:
        with gzip.open(path, "rb") as stream:
            while block := stream.read(policy.stream_block_bytes):
                if not sample:
                    sample = block[: policy.sample_bytes]
                total += len(block)
                if total > policy.max_uncompressed_bytes:
                    errors.append("uncompressed_size_limit_exceeded")
                    break
    except (OSError, EOFError, gzip.BadGzipFile):
        errors.append("gzip_read_error")
    if total == 0 and not errors:
        errors.append("empty_archive")
    if _ratio_error(path.stat().st_size, total, policy):
        errors.append("archive_expansion_ratio_exceeded")
    return sorted(set(errors)), [], 1, total, _header(sample)


def _audit_parquet_magic(path: Path) -> tuple[list[str], list[str], int, int, str | None]:
    if path.stat().st_size < 8:
        return ["invalid_parquet_magic"], [], 0, 0, None
    with path.open("rb") as stream:
        head = stream.read(4)
        stream.seek(-4, os.SEEK_END)
        tail = stream.read(4)
    errors = [] if head == tail == b"PAR1" else ["invalid_parquet_magic"]
    return errors, ["parquet_semantic_validation_not_performed"], 0, 0, None


def audit_artifact(
    path: Path,
    *,
    expected_bytes: int | None = None,
    expected_sha256: str | None = None,
    expected_md5: str | None = None,
    policy: AuditPolicy | None = None,
) -> AuditResult:
    """Validate bytes and archive structure without extracting untrusted paths."""

    effective_policy = policy or AuditPolicy()
    if not path.is_file():
        return AuditResult("FAIL", "missing", 0, "", "", ("missing_file",), ())
    size = path.stat().st_size
    sha256 = sha256_file(path)
    md5 = md5_file(path)
    errors: list[str] = []
    warnings: list[str] = []
    if expected_bytes is not None and size != expected_bytes:
        errors.append("size_mismatch")
    if expected_sha256 is not None and sha256 != expected_sha256.lower():
        errors.append("sha256_mismatch")
    if expected_md5 is not None and md5 != expected_md5.lower():
        errors.append("md5_mismatch")

    lower = path.name.lower()
    if lower.endswith(".zip"):
        archive_format = "zip"
        detail = _audit_zip(path, effective_policy)
    elif lower.endswith((".tar.gz", ".tgz", ".tar")):
        archive_format = "tar"
        detail = _audit_tar(path, effective_policy)
    elif lower.endswith(".gz"):
        archive_format = "gzip"
        detail = _audit_gzip(path, effective_policy)
    elif lower.endswith(".parquet"):
        archive_format = "parquet"
        detail = _audit_parquet_magic(path)
    else:
        archive_format = "plain"
        detail = ([], ["archive_validation_not_applicable"], 0, 0, None)
    archive_errors, archive_warnings, members, uncompressed, sample = detail
    errors.extend(archive_errors)
    warnings.extend(archive_warnings)
    unique_errors = tuple(sorted(set(errors)))
    return AuditResult(
        status="PASS" if not unique_errors else "FAIL",
        format=archive_format,
        bytes=size,
        sha256=sha256,
        md5=md5,
        errors=unique_errors,
        warnings=tuple(sorted(set(warnings))),
        members=members,
        uncompressed_bytes=uncompressed,
        sample_header=sample,
    )
