from __future__ import annotations

import gzip
import hashlib
import io
import os
import tarfile
import zipfile
from pathlib import Path

import pytest

from neot.data.acquisition.audit import AuditPolicy, audit_artifact


def test_audit_policy_rejects_invalid_limits() -> None:
    with pytest.raises(ValueError, match="positive"):
        AuditPolicy(max_members=0)
    with pytest.raises(ValueError, match="invalid"):
        AuditPolicy(max_expansion_ratio=0)


def test_missing_plain_and_expected_digest_contracts(tmp_path: Path) -> None:
    missing = audit_artifact(tmp_path / "missing.bin")
    assert missing.status == "FAIL"
    assert missing.errors == ("missing_file",)

    plain = tmp_path / "artifact.bin"
    plain.write_bytes(b"payload")
    result = audit_artifact(
        plain,
        expected_bytes=999,
        expected_sha256="f" * 64,
        expected_md5="e" * 32,
    )
    assert result.format == "plain"
    assert set(result.errors) == {"size_mismatch", "sha256_mismatch", "md5_mismatch"}
    assert result.warnings == ("archive_validation_not_applicable",)
    assert result.to_dict()["status"] == "FAIL"


def test_gzip_full_stream_validation_and_truncation(tmp_path: Path) -> None:
    path = tmp_path / "trades.csv.gz"
    with gzip.open(path, "wb") as stream:
        stream.write(b"ts,price\n1,100\n")
    passed = audit_artifact(path)
    assert passed.passed
    assert passed.format == "gzip"
    assert passed.sample_header == "ts,price"

    truncated = tmp_path / "truncated.csv.gz"
    truncated.write_bytes(path.read_bytes()[:-4])
    failed = audit_artifact(truncated)
    assert "gzip_read_error" in failed.errors


def test_tar_full_stream_validation_and_unsafe_link(tmp_path: Path) -> None:
    valid = tmp_path / "valid.tar.gz"
    payload = b"ts,price\n1,100\n"
    with tarfile.open(valid, "w:gz") as archive:
        info = tarfile.TarInfo("trades.csv")
        info.size = len(payload)
        archive.addfile(info, io.BytesIO(payload))
    passed = audit_artifact(valid)
    assert passed.passed
    assert passed.members == 1
    assert passed.uncompressed_bytes == len(payload)

    unsafe = tmp_path / "unsafe.tar"
    with tarfile.open(unsafe, "w") as archive:
        link = tarfile.TarInfo("link")
        link.type = tarfile.SYMTYPE
        link.linkname = "../secret"
        archive.addfile(link)
    failed = audit_artifact(unsafe)
    assert "archive_link_or_device_member" in failed.errors


def test_tar_declared_size_and_member_limit(tmp_path: Path) -> None:
    path = tmp_path / "two.tar"
    with tarfile.open(path, "w") as archive:
        for name in ("a.txt", "b.txt"):
            payload = name.encode()
            info = tarfile.TarInfo(name)
            info.size = len(payload)
            archive.addfile(info, io.BytesIO(payload))
    result = audit_artifact(path, policy=AuditPolicy(max_members=1))
    assert "too_many_archive_members" in result.errors


def test_parquet_magic_is_checked_without_optional_dependency(tmp_path: Path) -> None:
    valid = tmp_path / "valid.parquet"
    valid.write_bytes(b"PAR1" + b"metadata" + b"PAR1")
    passed = audit_artifact(valid)
    assert passed.passed
    assert passed.warnings == ("parquet_semantic_validation_not_performed",)

    invalid = tmp_path / "invalid.parquet"
    invalid.write_bytes(b"PAR1bad-tail")
    assert "invalid_parquet_magic" in audit_artifact(invalid).errors


def test_zip_duplicate_symlink_empty_and_crc_failures(tmp_path: Path) -> None:
    duplicate = tmp_path / "duplicate.zip"
    with (
        pytest.warns(UserWarning, match="Duplicate name"),
        zipfile.ZipFile(duplicate, "w") as archive,
    ):
        archive.writestr("same.txt", b"one")
        archive.writestr("same.txt", b"two")
    assert "duplicate_archive_member" in audit_artifact(duplicate).errors

    symlink = tmp_path / "symlink.zip"
    with zipfile.ZipFile(symlink, "w") as archive:
        info = zipfile.ZipInfo("link")
        info.create_system = 3
        info.external_attr = (0o120777 << 16) | 0xA000
        archive.writestr(info, "target")
    assert "archive_link_member" in audit_artifact(symlink).errors

    empty = tmp_path / "empty.zip"
    with zipfile.ZipFile(empty, "w"):
        pass
    assert "empty_archive" in audit_artifact(empty).errors

    corrupt = tmp_path / "corrupt.zip"
    with zipfile.ZipFile(corrupt, "w", compression=zipfile.ZIP_STORED) as archive:
        archive.writestr("data.txt", b"known-payload")
    raw = bytearray(corrupt.read_bytes())
    offset = raw.find(b"known-payload")
    assert offset >= 0
    raw[offset] ^= 0xFF
    corrupt.write_bytes(raw)
    failed = audit_artifact(corrupt)
    assert set(failed.errors) & {"zip_crc_failure", "zip_read_error"}


def test_expected_hashes_pass_for_plain_file(tmp_path: Path) -> None:
    path = tmp_path / "plain.csv"
    path.write_bytes(b"x,y\n1,2\n")
    data = path.read_bytes()
    result = audit_artifact(
        path,
        expected_bytes=len(data),
        expected_sha256=hashlib.sha256(data).hexdigest(),
        expected_md5=hashlib.md5(data, usedforsecurity=False).hexdigest(),
    )
    assert result.passed
    assert result.bytes == os.path.getsize(path)
