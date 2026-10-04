from __future__ import annotations

import hashlib
import json
import urllib.error
from collections.abc import Mapping
from pathlib import Path
from types import TracebackType
from typing import Self

import pytest

from neot.data.acquisition.catalog import ArtifactDescriptor, SealedRangeGuard
from neot.data.acquisition.http import (
    DownloadIntegrityError,
    HttpRequest,
    HttpResponse,
    RetryPolicy,
    download_to_quarantine,
)


class MemoryResponse:
    def __init__(
        self,
        body: bytes,
        *,
        status: int = 200,
        headers: Mapping[str, str] | None = None,
        fail_after_reads: int | None = None,
    ) -> None:
        self.body = body
        self.status = status
        self.headers = dict(headers or {})
        self.position = 0
        self.reads = 0
        self.fail_after_reads = fail_after_reads

    def read(self, size: int = -1) -> bytes:
        if self.fail_after_reads is not None and self.reads >= self.fail_after_reads:
            raise OSError("simulated interrupted connection")
        self.reads += 1
        if self.position >= len(self.body):
            return b""
        end = len(self.body) if size < 0 else min(len(self.body), self.position + size)
        block = self.body[self.position : end]
        self.position = end
        return block

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        return None


class ScriptTransport:
    def __init__(self, responses: list[HttpResponse | BaseException]) -> None:
        self.responses = responses
        self.requests: list[HttpRequest] = []

    def open(self, request: HttpRequest) -> HttpResponse:
        self.requests.append(request)
        response = self.responses.pop(0)
        if isinstance(response, BaseException):
            raise response
        return response


def descriptor(data: bytes, **changes: object) -> ArtifactDescriptor:
    values: dict[str, object] = {
        "source_id": "source",
        "revision": "v1",
        "remote_path": "BTCUSDT/trades-2026-09-01.bin",
        "url": "https://example.test/file.bin",
        "expected_bytes": len(data),
        "expected_sha256": hashlib.sha256(data).hexdigest(),
        "expected_md5": hashlib.md5(data, usedforsecurity=False).hexdigest(),
        "expected_etag": "stable-etag",
    }
    values.update(changes)
    return ArtifactDescriptor(**values)  # type: ignore[arg-type]


def policy() -> RetryPolicy:
    return RetryPolicy(attempts=3, base_delay_seconds=0, block_bytes=4)


def test_interrupted_download_resumes_only_from_valid_content_range(tmp_path: Path) -> None:
    data = b"0123456789ABCDEF"
    first = MemoryResponse(data[:8], headers={"ETag": '"stable-etag"'}, fail_after_reads=2)
    second = MemoryResponse(
        data[8:],
        status=206,
        headers={"ETag": '"stable-etag"', "Content-Range": "bytes 8-15/16"},
    )
    transport = ScriptTransport([first, second])
    target = tmp_path / "file.bin"
    result = download_to_quarantine(
        descriptor(data),
        target,
        guard=SealedRangeGuard(),
        transport=transport,
        retry=policy(),
        sleeper=lambda _: None,
    )
    assert target.read_bytes() == data
    assert result.attempts == 2
    assert transport.requests[1].headers["Range"] == "bytes=8-"
    assert transport.requests[1].headers["If-Range"] == '"stable-etag"'


def test_wrong_content_range_is_fail_closed(tmp_path: Path) -> None:
    data = b"abcdefgh"
    target = tmp_path / "file.bin"
    partial = target.with_name("file.bin.part")
    partial.write_bytes(data[:4])
    metadata = partial.with_name("file.bin.part.meta.json")
    item = descriptor(data)
    metadata.write_text(
        json.dumps(
            {
                "schema": "neot_download_partial/v1",
                "identity": item.identity,
                "url": item.url,
                "etag": "stable-etag",
            }
        ),
        encoding="utf-8",
    )
    transport = ScriptTransport(
        [
            MemoryResponse(
                data[4:],
                status=206,
                headers={"Content-Range": "bytes 3-7/8", "ETag": "stable-etag"},
            )
        ]
    )
    with pytest.raises(DownloadIntegrityError, match="starts at"):
        download_to_quarantine(
            item,
            target,
            guard=SealedRangeGuard(),
            transport=transport,
            retry=policy(),
        )
    assert partial.read_bytes() == data[:4]


def test_server_200_on_resume_restarts_instead_of_appending(tmp_path: Path) -> None:
    data = b"complete-body"
    target = tmp_path / "file.bin"
    partial = target.with_name("file.bin.part")
    partial.write_bytes(b"stale")
    item = descriptor(data)
    partial.with_name("file.bin.part.meta.json").write_text(
        json.dumps({"identity": item.identity, "url": item.url, "etag": "stable-etag"}),
        encoding="utf-8",
    )
    transport = ScriptTransport([MemoryResponse(data, headers={"ETag": "stable-etag"})])
    download_to_quarantine(
        item,
        target,
        guard=SealedRangeGuard(),
        transport=transport,
        retry=policy(),
    )
    assert target.read_bytes() == data


def test_checksum_mismatch_preserves_rejected_bytes_but_never_target(tmp_path: Path) -> None:
    data = b"payload"
    item = descriptor(data, expected_sha256="f" * 64)
    target = tmp_path / "file.bin"
    transport = ScriptTransport([MemoryResponse(data, headers={"ETag": "stable-etag"})])
    with pytest.raises(DownloadIntegrityError, match="SHA256"):
        download_to_quarantine(
            item,
            target,
            guard=SealedRangeGuard(),
            transport=transport,
            retry=policy(),
        )
    assert not target.exists()
    assert len(list(tmp_path.glob("*.rejected.*"))) == 1


def test_etag_mismatch_is_not_retried(tmp_path: Path) -> None:
    data = b"payload"
    transport = ScriptTransport([MemoryResponse(data, headers={"ETag": "different"})])
    with pytest.raises(DownloadIntegrityError, match="ETag mismatch"):
        download_to_quarantine(
            descriptor(data),
            tmp_path / "file.bin",
            guard=SealedRangeGuard(),
            transport=transport,
            retry=policy(),
        )
    assert len(transport.requests) == 1


def test_valid_existing_target_returns_without_transport(tmp_path: Path) -> None:
    data = b"already here"
    target = tmp_path / "file.bin"
    target.write_bytes(data)
    transport = ScriptTransport([])
    result = download_to_quarantine(
        descriptor(data),
        target,
        guard=SealedRangeGuard(),
        transport=transport,
        retry=policy(),
    )
    assert result.state == "already_present"
    assert not transport.requests


def test_retryable_transport_error_uses_backoff_then_succeeds(tmp_path: Path) -> None:
    data = b"retry-success"
    delays: list[float] = []
    transport = ScriptTransport(
        [
            OSError("temporary network failure"),
            MemoryResponse(data, headers={"ETag": "stable-etag"}),
        ]
    )
    result = download_to_quarantine(
        descriptor(data),
        tmp_path / "file.bin",
        guard=SealedRangeGuard(),
        transport=transport,
        retry=RetryPolicy(attempts=2, base_delay_seconds=0.25, block_bytes=4),
        sleeper=delays.append,
    )
    assert result.attempts == 2
    assert delays == [0.25]


def test_permanent_http_error_is_not_retried(tmp_path: Path) -> None:
    data = b"missing"
    error = urllib.error.HTTPError(
        "https://example.test/missing",
        404,
        "not found",
        {},
        None,
    )
    transport = ScriptTransport([error])
    with pytest.raises(DownloadIntegrityError, match="non-retryable HTTP status 404"):
        download_to_quarantine(
            descriptor(data),
            tmp_path / "file.bin",
            guard=SealedRangeGuard(),
            transport=transport,
            retry=policy(),
        )
    assert len(transport.requests) == 1


def test_orphan_partial_is_rejected(tmp_path: Path) -> None:
    data = b"payload"
    target = tmp_path / "file.bin"
    target.with_name("file.bin.part").write_bytes(b"partial")
    with pytest.raises(DownloadIntegrityError, match="orphan"):
        download_to_quarantine(
            descriptor(data),
            target,
            guard=SealedRangeGuard(),
            transport=ScriptTransport([]),
        )
