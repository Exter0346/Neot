from __future__ import annotations

import datetime as dt
import errno
import hashlib
import http.client
import io
import json
import urllib.error
import urllib.request
from collections.abc import Mapping
from pathlib import Path
from types import TracebackType
from typing import Self

import pytest

from neot.data.acquisition import http as acquisition_http
from neot.data.acquisition.catalog import (
    ArtifactDescriptor,
    SealedRange,
    SealedRangeGuard,
    SealedRangeViolation,
)
from neot.data.acquisition.http import (
    AcquisitionError,
    DownloadExhausted,
    DownloadIntegrityError,
    DownloadResult,
    DownloadStorageError,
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
        self.url: str | None = None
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


def undeclared(**changes: object) -> ArtifactDescriptor:
    return descriptor(
        b"",
        **{
            "expected_bytes": None,
            "expected_sha256": None,
            "expected_md5": None,
            "expected_etag": None,
            **changes,
        },
    )


def policy() -> RetryPolicy:
    return RetryPolicy(attempts=3, base_delay_seconds=0, block_bytes=4)


def fetch(
    item: ArtifactDescriptor,
    target: Path,
    transport: ScriptTransport,
    *,
    guard: SealedRangeGuard | None = None,
    retry: RetryPolicy | None = None,
    receipt_path: Path | None = None,
) -> DownloadResult:
    return download_to_quarantine(
        item,
        target,
        guard=guard or SealedRangeGuard(),
        transport=transport,
        retry=retry or policy(),
        sleeper=lambda _: None,
        receipt_path=receipt_path,
    )


def url_digest(url: str) -> str:
    return hashlib.sha256(url.encode()).hexdigest()


def leave_partial(
    target: Path, item: ArtifactDescriptor, content: bytes, **changes: object
) -> Path:
    partial = target.with_name(target.name + ".part")
    partial.write_bytes(content)
    record = {
        "identity": item.identity,
        "url_sha256": url_digest(item.url),
        "etag": "stable-etag",
        **changes,
    }
    partial.with_name(partial.name + ".meta.json").write_text(json.dumps(record), encoding="utf-8")
    return partial


def full(data: bytes, **headers: str) -> MemoryResponse:
    named = {name.replace("_", "-"): value for name, value in headers.items()}
    return MemoryResponse(data, headers={"Content-Length": str(len(data)), **named})


def ranged(data: bytes, start: int, **headers: str) -> MemoryResponse:
    named = {name.replace("_", "-"): value for name, value in headers.items()}
    content_range = f"bytes {start}-{len(data) - 1}/{len(data)}"
    return MemoryResponse(
        data[start:], status=206, headers={"Content-Range": content_range, **named}
    )


def http_error(code: int) -> urllib.error.HTTPError:
    return urllib.error.HTTPError(
        "https://example.test/file.bin", code, "status", http.client.HTTPMessage(), io.BytesIO()
    )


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
    item = descriptor(data)
    partial = leave_partial(target, item, data[:4])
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
    # The kept bytes are untouched but out of the way, so the next run cannot repeat this.
    assert [path.read_bytes() for path in tmp_path.glob("*.rejected.*")] == [data[:4]]
    assert not partial.exists()
    assert fetch(item, target, ScriptTransport([full(data, ETag="stable-etag")])).bytes == 8


def test_server_200_on_resume_restarts_instead_of_appending(tmp_path: Path) -> None:
    data = b"complete-body"
    target = tmp_path / "file.bin"
    item = descriptor(data)
    leave_partial(target, item, b"stale")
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


@pytest.mark.parametrize("declared", [True, False])
def test_short_body_is_an_incomplete_transfer_and_resumes(tmp_path: Path, declared: bool) -> None:
    data = b"0123456789ABCDEF"
    item = descriptor(data) if declared else undeclared()
    short = MemoryResponse(data[:6], headers={"ETag": '"stable-etag"', "Content-Length": "16"})
    transport = ScriptTransport([short, ranged(data, 6, ETag='"stable-etag"')])
    result = fetch(item, tmp_path / "file.bin", transport)
    assert (tmp_path / "file.bin").read_bytes() == data
    assert (result.attempts, result.resumed_from) == (2, 6)
    assert transport.requests[1].headers["Range"] == "bytes=6-"


def test_body_that_stays_short_never_becomes_the_target(tmp_path: Path) -> None:
    short = [MemoryResponse(b"abc", headers={"Content-Length": "16"}) for _ in range(3)]
    with pytest.raises(DownloadExhausted, match="incomplete body: 3 < 16") as caught:
        fetch(undeclared(), tmp_path / "file.bin", ScriptTransport([*short]))
    assert isinstance(caught.value.__cause__, OSError)
    assert not (tmp_path / "file.bin").exists()


def test_short_range_body_is_measured_against_content_range(tmp_path: Path) -> None:
    data = b"0123456789ABCDEF"
    item = undeclared(expected_sha256=hashlib.sha256(data).hexdigest())
    target = tmp_path / "file.bin"
    leave_partial(target, item, data[:4])
    stalled = MemoryResponse(
        data[4:9], status=206, headers={"Content-Range": "bytes 4-15/*", "ETag": "stable-etag"}
    )
    transport = ScriptTransport([stalled, ranged(data, 9, ETag="stable-etag")])
    assert fetch(item, target, transport).resumed_from == 9
    assert target.read_bytes() == data


def test_unknown_length_is_refused_unless_something_proves_completeness(tmp_path: Path) -> None:
    body = MemoryResponse(b"payload")
    with pytest.raises(DownloadIntegrityError, match="completeness is unknown"):
        fetch(undeclared(), tmp_path / "bare.bin", ScriptTransport([body]))
    assert body.reads == 0

    chunked = MemoryResponse(b"payload", headers={"Transfer-Encoding": "chunked"})
    assert fetch(undeclared(), tmp_path / "chunked.bin", ScriptTransport([chunked])).bytes == 7

    hashed = undeclared(expected_sha256=hashlib.sha256(b"payload").hexdigest())
    transport = ScriptTransport([MemoryResponse(b"payload")])
    assert fetch(hashed, tmp_path / "hashed.bin", transport).bytes == 7


def test_empty_object_is_stored_when_its_length_is_stated(tmp_path: Path) -> None:
    assert fetch(undeclared(), tmp_path / "file.bin", ScriptTransport([full(b"")])).bytes == 0
    assert (tmp_path / "file.bin").read_bytes() == b""


@pytest.mark.parametrize(
    "response",
    [
        MemoryResponse(b"12345678", headers={"ETag": "stable-etag", "Content-Length": "8"}),
        MemoryResponse(
            b"12345678",
            status=206,
            headers={"ETag": "stable-etag", "Content-Range": "bytes 0-7/8"},
        ),
    ],
)
def test_announced_size_must_match_the_declared_size(
    tmp_path: Path, response: MemoryResponse
) -> None:
    with pytest.raises(DownloadIntegrityError, match="conflicts with the declared 4 bytes"):
        fetch(descriptor(b"1234"), tmp_path / "file.bin", ScriptTransport([response]))
    assert response.reads == 0


@pytest.mark.parametrize("length", ["-1", "1e3", "9" * 5000, ""])
def test_malformed_content_length_is_a_typed_error(tmp_path: Path, length: str) -> None:
    response = MemoryResponse(b"x", headers={"Content-Length": length})
    with pytest.raises(DownloadIntegrityError, match="malformed Content-Length"):
        fetch(undeclared(), tmp_path / "file.bin", ScriptTransport([response]))


@pytest.mark.parametrize("value", ["bytes 4-3/8", "bytes 4-8/8", "bytes 4-7", "items 4-7/8"])
def test_inconsistent_content_range_is_refused(tmp_path: Path, value: str) -> None:
    item = descriptor(b"abcdefgh")
    target = tmp_path / "file.bin"
    leave_partial(target, item, b"abcd")
    response = MemoryResponse(
        b"efgh", status=206, headers={"ETag": "stable-etag", "Content-Range": value}
    )
    with pytest.raises(DownloadIntegrityError, match="Content-Range"):
        fetch(item, target, ScriptTransport([response]))


def test_complete_partial_is_verified_and_finished_without_a_request(tmp_path: Path) -> None:
    data = b"complete before the crash"
    item = descriptor(data)
    leave_partial(tmp_path / "file.bin", item, data)
    transport = ScriptTransport([])
    result = fetch(item, tmp_path / "file.bin", transport)
    assert (result.state, result.attempts, result.sha256) == (
        "downloaded",
        0,
        item.expected_sha256,
    )
    assert not transport.requests
    assert not list(tmp_path.glob("*.part*"))

    # Nothing is declared here, but the interrupted run had recorded the announced size.
    leave_partial(tmp_path / "other.bin", undeclared(), data, total=len(data))
    assert fetch(undeclared(), tmp_path / "other.bin", transport).bytes == len(data)
    assert not transport.requests


@pytest.mark.parametrize("etag", ["stable-etag", "older-etag"])
def test_complete_partial_that_fails_verification_is_replaced(tmp_path: Path, etag: str) -> None:
    data = b"right content"
    item = descriptor(data)
    wrong = data if etag == "older-etag" else b"wrong content"
    leave_partial(tmp_path / "file.bin", item, wrong, etag=etag)
    transport = ScriptTransport([full(data, ETag="stable-etag")])
    result = fetch(item, tmp_path / "file.bin", transport)
    assert (tmp_path / "file.bin").read_bytes() == data
    assert result.resumed_from == 0
    assert "Range" not in transport.requests[0].headers
    assert [path.read_bytes() for path in tmp_path.glob("*.rejected.*")] == [wrong]


def test_oversized_partial_is_removed_and_restarted(tmp_path: Path) -> None:
    data = b"payload"
    item = descriptor(data)
    leave_partial(tmp_path / "file.bin", item, data + b"extra")
    transport = ScriptTransport([full(data, ETag="stable-etag")])
    assert fetch(item, tmp_path / "file.bin", transport).resumed_from == 0
    assert "Range" not in transport.requests[0].headers
    assert not list(tmp_path.glob("*.rejected.*"))


@pytest.mark.parametrize("raised", [True, False])
def test_range_not_satisfiable_sets_the_partial_aside_and_restarts(
    tmp_path: Path, raised: bool
) -> None:
    data = b"new"
    item = undeclared()
    leave_partial(tmp_path / "file.bin", item, b"longer than the new object")
    refusal = http_error(416) if raised else MemoryResponse(b"", status=416)
    transport = ScriptTransport([refusal, full(data)])
    result = fetch(item, tmp_path / "file.bin", transport, retry=RetryPolicy(attempts=1))
    assert (tmp_path / "file.bin").read_bytes() == data
    assert (result.attempts, result.resumed_from) == (1, 0)
    assert "Range" not in transport.requests[1].headers
    assert len(list(tmp_path.glob("*.rejected.*"))) == 1


def test_range_not_satisfiable_without_a_range_is_not_retried(tmp_path: Path) -> None:
    transport = ScriptTransport([http_error(416)])
    with pytest.raises(DownloadIntegrityError, match="416"):
        fetch(undeclared(), tmp_path / "file.bin", transport)


def test_full_response_with_a_new_etag_is_a_clean_restart(tmp_path: Path) -> None:
    data = b"second version"
    leave_partial(tmp_path / "file.bin", undeclared(), b"first ver", etag="v1")
    transport = ScriptTransport([full(data, ETag='"v2"')])
    result = fetch(undeclared(), tmp_path / "file.bin", transport)
    assert (tmp_path / "file.bin").read_bytes() == data
    assert (result.etag, result.resumed_from) == ("v2", 0)
    assert transport.requests[0].headers["If-Range"] == '"v1"'


@pytest.mark.parametrize(
    ("record", "headers"),
    [
        ({"etag": "v1"}, {"ETag": '"v2"'}),
        ({"etag": None, "last_modified": "Mon, 01 Sep 2026"}, {"Last_Modified": "Tue"}),
        ({"etag": "v1", "total": 9}, {"ETag": '"v1"'}),
    ],
)
def test_continuation_of_a_changed_object_is_refused_once(
    tmp_path: Path, record: dict[str, object], headers: dict[str, str]
) -> None:
    data = b"second version"
    target = tmp_path / "file.bin"
    leave_partial(target, undeclared(), b"first", **record)
    with pytest.raises(DownloadIntegrityError, match="while resuming"):
        fetch(undeclared(), target, ScriptTransport([ranged(data, 5, **headers)]))
    assert not target.exists()

    transport = ScriptTransport([full(data, **headers)])
    fetch(undeclared(), target, transport)
    assert "Range" not in transport.requests[0].headers
    assert target.read_bytes() == data


def test_partial_of_another_artifact_is_never_continued(tmp_path: Path) -> None:
    data = b"abcdefgh"
    item = descriptor(data)
    partial = leave_partial(tmp_path / "file.bin", item, data[:4], identity="other@v1:file.bin")
    transport = ScriptTransport([ranged(data, 4, ETag="stable-etag")])
    with pytest.raises(DownloadIntegrityError, match="another artifact"):
        fetch(item, tmp_path / "file.bin", transport)
    assert not transport.requests
    assert partial.read_bytes() == data[:4]


def test_partial_from_another_url_is_dropped(tmp_path: Path) -> None:
    data = b"abcdefgh"
    mirror = undeclared(url="https://mirror.test/file.bin")
    leave_partial(tmp_path / "file.bin", mirror, b"XXXX")
    transport = ScriptTransport([full(data)])
    fetch(undeclared(), tmp_path / "file.bin", transport)
    assert "Range" not in transport.requests[0].headers
    assert (tmp_path / "file.bin").read_bytes() == data


def test_unreadable_partial_metadata_is_a_typed_error(tmp_path: Path) -> None:
    partial = leave_partial(tmp_path / "file.bin", undeclared(), b"abcd")
    partial.with_name(partial.name + ".meta.json").write_text("{", encoding="utf-8")
    with pytest.raises(DownloadIntegrityError, match="unreadable"):
        fetch(undeclared(), tmp_path / "file.bin", ScriptTransport([]))


def test_missing_etag_is_none(tmp_path: Path) -> None:
    result = fetch(undeclared(), tmp_path / "file.bin", ScriptTransport([full(b"payload")]))
    assert result.etag is None


@pytest.mark.parametrize("headers", [{}, {"ETag": 'W/"weak"'}])
def test_partial_without_a_validator_or_hash_is_not_resumed(
    tmp_path: Path, headers: dict[str, str]
) -> None:
    old, new = b"OLD-OLD-OLD-", b"new-new-new-"
    interrupted = full(old, **headers)
    interrupted.fail_after_reads = 1
    transport = ScriptTransport([interrupted, full(new, **headers)])
    result = fetch(undeclared(), tmp_path / "file.bin", transport)
    assert (tmp_path / "file.bin").read_bytes() == new
    assert "Range" not in transport.requests[1].headers
    assert (result.attempts, result.resumed_from) == (2, 0)


def test_last_modified_is_the_validator_when_no_strong_etag_exists(tmp_path: Path) -> None:
    data = b"0123456789"
    modified = "Mon, 07 Sep 2026 00:00:00 GMT"
    interrupted = full(data, ETag='W/"weak"', Last_Modified=modified)
    interrupted.fail_after_reads = 1
    transport = ScriptTransport([interrupted, ranged(data, 4, Last_Modified=modified)])
    assert fetch(undeclared(), tmp_path / "file.bin", transport).resumed_from == 4
    assert transport.requests[1].headers["If-Range"] == modified


def test_declared_hash_allows_a_resume_and_catches_a_splice(tmp_path: Path) -> None:
    data = b"0123456789"
    item = undeclared(expected_sha256=hashlib.sha256(data).hexdigest())
    leave_partial(tmp_path / "good.bin", item, data[:4], etag=None)
    transport = ScriptTransport([ranged(data, 4)])
    assert fetch(item, tmp_path / "good.bin", transport).resumed_from == 4
    assert "If-Range" not in transport.requests[0].headers

    leave_partial(tmp_path / "spliced.bin", item, b"XXXX", etag=None)
    with pytest.raises(DownloadIntegrityError, match="SHA256"):
        fetch(item, tmp_path / "spliced.bin", ScriptTransport([ranged(data, 4)]))
    assert not (tmp_path / "spliced.bin").exists()
    assert fetch(item, tmp_path / "spliced.bin", ScriptTransport([full(data)])).bytes == 10


def test_md5_mismatch_is_rejected(tmp_path: Path) -> None:
    item = undeclared(expected_md5="0" * 32)
    with pytest.raises(DownloadIntegrityError, match="MD5"):
        fetch(item, tmp_path / "file.bin", ScriptTransport([full(b"payload")]))


def test_oversized_body_stops_at_the_declared_size(tmp_path: Path) -> None:
    item = descriptor(b"1234567890")
    endless = MemoryResponse(b"x" * 100_000, headers={"ETag": "stable-etag"})
    with pytest.raises(DownloadIntegrityError, match="oversized body: more than 10 bytes"):
        fetch(item, tmp_path / "file.bin", ScriptTransport([endless]))
    assert endless.position == 11
    assert not list(tmp_path.iterdir())


def test_transfer_limit_applies_before_and_during_the_body(tmp_path: Path) -> None:
    limited = RetryPolicy(attempts=3, base_delay_seconds=0, block_bytes=64, maximum_bytes=1000)
    announced = full(b"x" * 5000)
    with pytest.raises(DownloadIntegrityError, match="exceeds the limit of 1000 bytes"):
        fetch(undeclared(), tmp_path / "a.bin", ScriptTransport([announced]), retry=limited)
    assert announced.reads == 0

    chunked = MemoryResponse(b"x" * 100_000, headers={"Transfer-Encoding": "chunked"})
    with pytest.raises(DownloadIntegrityError, match="more than 1000 bytes"):
        fetch(undeclared(), tmp_path / "b.bin", ScriptTransport([chunked]), retry=limited)
    assert chunked.position == 1001

    declared = ScriptTransport([])
    with pytest.raises(DownloadIntegrityError, match="exceeds the limit"):
        fetch(descriptor(b"x" * 5000), tmp_path / "c.bin", declared, retry=limited)
    with pytest.raises(ValueError, match="maximum_bytes"):
        RetryPolicy(maximum_bytes=0)


@pytest.mark.parametrize("code", [408, 429, 500, 503])
@pytest.mark.parametrize("raised", [True, False])
def test_temporary_statuses_are_retried(tmp_path: Path, code: int, raised: bool) -> None:
    refusal = http_error(code) if raised else MemoryResponse(b"busy", status=code)
    transport = ScriptTransport([refusal, full(b"payload")])
    assert fetch(undeclared(), tmp_path / "file.bin", transport).attempts == 2


def test_storage_failures_are_not_retried(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    full_disk = OSError(errno.ENOSPC, "No space left on device")
    transport = ScriptTransport([full_disk])
    with pytest.raises(DownloadStorageError, match="No space left") as caught:
        fetch(undeclared(), tmp_path / "a.bin", transport)
    assert caught.value.__cause__ is full_disk

    def refuse(self: object, block: bytes) -> None:
        raise full_disk

    monkeypatch.setattr(acquisition_http._Partial, "append", refuse)
    transport = ScriptTransport([full(b"payload"), full(b"payload")])
    with pytest.raises(DownloadStorageError):
        fetch(undeclared(), tmp_path / "b.bin", transport)
    assert len(transport.requests) == 1


def test_finished_target_is_reused_only_for_its_own_artifact(tmp_path: Path) -> None:
    item = undeclared(source_id="first")
    target = tmp_path / "file.bin"
    first = fetch(item, target, ScriptTransport([full(b"payload", ETag='"seen"')]))
    again = fetch(item, target, ScriptTransport([]))
    assert (again.state, again.etag, again.final_url) == ("already_present", "seen", item.url)
    assert again.sha256 == first.sha256

    with pytest.raises(DownloadIntegrityError, match="another artifact"):
        fetch(undeclared(source_id="second"), target, ScriptTransport([]))
    assert target.read_bytes() == b"payload"


@pytest.mark.parametrize(
    ("changes", "edit", "reason"),
    [
        ({"url": "https://example.test/moved.bin"}, None, "another URL"),
        ({"url": "https://example.test/file.bin?token=2"}, None, "another URL"),
        ({"expected_etag": "new"}, None, "another ETag"),
        ({"expected_bytes": 3}, None, "unexpected size"),
        ({"expected_md5": hashlib.md5(b"new").hexdigest()}, None, "wrong MD5"),
        ({"expected_sha256": hashlib.sha256(b"new").hexdigest()}, None, "wrong SHA256"),
        ({}, "content", "changed after"),
        ({}, "record", "no source record"),
        ({}, "no record", "no source record"),
    ],
)
def test_finished_target_that_cannot_be_the_artifact_is_replaced(
    tmp_path: Path, changes: dict[str, object], edit: str | None, reason: str
) -> None:
    target, receipt = tmp_path / "file.bin", tmp_path / "receipt.json"
    record = target.with_name("file.bin.source.json")
    fetch(undeclared(), target, ScriptTransport([full(b"payload", ETag='"seen"')]))
    if edit == "content":
        target.write_bytes(b"edited!")
    elif edit == "record":
        record.write_text("{", encoding="utf-8")
    elif edit == "no record":
        record.unlink()
    old, item = target.read_bytes(), undeclared(**changes)

    transport = ScriptTransport([full(b"new", ETag='"new"')])
    result = fetch(item, target, transport, receipt_path=receipt)
    assert result.state == "downloaded"
    assert reason in str(json.loads(receipt.read_bytes())["replaced"])
    assert target.read_bytes() == b"new"
    assert [path.read_bytes() for path in tmp_path.glob("*.rejected.*")] == [old]
    assert fetch(item, target, ScriptTransport([])).replaced is None


def test_server_that_stays_wrong_is_asked_once_per_run(tmp_path: Path) -> None:
    item = undeclared(expected_sha256=hashlib.sha256(b"right").hexdigest())
    target = tmp_path / "file.bin"
    target.write_bytes(b"wrong")
    for _ in range(3):
        transport = ScriptTransport([full(b"wrong"), full(b"right")])
        with pytest.raises(DownloadIntegrityError, match="SHA256"):
            fetch(item, target, transport)
        assert len(transport.requests) == 1
    # Equal content is kept once, however often it is refused.
    assert len(list(tmp_path.glob("*.rejected.*"))) == 2
    assert fetch(item, target, ScriptTransport([full(b"right")])).sha256 == item.expected_sha256


def test_hash_verified_target_does_not_need_its_record(tmp_path: Path) -> None:
    target = tmp_path / "file.bin"
    target.write_bytes(b"payload")
    target.with_name("file.bin.source.json").write_text("{", encoding="utf-8")
    item = undeclared(expected_sha256=hashlib.sha256(b"payload").hexdigest())
    assert fetch(item, target, ScriptTransport([])).state == "already_present"


def test_attempts_are_counted_again_after_progress(tmp_path: Path) -> None:
    data = b"0123456789ABCDEF"
    drip = [
        MemoryResponse(data[:3], headers={"ETag": '"v"', "Content-Length": "16"}),
        *(
            MemoryResponse(
                data[start : start + 3],
                status=206,
                headers={"ETag": '"v"', "Content-Range": f"bytes {start}-15/16"},
            )
            for start in range(3, 16, 3)
        ),
    ]
    delays: list[float] = []
    retry = RetryPolicy(attempts=2, base_delay_seconds=1.0, block_bytes=4)
    result = download_to_quarantine(
        undeclared(),
        tmp_path / "file.bin",
        guard=SealedRangeGuard(),
        transport=ScriptTransport([*drip]),
        retry=retry,
        sleeper=delays.append,
    )
    assert (tmp_path / "file.bin").read_bytes() == data
    assert result.attempts == 6
    assert delays == [1.0] * 5

    # Failures without progress still exhaust the attempts, also after some progress.
    stalled = ScriptTransport([drip[0], *(OSError("reset") for _ in range(9))])
    drip[0].position = drip[0].reads = 0
    with pytest.raises(DownloadExhausted, match="after 2 attempts"):
        fetch(undeclared(), tmp_path / "other.bin", stalled, retry=retry)
    assert len(stalled.requests) == 2


# A space ends most patterns for a URL, but not what an error message quotes.
QUERY = "n=a CALLERSECRET&token=CALLERSECRET"
SIGNED = f"https://user:USERSECRET@example.test/file.bin?{QUERY}#FRAGSECRET"


def test_credentials_in_the_url_are_never_stored(tmp_path: Path) -> None:
    item = undeclared(url=SIGNED)
    interrupted = full(b"0123456789", ETag='"v"')
    interrupted.fail_after_reads = 1
    interrupted.url = "https://cdn.test/file.bin?X-Signature=CDNSECRET"
    once = RetryPolicy(attempts=1, block_bytes=4)
    with pytest.raises(DownloadExhausted):
        fetch(item, tmp_path / "file.bin", ScriptTransport([interrupted]), retry=once)
    partial = json.loads((tmp_path / "file.bin.part.meta.json").read_bytes())
    assert partial["url"] == "https://example.test/file.bin"
    assert partial["url_sha256"] == url_digest(SIGNED)

    transport = ScriptTransport([ranged(b"0123456789", 4, ETag='"v"')])
    receipt = tmp_path / "receipt.json"
    result = fetch(item, tmp_path / "file.bin", transport, receipt_path=receipt)
    assert result.resumed_from == 4
    # The request itself still carries them.
    assert transport.requests[0].url == SIGNED
    assert fetch(item, tmp_path / "file.bin", ScriptTransport([])).state == "already_present"
    for path in tmp_path.iterdir():
        assert b"SECRET" not in path.read_bytes(), path.name


@pytest.mark.parametrize(
    "failure",
    [
        OSError(f"Max retries exceeded with url: /file.bin?{QUERY} (reset)"),
        OSError(f"cannot reach {SIGNED}"),
        OSError("redirected to 'https://u:p-SECRET@cdn.test/x?X-Signature=CDNSECRET' and lost"),
        http.client.InvalidURL(f"URL can't contain control characters. {SIGNED!r}"),
        ValueError(f"unknown url type: {SIGNED!r}"),
    ],
)
def test_error_messages_carry_no_credentials_from_a_url(tmp_path: Path, failure: Exception) -> None:
    item = undeclared(url=SIGNED)
    transport = ScriptTransport([failure])
    with pytest.raises(AcquisitionError) as caught:
        fetch(item, tmp_path / "file.bin", transport, retry=RetryPolicy(1))
    assert "SECRET" not in str(caught.value)
    if not isinstance(failure, OSError):
        assert isinstance(caught.value, DownloadIntegrityError)
        assert caught.value.__cause__ is None and caught.value.__suppress_context__


def test_storage_errors_name_the_file_but_not_its_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def refuse(self: object, block: bytes) -> None:
        raise OSError(errno.EROFS, "Read-only file system", str(tmp_path / "file.bin.part"))

    monkeypatch.setattr(acquisition_http._Partial, "append", refuse)
    with pytest.raises(
        DownloadStorageError, match=r"Read-only file system: file\.bin\.part"
    ) as error:
        fetch(undeclared(), tmp_path / "file.bin", ScriptTransport([full(b"payload")]))
    assert tmp_path.name not in str(error.value)


def test_repeated_run_keeps_the_first_receipt(tmp_path: Path) -> None:
    receipt = tmp_path / "receipt.json"
    transport = ScriptTransport([full(b"payload", ETag='"seen"')])
    fetch(undeclared(), tmp_path / "file.bin", transport, receipt_path=receipt)
    written = receipt.read_bytes()
    assert json.loads(written)["state"] == "downloaded"
    fetch(undeclared(), tmp_path / "file.bin", ScriptTransport([]), receipt_path=receipt)
    assert receipt.read_bytes() == written


def test_reused_and_recovered_bytes_keep_their_sealed_origin(tmp_path: Path) -> None:
    guard = SealedRangeGuard((SealedRange("late", dt.date(2026, 9, 10), dt.date(2026, 9, 20)),))
    item = undeclared(remote_path="trades-2026-08-01.bin")
    sealed_url = "https://cdn.test/trades-2026-09-15.bin"
    response = full(b"payload")
    response.url = sealed_url
    fetch(item, tmp_path / "reused.bin", ScriptTransport([response]))
    leave_partial(
        tmp_path / "recovered.bin", item, b"payload", total=len(b"payload"), final_url=sealed_url
    )
    for name in ("reused.bin", "recovered.bin"):
        with pytest.raises(SealedRangeViolation, match="late"):
            fetch(item, tmp_path / name, ScriptTransport([]), guard=guard)


def test_verified_target_survives_a_move_from_http_to_https(tmp_path: Path) -> None:
    digest = hashlib.sha256(b"payload").hexdigest()
    old = undeclared(url="http://example.test/file.bin", expected_sha256=digest)
    fetch(old, tmp_path / "file.bin", ScriptTransport([full(b"payload")]))
    new = undeclared(url="https://example.test/file.bin", expected_sha256=digest)
    assert fetch(new, tmp_path / "file.bin", ScriptTransport([])).state == "already_present"


def test_final_url_is_recorded_without_its_query(tmp_path: Path) -> None:
    response = full(b"payload")
    response.url = "https://user:pw@cdn.test/object/1?X-Signature=secret#part"
    result = fetch(undeclared(), tmp_path / "file.bin", ScriptTransport([response]))
    assert result.final_url == "https://cdn.test/object/1"


@pytest.mark.parametrize("final_url", ["http://example.test/file.bin", "ftp://example.test/f"])
def test_transport_that_stepped_down_from_https_is_refused(tmp_path: Path, final_url: str) -> None:
    response = full(b"payload")
    response.url = final_url
    with pytest.raises(DownloadIntegrityError, match="refused redirect from https"):
        fetch(undeclared(), tmp_path / "file.bin", ScriptTransport([response]))
    assert response.reads == 0


def test_redirect_into_a_sealed_range_is_refused_before_the_body(tmp_path: Path) -> None:
    guard = SealedRangeGuard((SealedRange("late", dt.date(2026, 9, 10), dt.date(2026, 9, 20)),))
    item = undeclared(remote_path="trades-2026-08-01.bin")
    response = full(b"payload")
    response.url = "https://cdn.test/trades-2026-09-15.bin"
    with pytest.raises(SealedRangeViolation, match="late"):
        fetch(item, tmp_path / "file.bin", ScriptTransport([response]), guard=guard)
    assert response.reads == 0


@pytest.mark.parametrize(
    ("source", "destination", "allowed"),
    [
        ("https://a.test/x", "https://b.test/x", True),
        ("http://a.test/x", "http://b.test/x", True),
        ("http://a.test/x", "https://b.test/x", True),
        ("https://a.test/x", "http://a.test/x", False),
        ("http://a.test/x", "ftp://a.test/x", False),
        ("http://a.test/x", "file:///etc/passwd", False),
    ],
)
def test_redirect_rule_and_unread_redirect_body(
    source: str, destination: str, allowed: bool
) -> None:
    body = io.BytesIO(b"x" * 1000)
    arguments = (body, 302, "Found", http.client.HTTPMessage(), destination)
    request = urllib.request.Request(source)
    handler = acquisition_http._RedirectHandler()
    if allowed:
        followed = handler.redirect_request(request, *arguments)
        assert followed is not None and followed.full_url == destination
    else:
        with pytest.raises(DownloadIntegrityError, match="refused redirect"):
            handler.redirect_request(request, *arguments)
    assert body.closed
