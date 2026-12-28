from __future__ import annotations

import hashlib
import http.server
import io
import json
import socket
import threading
import zipfile
from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path

import pytest

from neot.data.acquisition.catalog import ArtifactDescriptor, SealedRangeGuard
from neot.data.acquisition.content_store import ContentAddressedStore
from neot.data.acquisition.http import (
    DownloadExhausted,
    DownloadIntegrityError,
    RetryPolicy,
    download_to_quarantine,
)


def archive_bytes() -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("trades.csv", "ts,price\n1,100\n2,101\n")
    return buffer.getvalue()


@pytest.fixture
def interrupted_http_server() -> Iterator[tuple[str, bytes, list[str | None]]]:
    data = archive_bytes()
    ranges: list[str | None] = []

    class Handler(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args: object) -> None:
            return None

        def do_GET(self) -> None:
            requested_range = self.headers.get("Range")
            ranges.append(requested_range)
            if len(ranges) == 1:
                split = len(data) // 2
                self.send_response(200)
                self.send_header("Content-Length", str(len(data)))
                self.send_header("ETag", '"archive-v1"')
                self.end_headers()
                self.wfile.write(data[:split])
                self.wfile.flush()
                self.connection.shutdown(socket.SHUT_RDWR)
                self.connection.close()
                return
            assert requested_range is not None
            start = int(requested_range.removeprefix("bytes=").removesuffix("-"))
            body = data[start:]
            self.send_response(206)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Content-Range", f"bytes {start}-{len(data) - 1}/{len(data)}")
            self.send_header("ETag", '"archive-v1"')
            self.end_headers()
            self.wfile.write(body)

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    host, port = server.server_address
    try:
        yield f"http://{host}:{port}/archive.zip", data, ranges
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_real_urllib_resume_audit_promotion_pipeline(
    tmp_path: Path,
    interrupted_http_server: tuple[str, bytes, list[str | None]],
) -> None:
    url, data, ranges = interrupted_http_server
    artifact = ArtifactDescriptor(
        source_id="local_fixture",
        revision="v1",
        remote_path="BTCUSDT/trades-2026-09-01.zip",
        url=url,
        expected_bytes=len(data),
        expected_sha256=hashlib.sha256(data).hexdigest(),
        expected_md5=hashlib.md5(data, usedforsecurity=False).hexdigest(),
        expected_etag="archive-v1",
    )
    store = ContentAddressedStore(tmp_path, guard=SealedRangeGuard())
    result = store.acquire(
        artifact,
        retry=RetryPolicy(
            attempts=3,
            base_delay_seconds=0,
            maximum_delay_seconds=0,
            timeout_seconds=5,
            block_bytes=16,
        ),
    )
    assert result.download.attempts == 2
    assert ranges[0] is None
    assert ranges[1] is not None and ranges[1].startswith("bytes=")
    assert result.audit.passed
    assert (tmp_path / result.promotion.object_key).read_bytes() == data
    assert (tmp_path / result.promotion.quality_key).read_bytes() == data


@dataclass(slots=True)
class Reply:
    status: int = 200
    body: bytes = b""
    headers: dict[str, str] = field(default_factory=dict)
    cut_after: int | None = None


@dataclass(slots=True)
class ScriptedServer:
    """Answers each path from a list of replies; the last reply repeats."""

    origin: str = ""
    replies: dict[str, list[Reply]] = field(default_factory=dict)
    ranges: list[str | None] = field(default_factory=list)


def scripted_server() -> Iterator[ScriptedServer]:
    script = ScriptedServer()

    class Handler(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args: object) -> None:
            return None

        def do_GET(self) -> None:
            script.ranges.append(self.headers.get("Range"))
            queue = script.replies[self.path]
            reply = queue.pop(0) if len(queue) > 1 else queue[0]
            self.send_response(reply.status)
            for name, value in {"Content-Length": str(len(reply.body)), **reply.headers}.items():
                self.send_header(name, value)
            self.end_headers()
            self.wfile.write(reply.body[: reply.cut_after])
            if reply.cut_after is not None:
                self.wfile.flush()
                self.connection.shutdown(socket.SHUT_RDWR)
                self.close_connection = True

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    script.origin = f"http://127.0.0.1:{server.server_address[1]}"
    try:
        yield script
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


origin_server = pytest.fixture(scripted_server, name="origin_server")
cdn_server = pytest.fixture(scripted_server, name="cdn_server")

FAST = RetryPolicy(attempts=2, base_delay_seconds=0, timeout_seconds=5, block_bytes=1024)


def plain_artifact(url: str) -> ArtifactDescriptor:
    return ArtifactDescriptor("local_fixture", "v1", "trades.csv", url)


def test_body_shorter_than_content_length_is_not_promoted(
    tmp_path: Path, origin_server: ScriptedServer
) -> None:
    body = b"ts,price\n" + b"1,100\n" * 1000
    origin_server.replies["/trades.csv"] = [Reply(body=body, cut_after=2000)]
    store = ContentAddressedStore(tmp_path, guard=SealedRangeGuard())
    artifact = plain_artifact(f"{origin_server.origin}/trades.csv")
    with pytest.raises(DownloadExhausted, match="incomplete body: 2000 < 6009"):
        store.acquire(artifact, retry=FAST)
    assert not store.quarantine_path(artifact).exists()
    assert not store.catalog.path.exists()
    # Neither attempt could resume: the server offers no validator and no hash is declared.
    assert origin_server.ranges == [None, None]

    origin_server.replies["/trades.csv"] = [Reply(body=body)]
    result = store.acquire(artifact, retry=FAST)
    assert (result.download.bytes, result.download.etag) == (6009, None)


def test_refused_range_restarts_instead_of_failing_forever(
    tmp_path: Path, origin_server: ScriptedServer
) -> None:
    body = b"ts,price\n1,100\n"
    tagged = {"ETag": '"v1"'}
    origin_server.replies["/trades.csv"] = [
        Reply(body=b"x" * 6009, headers=tagged, cut_after=2000),
        Reply(status=416, headers={"Content-Range": f"bytes */{len(body)}"}),
        Reply(body=body, headers={"ETag": '"v2"'}),
    ]
    store = ContentAddressedStore(tmp_path, guard=SealedRangeGuard())
    artifact = plain_artifact(f"{origin_server.origin}/trades.csv")
    result = store.acquire(artifact, retry=FAST)
    assert origin_server.ranges == [None, "bytes=2000-", None]
    assert (result.download.bytes, result.download.resumed_from) == (len(body), 0)


def test_cross_host_redirect_is_followed_and_recorded(
    tmp_path: Path, origin_server: ScriptedServer, cdn_server: ScriptedServer
) -> None:
    location = f"{cdn_server.origin}/object/7?X-Signature=secret"
    # The redirect body is never sent in full, so reading it would fail the transfer.
    origin_server.replies["/trades.csv"] = [
        Reply(
            status=302,
            body=b"moved",
            headers={"Location": location, "Content-Length": "1000000"},
            cut_after=5,
        )
    ]
    cdn_server.replies["/object/7?X-Signature=secret"] = [Reply(body=b"ts,price\n1,100\n")]
    store = ContentAddressedStore(tmp_path, guard=SealedRangeGuard())
    artifact = plain_artifact(f"{origin_server.origin}/trades.csv")
    result = store.acquire(artifact, retry=FAST)
    assert result.download.final_url == f"{cdn_server.origin}/object/7"
    receipt = json.loads(store.receipt_path("download", artifact).read_text(encoding="utf-8"))
    assert receipt["final_url"] == f"{cdn_server.origin}/object/7"
    assert result.promotion.quality_key is None


@pytest.mark.parametrize(
    "location",
    [
        "ftp://127.0.0.1:1/trades.csv",
        "file:///etc/hosts",
        "http://[not-an-address/trades.csv",
        f"http://{'a' * 70}.invalid/trades.csv",
    ],
)
def test_unusable_redirect_is_refused_without_retry(
    tmp_path: Path, origin_server: ScriptedServer, location: str
) -> None:
    origin_server.replies["/trades.csv"] = [Reply(status=302, headers={"Location": location})]
    with pytest.raises(DownloadIntegrityError):
        download_to_quarantine(
            plain_artifact(f"{origin_server.origin}/trades.csv"),
            tmp_path / "trades.csv",
            guard=SealedRangeGuard(),
            retry=FAST,
        )
    assert len(origin_server.ranges) == 1
    assert not (tmp_path / "trades.csv").exists()


def test_truncated_chunked_body_is_retried(tmp_path: Path, origin_server: ScriptedServer) -> None:
    chunked = {"Transfer-Encoding": "chunked"}
    encoded = b"5\r\nts,pr\r\n4\r\nice\n\r\n0\r\n\r\n"
    origin_server.replies["/trades.csv"] = [
        Reply(body=encoded, headers=chunked, cut_after=10),
        Reply(body=encoded, headers=chunked),
    ]
    result = download_to_quarantine(
        plain_artifact(f"{origin_server.origin}/trades.csv"),
        tmp_path / "trades.csv",
        guard=SealedRangeGuard(),
        retry=FAST,
    )
    assert result.attempts == 2
    assert (tmp_path / "trades.csv").read_bytes() == b"ts,price\n"
