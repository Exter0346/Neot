from __future__ import annotations

import hashlib
import http.server
import io
import socket
import threading
import zipfile
from collections.abc import Iterator
from pathlib import Path

import pytest

from neot.data.acquisition.catalog import ArtifactDescriptor, SealedRangeGuard
from neot.data.acquisition.content_store import ContentAddressedStore
from neot.data.acquisition.http import RetryPolicy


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
