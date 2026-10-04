from __future__ import annotations

import hashlib
import http.client
import json
import os
import re
import time
import urllib.error
import urllib.request
import uuid
from collections.abc import Callable, Mapping
from dataclasses import asdict, dataclass
from pathlib import Path
from types import TracebackType
from typing import BinaryIO, Protocol, Self

from neot.data.acquisition.catalog import ArtifactDescriptor, SealedRangeGuard
from neot.storage.durable_writer import atomic_write_json

_CONTENT_RANGE = re.compile(r"^bytes (\d+)-(\d+)/(\d+|\*)$", re.IGNORECASE)


class AcquisitionError(RuntimeError):
    """Base error for controlled historical acquisition."""


class DownloadIntegrityError(AcquisitionError):
    """Raised for non-retryable size, range, identity, or checksum violations."""


class DownloadExhausted(AcquisitionError):
    """Raised after all retryable attempts have failed."""


class _RetryableHttpStatus(OSError):
    pass


@dataclass(frozen=True, slots=True)
class HttpRequest:
    url: str
    headers: Mapping[str, str]
    timeout_seconds: float


class HttpResponse(Protocol):
    status: int
    headers: Mapping[str, str]

    def read(self, size: int = -1) -> bytes: ...

    def __enter__(self) -> Self: ...

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None: ...


class HttpTransport(Protocol):
    def open(self, request: HttpRequest) -> HttpResponse: ...


class _UrllibResponse:
    def __init__(self, response: BinaryIO, status: int, headers: Mapping[str, str]) -> None:
        self._response = response
        self.status = status
        self.headers = headers

    def read(self, size: int = -1) -> bytes:
        return self._response.read(size)

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self._response.close()


class UrllibTransport:
    """Standard-library transport; tests can inject a local or in-memory replacement."""

    def open(self, request: HttpRequest) -> HttpResponse:
        raw_request = urllib.request.Request(request.url, headers=dict(request.headers))
        response = urllib.request.urlopen(raw_request, timeout=request.timeout_seconds)
        status = int(getattr(response, "status", response.getcode()))
        headers = {str(key): str(value) for key, value in response.headers.items()}
        return _UrllibResponse(response, status, headers)


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    attempts: int = 5
    base_delay_seconds: float = 1.0
    maximum_delay_seconds: float = 30.0
    timeout_seconds: float = 90.0
    block_bytes: int = 4 * 1024 * 1024

    def __post_init__(self) -> None:
        if self.attempts <= 0:
            raise ValueError("attempts must be positive")
        if self.base_delay_seconds < 0 or self.maximum_delay_seconds < 0:
            raise ValueError("retry delays cannot be negative")
        if self.timeout_seconds <= 0 or self.block_bytes <= 0:
            raise ValueError("timeout_seconds and block_bytes must be positive")

    def delay(self, failed_attempt: int) -> float:
        multiplier = 2.0 ** max(0, failed_attempt - 1)
        return min(self.maximum_delay_seconds, self.base_delay_seconds * multiplier)


@dataclass(frozen=True, slots=True)
class DownloadResult:
    state: str
    target_key: str
    bytes: int
    sha256: str
    md5: str
    etag: str | None
    attempts: int
    resumed_from: int

    def to_dict(self) -> dict[str, object]:
        return asdict(self)


def sha256_file(path: Path, block_bytes: int = 8 * 1024 * 1024) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        while block := stream.read(block_bytes):
            digest.update(block)
    return digest.hexdigest()


def md5_file(path: Path, block_bytes: int = 8 * 1024 * 1024) -> str:
    digest = hashlib.md5(usedforsecurity=False)
    with path.open("rb") as stream:
        while block := stream.read(block_bytes):
            digest.update(block)
    return digest.hexdigest()


def normalize_etag(value: str | None) -> str | None:
    if value is None:
        return None
    normalized = value.strip()
    if normalized.startswith("W/"):
        normalized = normalized[2:].strip()
    if len(normalized) >= 2 and normalized[0] == normalized[-1] == '"':
        normalized = normalized[1:-1]
    return normalized or None


def _header(headers: Mapping[str, str], name: str) -> str | None:
    wanted = name.casefold()
    return next(
        (str(value) for key, value in headers.items() if str(key).casefold() == wanted),
        None,
    )


def _parse_content_range(value: str | None) -> tuple[int, int, int | None]:
    if value is None or (match := _CONTENT_RANGE.fullmatch(value.strip())) is None:
        raise DownloadIntegrityError("206 response lacks a valid Content-Range")
    start, end, total = match.groups()
    parsed_start, parsed_end = int(start), int(end)
    if parsed_end < parsed_start:
        raise DownloadIntegrityError("Content-Range end precedes start")
    return parsed_start, parsed_end, None if total == "*" else int(total)


def _part_metadata_path(partial: Path) -> Path:
    return partial.with_name(partial.name + ".meta.json")


def _read_part_metadata(path: Path) -> dict[str, object] | None:
    if not path.exists():
        return None
    value = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(value, dict):
        raise DownloadIntegrityError("partial metadata must be a JSON object")
    return value


def _validate_existing(path: Path, artifact: ArtifactDescriptor) -> DownloadResult | None:
    if not path.exists():
        return None
    size = path.stat().st_size
    if artifact.expected_bytes is not None and size != artifact.expected_bytes:
        return None
    sha256 = sha256_file(path)
    md5 = md5_file(path)
    if artifact.expected_sha256 is not None and sha256 != artifact.expected_sha256.lower():
        raise DownloadIntegrityError("existing quarantine object has wrong SHA256")
    if artifact.expected_md5 is not None and md5 != artifact.expected_md5.lower():
        raise DownloadIntegrityError("existing quarantine object has wrong MD5")
    return DownloadResult(
        state="already_present",
        target_key=artifact.remote_path.replace("\\", "/"),
        bytes=size,
        sha256=sha256,
        md5=md5,
        etag=normalize_etag(artifact.expected_etag),
        attempts=0,
        resumed_from=0,
    )


def _preserve_rejected(partial: Path) -> Path | None:
    if not partial.exists():
        return None
    rejected = partial.with_name(f"{partial.name}.rejected.{uuid.uuid4().hex}")
    os.replace(partial, rejected)
    return rejected


_RETRYABLE = (
    OSError,
    EOFError,
    TimeoutError,
    urllib.error.URLError,
    http.client.HTTPException,
)


def download_to_quarantine(
    artifact: ArtifactDescriptor,
    target: Path,
    *,
    guard: SealedRangeGuard,
    transport: HttpTransport | None = None,
    retry: RetryPolicy | None = None,
    sleeper: Callable[[float], None] = time.sleep,
    receipt_path: Path | None = None,
    user_agent: str = "neot-controlled-acquisition/0.1",
) -> DownloadResult:
    """Download one immutable artifact, retaining a safe partial for byte-range resume."""

    guard.ensure_allowed(artifact)
    target.parent.mkdir(parents=True, exist_ok=True)
    existing_result = _validate_existing(target, artifact)
    if existing_result is not None:
        if receipt_path is not None:
            atomic_write_json(receipt_path, existing_result.to_dict(), pretty=True)
        return existing_result

    partial = target.with_name(target.name + ".part")
    metadata_path = _part_metadata_path(partial)
    if target.exists():
        raise DownloadIntegrityError("existing target is incomplete or has an unexpected size")
    metadata = _read_part_metadata(metadata_path)
    if partial.exists() and metadata is None:
        raise DownloadIntegrityError("orphan partial lacks identity metadata")
    if metadata is not None and (
        metadata.get("url") != artifact.url or metadata.get("identity") != artifact.identity
    ):
        raise DownloadIntegrityError("partial metadata belongs to another artifact")

    effective_retry = retry or RetryPolicy()
    client = transport or UrllibTransport()
    last_error: BaseException | None = None
    first_resume_offset = partial.stat().st_size if partial.exists() else 0
    for attempt in range(1, effective_retry.attempts + 1):
        offset = partial.stat().st_size if partial.exists() else 0
        headers: dict[str, str] = {"User-Agent": user_agent, "Accept-Encoding": "identity"}
        recorded_etag = (
            normalize_etag(str(metadata.get("etag"))) if metadata and metadata.get("etag") else None
        )
        if offset:
            headers["Range"] = f"bytes={offset}-"
            if recorded_etag is not None:
                headers["If-Range"] = f'"{recorded_etag}"'
        request = HttpRequest(artifact.url, headers, effective_retry.timeout_seconds)
        try:
            with client.open(request) as response:
                if response.status in {408, 429} or 500 <= response.status <= 599:
                    raise _RetryableHttpStatus(f"retryable HTTP status {response.status}")
                if response.status not in {200, 206}:
                    raise DownloadIntegrityError(f"unexpected HTTP status {response.status}")
                response_etag = normalize_etag(_header(response.headers, "ETag"))
                expected_etag = normalize_etag(artifact.expected_etag)
                if expected_etag is not None and response_etag != expected_etag:
                    raise DownloadIntegrityError(
                        f"ETag mismatch: {response_etag!r} != {expected_etag!r}"
                    )
                if recorded_etag is not None and response_etag not in {None, recorded_etag}:
                    raise DownloadIntegrityError(
                        "remote ETag changed while resuming partial content"
                    )

                append = offset > 0 and response.status == 206
                if response.status == 206:
                    start, _end, total = _parse_content_range(
                        _header(response.headers, "Content-Range")
                    )
                    expected_start = offset if append else 0
                    if start != expected_start:
                        raise DownloadIntegrityError(
                            f"Content-Range starts at {start}, expected {expected_start}"
                        )
                    if (
                        artifact.expected_bytes is not None
                        and total is not None
                        and total != artifact.expected_bytes
                    ):
                        raise DownloadIntegrityError("Content-Range total conflicts with manifest")
                mode = "ab" if append else "wb"
                if not append:
                    offset = 0
                metadata = {
                    "schema": "neot_download_partial/v1",
                    "identity": artifact.identity,
                    "url": artifact.url,
                    "etag": response_etag,
                }
                atomic_write_json(metadata_path, metadata, pretty=True)
                with partial.open(mode) as stream:
                    while block := response.read(effective_retry.block_bytes):
                        stream.write(block)
                    stream.flush()
                    os.fsync(stream.fileno())

            size = partial.stat().st_size
            if artifact.expected_bytes is not None and size < artifact.expected_bytes:
                raise OSError(f"incomplete body: {size} < {artifact.expected_bytes}")
            if artifact.expected_bytes is not None and size > artifact.expected_bytes:
                raise DownloadIntegrityError(f"oversized body: {size} > {artifact.expected_bytes}")
            sha256 = sha256_file(partial)
            md5 = md5_file(partial)
            if artifact.expected_sha256 is not None and sha256 != artifact.expected_sha256.lower():
                _preserve_rejected(partial)
                metadata_path.unlink(missing_ok=True)
                raise DownloadIntegrityError("downloaded SHA256 does not match manifest")
            if artifact.expected_md5 is not None and md5 != artifact.expected_md5.lower():
                _preserve_rejected(partial)
                metadata_path.unlink(missing_ok=True)
                raise DownloadIntegrityError("downloaded MD5 does not match manifest")
            os.replace(partial, target)
            metadata_path.unlink(missing_ok=True)
            response_etag = (
                normalize_etag(str(metadata.get("etag"))) if metadata is not None else None
            )
            result = DownloadResult(
                state="downloaded",
                target_key=artifact.remote_path.replace("\\", "/"),
                bytes=size,
                sha256=sha256,
                md5=md5,
                etag=normalize_etag(artifact.expected_etag) or response_etag,
                attempts=attempt,
                resumed_from=first_resume_offset,
            )
            if receipt_path is not None:
                atomic_write_json(receipt_path, result.to_dict(), pretty=True)
            return result
        except DownloadIntegrityError:
            raise
        except _RETRYABLE as exc:
            if isinstance(exc, urllib.error.HTTPError) and not (
                exc.code in {408, 429} or 500 <= exc.code <= 599
            ):
                raise DownloadIntegrityError(f"non-retryable HTTP status {exc.code}") from exc
            last_error = exc
            if attempt == effective_retry.attempts:
                break
            sleeper(effective_retry.delay(attempt))
    raise DownloadExhausted(
        f"download failed after {effective_retry.attempts} attempts: "
        f"{artifact.identity}: {last_error}"
    )
