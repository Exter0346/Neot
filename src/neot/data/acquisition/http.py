from __future__ import annotations

import errno
import hashlib
import http.client
import os
import re
import time
import urllib.error
import urllib.request
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import asdict, dataclass, replace
from pathlib import Path
from types import TracebackType
from typing import IO, BinaryIO, Protocol, Self
from urllib.parse import urlsplit, urlunsplit

from neot.data.acquisition.catalog import (
    ArtifactDescriptor,
    SealedRangeGuard,
    read_json_object,
)
from neot.storage.atomic import replace_file, sha256_file
from neot.storage.durable_writer import atomic_write_json

_CONTENT_LENGTH = re.compile(r"[0-9]{1,18}")
_CONTENT_RANGE = re.compile(r"bytes ([0-9]{1,18})-([0-9]{1,18})/([0-9]{1,18}|\*)", re.IGNORECASE)
# User info, query, and fragment of a URL, or of a request path, inside a message.
_URL_CREDENTIALS = re.compile(r"(?<=//)[^/\s'\"]*@|(?<=[?#])[^\s'\"<>)]+")


class AcquisitionError(RuntimeError):
    """Base error for controlled historical acquisition."""


class DownloadIntegrityError(AcquisitionError):
    """Raised for non-retryable size, range, identity, or checksum violations."""


class DownloadExhausted(AcquisitionError):
    """Raised after all retryable attempts have failed."""


class DownloadStorageError(AcquisitionError):
    """Raised when local storage fails, which repeating the request cannot repair."""


class _RetryableHttpStatus(OSError):
    pass


class _IncompleteTransfer(OSError):
    pass


class _RangeNotSatisfiable(Exception):
    pass


class _UnusableTarget(Exception):
    """Says why a finished file cannot be the requested artifact and has to be replaced."""


@dataclass(frozen=True, slots=True)
class HttpRequest:
    url: str
    headers: Mapping[str, str]
    timeout_seconds: float


class HttpResponse(Protocol):
    """Minimal response; a transport that follows redirects also exposes the final ``url``."""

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
    def __init__(
        self, response: BinaryIO, status: int, headers: Mapping[str, str], url: str
    ) -> None:
        self._response = response
        self.status = status
        self.headers = headers
        self.url = url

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


def _check_redirect(source: str, destination: str) -> None:
    """Allow https anywhere and http only when it is no step down from https."""

    allowed = {"https"} if urlsplit(source).scheme == "https" else {"http", "https"}
    scheme = urlsplit(destination).scheme
    if scheme not in allowed:
        raise DownloadIntegrityError(
            f"refused redirect from {urlsplit(source).scheme} to {scheme or 'an unknown scheme'}"
        )


class _RedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(
        self,
        req: urllib.request.Request,
        fp: IO[bytes],
        code: int,
        msg: str,
        headers: http.client.HTTPMessage,
        newurl: str,
    ) -> urllib.request.Request | None:
        # The base class would otherwise read the whole redirect body, whatever its size.
        fp.close()
        _check_redirect(req.full_url, newurl)
        return super().redirect_request(req, fp, code, msg, headers, newurl)


class UrllibTransport:
    """Standard-library transport; tests can inject a local or in-memory replacement.

    Only HTTP and HTTPS are registered. Redirects may change the host, never leave these
    schemes, and never step down from HTTPS to HTTP.
    """

    def __init__(self) -> None:
        self._opener = urllib.request.OpenerDirector()
        for handler in (
            urllib.request.ProxyHandler(),
            urllib.request.HTTPHandler(),
            urllib.request.HTTPSHandler(),
            urllib.request.HTTPDefaultErrorHandler(),
            urllib.request.HTTPErrorProcessor(),
            _RedirectHandler(),
        ):
            self._opener.add_handler(handler)

    def open(self, request: HttpRequest) -> HttpResponse:
        raw_request = urllib.request.Request(request.url, headers=dict(request.headers))
        response = self._opener.open(raw_request, timeout=request.timeout_seconds)
        if response is None:
            raise DownloadIntegrityError("no handler accepts the request URL")
        status = int(getattr(response, "status", response.getcode()))
        headers = {str(key): str(value) for key, value in response.headers.items()}
        return _UrllibResponse(response, status, headers, response.geturl())


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    attempts: int = 5
    base_delay_seconds: float = 1.0
    maximum_delay_seconds: float = 30.0
    timeout_seconds: float = 90.0
    block_bytes: int = 4 * 1024 * 1024
    maximum_bytes: int = 16 * 1024**3

    def __post_init__(self) -> None:
        if self.attempts <= 0:
            raise ValueError("attempts must be positive")
        if self.base_delay_seconds < 0 or self.maximum_delay_seconds < 0:
            raise ValueError("retry delays cannot be negative")
        if self.timeout_seconds <= 0 or self.block_bytes <= 0:
            raise ValueError("timeout_seconds and block_bytes must be positive")
        if self.maximum_bytes <= 0:
            raise ValueError("maximum_bytes must be positive")

    def delay(self, failed_attempt: int) -> float:
        multiplier = 2.0 ** max(0, failed_attempt - 1)
        return min(self.maximum_delay_seconds, self.base_delay_seconds * multiplier)


@dataclass(frozen=True, slots=True)
class DownloadResult:
    """Facts about one quarantined object.

    ``resumed_from`` is the offset the completing request continued from, 0 for a full
    response. ``final_url`` is the address that served the bytes after redirects, without
    user info, query, and fragment: signed download links carry credentials there.
    ``replaced`` says why an earlier finished file was set aside before this download.
    """

    state: str
    target_key: str
    bytes: int
    sha256: str
    md5: str
    etag: str | None
    attempts: int
    resumed_from: int
    final_url: str | None = None
    replaced: str | None = None

    def to_dict(self) -> dict[str, object]:
        return asdict(self)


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
    parsed_total = None if total == "*" else int(total)
    if parsed_end < parsed_start or (parsed_total is not None and parsed_total <= parsed_end):
        raise DownloadIntegrityError("Content-Range is inconsistent")
    return parsed_start, parsed_end, parsed_total


def _is_chunked(headers: Mapping[str, str]) -> bool:
    return "chunked" in (_header(headers, "Transfer-Encoding") or "").casefold()


def _content_length(headers: Mapping[str, str]) -> int | None:
    value = _header(headers, "Content-Length")
    if value is None or _is_chunked(headers):
        return None
    if _CONTENT_LENGTH.fullmatch(value.strip()) is None:
        raise DownloadIntegrityError("response has a malformed Content-Length")
    return int(value)


def _public_url(url: str) -> str:
    """Return the part of a URL that may be stored; the rest can carry credentials."""

    parts = urlsplit(url)
    return urlunsplit((parts.scheme, parts.netloc.rpartition("@")[2], parts.path, "", ""))


def _url_record(url: str) -> dict[str, object]:
    """Describe a URL so that it can be recognized again without storing it whole."""

    digest = hashlib.sha256(url.encode("utf-8", "surrogatepass")).hexdigest()
    return {"url": _public_url(url), "url_sha256": digest}


def _is_recorded_url(record: Mapping[str, object], url: str) -> bool:
    return record.get("url_sha256") == _url_record(url)["url_sha256"]


def _transport_message(error: Exception, url: str) -> str:
    """Return the error text without credentials of the request URL or a redirect target."""

    text = str(error)
    parts = urlsplit(url)
    for mark, secret in (("?", parts.query), ("#", parts.fragment)):
        # They may contain characters that end a URL in the general pattern below.
        if secret:
            text = text.replace(mark + secret, mark)
    return _URL_CREDENTIALS.sub("", text)


@contextmanager
def local_storage(error: type[Exception]) -> Iterator[None]:
    """Report a failure of the local disk as *error*, naming the file but not its directory."""

    try:
        yield
    except OSError as exc:
        reason = exc.strerror or str(exc) or type(exc).__name__
        named = isinstance(exc.filename, (str, os.PathLike))
        name = f": {Path(exc.filename).name}" if named else ""
        raise error(f"local storage failed: {reason}{name}") from exc


def _part_metadata_path(partial: Path) -> Path:
    return partial.with_name(partial.name + ".meta.json")


def _source_record_path(target: Path) -> Path:
    return target.with_name(target.name + ".source.json")


def _text(record: Mapping[str, object], key: str) -> str | None:
    value = record.get(key)
    return value if isinstance(value, str) and value else None


def set_aside(path: Path) -> Path:
    """Move rejected bytes out of use; equal content always lands in the same file."""

    rejected = path.with_name(f"{path.name}.rejected.{sha256_file(path)[:16]}")
    replace_file(path, rejected)
    return rejected


@dataclass(frozen=True, slots=True)
class _Digests:
    size: int
    sha256: str
    md5: str

    @classmethod
    def of(cls, path: Path) -> _Digests:
        return cls(path.stat().st_size, sha256_file(path), md5_file(path))

    def mismatch(self, artifact: ArtifactDescriptor) -> str | None:
        """Name the declared hash that differs, if any."""

        if artifact.expected_sha256 is not None and self.sha256 != artifact.expected_sha256.lower():
            return "SHA256"
        if artifact.expected_md5 is not None and self.md5 != artifact.expected_md5.lower():
            return "MD5"
        return None


def _declares_hash(artifact: ArtifactDescriptor) -> bool:
    return artifact.expected_sha256 is not None or artifact.expected_md5 is not None


def _target_key(artifact: ArtifactDescriptor) -> str:
    return artifact.remote_path.replace("\\", "/")


def _validate_existing(path: Path, artifact: ArtifactDescriptor) -> DownloadResult | None:
    """Reuse a finished target only when these bytes belong to this artifact.

    A file recorded for another artifact is refused, because it is not ours to move. Any other
    file that cannot be the artifact raises ``_UnusableTarget``.
    """

    if not path.exists():
        return None
    try:
        record = read_json_object(_source_record_path(path))
    except ValueError:
        record = None
    if record is not None and record.get("identity") != artifact.identity:
        raise DownloadIntegrityError("existing target belongs to another artifact")
    digests = _Digests.of(path)
    if artifact.expected_bytes is not None and digests.size != artifact.expected_bytes:
        raise _UnusableTarget("existing target has an unexpected size")
    if (wrong := digests.mismatch(artifact)) is not None:
        raise _UnusableTarget(f"existing target has a wrong {wrong}")
    if record is None:
        if not _declares_hash(artifact):
            raise _UnusableTarget("existing target has no source record and no declared hash")
        record = {}
    elif record.get("sha256") != digests.sha256:
        raise _UnusableTarget("existing target changed after it was downloaded")
    expected_etag = normalize_etag(artifact.expected_etag)
    if not _declares_hash(artifact):
        if not _is_recorded_url(record, artifact.url):
            raise _UnusableTarget("existing target was downloaded from another URL")
        if expected_etag is not None and record.get("etag") != expected_etag:
            raise _UnusableTarget("existing target was downloaded with another ETag")
    return DownloadResult(
        state="already_present",
        target_key=_target_key(artifact),
        bytes=digests.size,
        sha256=digests.sha256,
        md5=digests.md5,
        etag=_text(record, "etag") or expected_etag,
        attempts=0,
        resumed_from=0,
        final_url=_text(record, "final_url"),
    )


class _Partial:
    """A ``.part`` file and the record of which remote object its bytes came from."""

    def __init__(self, target: Path, artifact: ArtifactDescriptor) -> None:
        self.path = target.with_name(target.name + ".part")
        self.metadata_path = _part_metadata_path(self.path)
        self.artifact = artifact
        self.record: dict[str, object] = {}

    @property
    def size(self) -> int:
        return self.path.stat().st_size if self.path.exists() else 0

    @property
    def etag(self) -> str | None:
        return _text(self.record, "etag")

    @property
    def total(self) -> int | None:
        value = self.record.get("total")
        return value if isinstance(value, int) else None

    @property
    def validator(self) -> str | None:
        """Value for ``If-Range``; a weak ETag does not promise identical bytes."""

        if self.etag is not None and self.record.get("etag_weak") is not True:
            return f'"{self.etag}"'
        return _text(self.record, "last_modified")

    def load(self) -> None:
        try:
            record = read_json_object(self.metadata_path)
        except ValueError as exc:
            raise DownloadIntegrityError("partial metadata is unreadable") from exc
        if record is None:
            if self.path.exists():
                raise DownloadIntegrityError("orphan partial lacks identity metadata")
            return
        if record.get("identity") != self.artifact.identity:
            raise DownloadIntegrityError("partial metadata belongs to another artifact")
        self.record = record
        if not _is_recorded_url(record, self.artifact.url):
            self.discard()

    def discard(self) -> None:
        self.path.unlink(missing_ok=True)
        self.metadata_path.unlink(missing_ok=True)
        self.record = {}

    def set_aside(self) -> None:
        if self.path.exists():
            set_aside(self.path)
        self.discard()

    def recover(self) -> _Digests | None:
        """Return digests when an interrupted run already received the whole object."""

        size = self.size
        goal = self.artifact.expected_bytes
        if goal is None:
            goal = self.total
        if size == 0 or goal is None or size < goal:
            return None
        if size > goal:
            self.discard()
            return None
        digests = _Digests.of(self.path)
        expected_etag = normalize_etag(self.artifact.expected_etag)
        if digests.mismatch(self.artifact) or expected_etag not in {None, self.etag}:
            self.set_aside()
            return None
        return digests

    def resume_offset(self) -> int:
        """Return where to continue; bytes that nothing can vouch for are dropped."""

        if self.size and self.validator is None and not _declares_hash(self.artifact):
            self.discard()
        return self.size

    def restart(self, record: dict[str, object]) -> None:
        """Bind an empty part to a new response before any of its bytes are stored."""

        self.discard()
        atomic_write_json(self.metadata_path, record, pretty=True)
        self.record = record
        self.path.touch()

    def append(self, block: bytes) -> None:
        with self.path.open("ab", buffering=0) as stream:
            view = memoryview(block)
            while view:
                view = view[stream.write(view) :]

    def finish(self, target: Path, digests: _Digests) -> None:
        with self.path.open("rb+") as stream:
            os.fsync(stream.fileno())
        # The record exists before the target, so a finished target always has an owner.
        atomic_write_json(
            _source_record_path(target),
            {
                "schema": "neot_quarantine_source/v1",
                "identity": self.artifact.identity,
                **_url_record(self.artifact.url),
                "final_url": self.record.get("final_url"),
                "etag": self.etag,
                "bytes": digests.size,
                "sha256": digests.sha256,
            },
            pretty=True,
        )
        replace_file(self.path, target)
        self.metadata_path.unlink(missing_ok=True)


_RETRYABLE = (
    OSError,
    EOFError,
    TimeoutError,
    urllib.error.URLError,
    http.client.HTTPException,
)
_LOCAL_ERRNOS = {errno.ENOSPC, errno.EDQUOT, errno.EROFS}


def _check_status(status: int, *, ranged: bool) -> None:
    if status in {200, 206}:
        return
    if status in {408, 429} or 500 <= status <= 599:
        raise _RetryableHttpStatus(f"retryable HTTP status {status}")
    if status == 416 and ranged:
        raise _RangeNotSatisfiable
    raise DownloadIntegrityError(f"non-retryable HTTP status {status}")


def _open(client: HttpTransport, request: HttpRequest) -> HttpResponse:
    ranged = "Range" in request.headers
    try:
        return client.open(request)
    except urllib.error.HTTPError as exc:
        if exc.fp is not None:
            exc.close()
        _check_status(exc.code, ranged=ranged)
        raise
    except (ValueError, http.client.InvalidURL) as exc:
        # An address that cannot be parsed or encoded, possibly after a redirect. These errors
        # quote the whole address with its credentials, so neither text nor cause is kept.
        raise DownloadIntegrityError(
            f"request led to an invalid URL ({type(exc).__name__})"
        ) from None


def _check_complete_size(artifact: ArtifactDescriptor, total: int | None, maximum: int) -> None:
    if artifact.expected_bytes is not None and total not in {None, artifact.expected_bytes}:
        raise DownloadIntegrityError(
            f"remote size {total} conflicts with the declared {artifact.expected_bytes} bytes"
        )
    if total is not None and total > maximum:
        raise DownloadIntegrityError(f"remote size {total} exceeds the limit of {maximum} bytes")


def _check_origin(
    artifact: ArtifactDescriptor, final_url: str | None, guard: SealedRangeGuard
) -> None:
    """Apply the sealed ranges to the address that actually served the bytes."""

    if final_url not in {None, artifact.url}:
        guard.ensure_allowed(replace(artifact, url=final_url))


def _receive(
    response: HttpResponse,
    request: HttpRequest,
    part: _Partial,
    guard: SealedRangeGuard,
    policy: RetryPolicy,
) -> int:
    """Store one response and return the offset it continued from.

    Returning means the object is complete by the declared size, by the size the server
    announced, by the end of a chunked body, or by a declared hash that is checked next.
    """

    artifact = part.artifact
    _check_status(response.status, ranged="Range" in request.headers)
    final_url = str(getattr(response, "url", None) or request.url)
    if final_url != request.url:
        _check_redirect(request.url, final_url)
    _check_origin(artifact, final_url, guard)
    raw_etag = _header(response.headers, "ETag")
    etag = normalize_etag(raw_etag)
    expected_etag = normalize_etag(artifact.expected_etag)
    if expected_etag is not None and etag != expected_etag:
        raise DownloadIntegrityError(f"ETag mismatch: {etag!r} != {expected_etag!r}")
    length = _content_length(response.headers)
    last_modified = _header(response.headers, "Last-Modified")
    offset, total, end = 0, length, length
    if response.status == 206:
        offset = part.size
        start, last, total = _parse_content_range(_header(response.headers, "Content-Range"))
        end = last + 1
        if start != offset:
            raise DownloadIntegrityError(f"Content-Range starts at {start}, expected {offset}")
        if length is not None and length != end - start:
            raise DownloadIntegrityError("Content-Length conflicts with Content-Range")
    if offset:
        if part.etag is not None and etag not in {None, part.etag}:
            raise DownloadIntegrityError("remote ETag changed while resuming partial content")
        recorded_modified = _text(part.record, "last_modified")
        if recorded_modified is not None and last_modified not in {None, recorded_modified}:
            raise DownloadIntegrityError("remote object was modified while resuming")
        if None not in {total, part.total} and total != part.total:
            raise DownloadIntegrityError("remote size changed while resuming partial content")
        total = part.total if total is None else total
    _check_complete_size(artifact, total, policy.maximum_bytes)
    goal = artifact.expected_bytes if total is None else total
    if goal is None and not _is_chunked(response.headers) and not _declares_hash(artifact):
        raise DownloadIntegrityError(
            "response states no length and none is declared, so completeness is unknown"
        )
    if not offset:
        with local_storage(DownloadStorageError):
            part.restart(
                {
                    "schema": "neot_download_partial/v2",
                    "identity": artifact.identity,
                    **_url_record(artifact.url),
                    "final_url": _public_url(final_url),
                    "etag": etag,
                    "etag_weak": (raw_etag or "").strip().startswith("W/"),
                    "last_modified": last_modified,
                    "total": goal,
                }
            )
    size = offset
    ceiling = policy.maximum_bytes if goal is None else goal
    # One byte beyond the ceiling is requested so that an oversized body is noticed.
    while block := response.read(min(policy.block_bytes, ceiling - size + 1)):
        size += len(block)
        if size > ceiling:
            with local_storage(DownloadStorageError):
                part.discard()
            raise DownloadIntegrityError(f"oversized body: more than {ceiling} bytes")
        with local_storage(DownloadStorageError):
            part.append(block)
    required = max(end or 0, goal or 0)
    if size < required:
        raise _IncompleteTransfer(f"incomplete body: {size} < {required}")
    return offset


def _transfer(
    part: _Partial,
    client: HttpTransport,
    guard: SealedRangeGuard,
    policy: RetryPolicy,
    user_agent: str,
) -> int:
    with local_storage(DownloadStorageError):
        offset = part.resume_offset()
    headers = {"User-Agent": user_agent, "Accept-Encoding": "identity"}
    if offset:
        headers["Range"] = f"bytes={offset}-"
        if part.validator is not None:
            headers["If-Range"] = part.validator
    request = HttpRequest(part.artifact.url, headers, policy.timeout_seconds)
    with _open(client, request) as response:
        try:
            return _receive(response, request, part, guard, policy)
        except DownloadIntegrityError:
            # Without this the next run would repeat the same refused continuation.
            if offset and response.status == 206:
                with local_storage(DownloadStorageError):
                    part.set_aside()
            raise


def download_to_quarantine(
    artifact: ArtifactDescriptor,
    target: Path,
    *,
    guard: SealedRangeGuard,
    transport: HttpTransport | None = None,
    retry: RetryPolicy | None = None,
    sleeper: Callable[[float], None] = time.sleep,
    receipt_path: Path | None = None,
    user_agent: str = "neot-controlled-acquisition/0.2",
) -> DownloadResult:
    """Download one immutable artifact, retaining a safe partial for byte-range resume.

    A finished target that cannot be the artifact is set aside and downloaded again, once per
    call. Only attempts in a row that store nothing new count towards ``RetryPolicy.attempts``.
    A target must have one writer at a time.
    """

    guard.ensure_allowed(artifact)
    policy = retry or RetryPolicy()
    _check_complete_size(artifact, artifact.expected_bytes, policy.maximum_bytes)
    replaced: str | None = None
    with local_storage(DownloadStorageError):
        target.parent.mkdir(parents=True, exist_ok=True)
        try:
            existing = _validate_existing(target, artifact)
        except _UnusableTarget as exc:
            existing, replaced = None, str(exc)
            set_aside(target)
    if existing is not None:
        _check_origin(artifact, existing.final_url, guard)
        if receipt_path is not None and not receipt_path.exists():
            with local_storage(DownloadStorageError):
                atomic_write_json(receipt_path, existing.to_dict(), pretty=True)
        return existing

    part = _Partial(target, artifact)
    with local_storage(DownloadStorageError):
        part.load()
        digests = part.recover()
    attempt = 0
    resumed_from = part.size if digests is not None else 0
    if digests is None:
        client = transport or UrllibTransport()
        attempt = failures = 1
        furthest = 0
        while True:
            try:
                resumed_from = _transfer(part, client, guard, policy, user_agent)
                break
            except _RangeNotSatisfiable:
                # Not counted: the next request has no Range, so this cannot repeat.
                with local_storage(DownloadStorageError):
                    part.set_aside()
            except _RETRYABLE as exc:
                if isinstance(exc, OSError) and exc.errno in _LOCAL_ERRNOS:
                    with local_storage(DownloadStorageError):
                        raise
                with local_storage(DownloadStorageError):
                    size = part.size
                if size > furthest:
                    # The object is finite, so a transfer that keeps growing also ends.
                    furthest, failures = size, 1
                if failures == policy.attempts:
                    raise DownloadExhausted(
                        f"download failed after {attempt} attempts: {artifact.identity}: "
                        f"{_transport_message(exc, artifact.url)}"
                    ) from exc
                sleeper(policy.delay(failures))
                attempt += 1
                failures += 1
        with local_storage(DownloadStorageError):
            digests = _Digests.of(part.path)
            wrong = digests.mismatch(artifact)
            if wrong is not None:
                part.set_aside()
        if wrong is not None:
            raise DownloadIntegrityError(f"downloaded {wrong} does not match manifest")
    final_url = _text(part.record, "final_url")
    _check_origin(artifact, final_url, guard)
    result = DownloadResult(
        state="downloaded",
        target_key=_target_key(artifact),
        bytes=digests.size,
        sha256=digests.sha256,
        md5=digests.md5,
        etag=part.etag,
        attempts=attempt,
        resumed_from=resumed_from,
        final_url=final_url,
        replaced=replaced,
    )
    with local_storage(DownloadStorageError):
        part.finish(target, digests)
        if receipt_path is not None:
            atomic_write_json(receipt_path, result.to_dict(), pretty=True)
    return result
