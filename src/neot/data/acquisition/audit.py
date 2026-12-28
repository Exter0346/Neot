from __future__ import annotations

import bz2
import io
import lzma
import os
import re
import stat
import struct
import tarfile
import zipfile
import zlib
from collections.abc import Callable
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import BinaryIO, Protocol

from neot.data.acquisition.http import md5_file
from neot.data.path_safety import portable_relative_key
from neot.storage.atomic import sha256_file

_TAR_BLOCK = tarfile.BLOCKSIZE
_COMPRESSED_BLOCK = 64 * 1024
_SNIFF_BYTES = 1024
_MAX_MEMBER_NAME = 1024
# Headers tarfile loads into memory for one member, extended headers included.
_MAX_TAR_HEADER_BYTES = 64 * 1024
_MAX_TAR_GLOBAL_HEADERS = 64
# "xz -9" needs 65 MiB; the stream header chooses the size, so it has to be bounded.
_MAX_XZ_MEMORY = 128 * 1024 * 1024

_TAR_SUFFIXES = {
    ".tar": None,
    ".tar.gz": "gzip",
    ".tgz": "gzip",
    ".tar.bz2": "bzip2",
    ".tbz2": "bzip2",
    ".tbz": "bzip2",
    ".tb2": "bzip2",
    ".tar.xz": "xz",
    ".txz": "xz",
}
_STREAM_SUFFIXES = {".gz": "gzip", ".bz2": "bzip2", ".xz": "xz"}
# Formats that are ZIP files under another name are audited as ZIP files.
_ZIP_SUFFIXES = (
    *(".zip", ".npz", ".whl", ".jar", ".egg", ".epub", ".kmz"),
    *(".xlsx", ".xlsm", ".docx", ".docm", ".pptx", ".pptm", ".ods", ".odt", ".odp"),
)
_UNSUPPORTED_SUFFIX = re.compile(
    r"\.(7z|rar|zst|tzst|lz4|lz|lzma|tlz|lzo|z|taz|br|sz|snappy|cab|arj|lzh|cpio|ar|iso)$"
)
_MAGIC = (
    (b"PK\x03\x04", "zip"),
    (b"PK\x05\x06", "zip"),
    (b"\x1f\x8b", "gzip"),
    (b"BZh", "bzip2"),
    (b"\xfd7zXZ\x00", "xz"),
    (b"PAR1", "parquet"),
    (b"7z\xbc\xaf\x27\x1c", "7z"),
    (b"Rar!\x1a\x07", "rar"),
    (b"\x28\xb5\x2f\xfd", "zstd"),
    (b"\x04\x22\x4d\x18", "lz4"),
)
_HTML = (b"<!doctype html", b"<html", b"<head", b"<body", b"<script")
_XML = (b"<?xml", b"<!doctype", b"<!--")
_MARKUP_SUFFIXES = (".html", ".htm", ".xhtml", ".xml", ".svg")
# These may start like XML but are not web pages. Markdown allows an XML comment.
_XML_SUFFIXES = (
    *(".xsd", ".xsl", ".xslt", ".xbrl", ".kml", ".gml", ".gpx", ".rss", ".atom", ".rdf", ".wsdl"),
    *(".md", ".markdown"),
)
_SUFFIX = re.compile(r"\.[a-z0-9._-]*[a-z0-9]")

_ZIP_LOCAL_HEADER = b"PK\x03\x04"
_ZIP_DESCRIPTOR = b"PK\x07\x08"
_ZIP_END = b"PK\x05\x06"
_ZIP_LOCAL_HEADER_BYTES = 30
_ZIP_END_BYTES = 22


@dataclass(frozen=True, slots=True)
class AuditPolicy:
    """Limits checked while an archive is being read, and file types to accept.

    ``max_uncompressed_bytes`` is the real protection. It and ``max_expansion_ratio`` count
    every decompressed byte, including tar headers and padding. The ratio only stops a bomb
    earlier, and only after ``ratio_exempt_bytes`` were decompressed: rows of a halted symbol
    repeat, and bzip2 and xz then reach ratios of several thousand in a harmless file.

    ``extra_zip_suffixes`` names more formats to audit as ZIP files, and
    ``extra_markup_suffixes`` more formats that may contain HTML or XML.
    """

    max_members: int = 100_000
    max_uncompressed_bytes: int = 64 * 1024**3
    max_expansion_ratio: float = 1000.0
    sample_bytes: int = 64 * 1024
    stream_block_bytes: int = 4 * 1024 * 1024
    ratio_exempt_bytes: int = 64 * 1024 * 1024
    extra_zip_suffixes: tuple[str, ...] = ()
    extra_markup_suffixes: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if self.max_members <= 0 or self.max_uncompressed_bytes <= 0:
            raise ValueError("archive limits must be positive")
        if self.max_expansion_ratio <= 0 or self.sample_bytes < 0 or self.stream_block_bytes <= 0:
            raise ValueError("audit limits are invalid")
        if self.ratio_exempt_bytes < 0:
            raise ValueError("ratio_exempt_bytes cannot be negative")
        for suffix in (*self.extra_zip_suffixes, *self.extra_markup_suffixes):
            if _SUFFIX.fullmatch(suffix) is None:
                raise ValueError(f"suffix must be lower case and start with a dot: {suffix!r}")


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


class _Rejected(Exception):
    """Carries the audit error code of the first violation found in an archive."""


class _Scan:
    """Running totals of one archive; reading stops as soon as a limit is crossed."""

    def __init__(self, path: Path, policy: AuditPolicy) -> None:
        self.policy = policy
        self.members = 0
        self.payload_bytes = 0
        self.sample = b""
        self._decompressed = 0
        self._ratio_limit = max(
            policy.max_expansion_ratio * max(1, path.stat().st_size), policy.ratio_exempt_bytes
        )
        self._names: set[str] = set()

    def require(self, size: int) -> None:
        """Refuse before reading when ``size`` more bytes would cross a limit."""

        total = self._decompressed + size
        if total > self.policy.max_uncompressed_bytes:
            raise _Rejected("uncompressed_size_limit_exceeded")
        if total > self._ratio_limit:
            raise _Rejected("archive_expansion_ratio_exceeded")

    def charge(self, block: bytes) -> bytes:
        self.require(len(block))
        self._decompressed += len(block)
        return block

    def payload(self, block: bytes) -> None:
        if not self.payload_bytes:
            self.sample = block[: self.policy.sample_bytes]
        self.payload_bytes += len(block)

    def member(self, name: str, *, is_directory: bool) -> None:
        self.members += 1
        if self.members > self.policy.max_members:
            raise _Rejected("too_many_archive_members")
        while name.startswith("./"):
            name = name[2:]
        if is_directory:
            name = name.removesuffix("/")
            if name in {"", "."}:
                return
        try:
            key = portable_relative_key(name)
        except ValueError as exc:
            raise _Rejected("unsafe_archive_member_path") from exc
        if len(key) > _MAX_MEMBER_NAME:
            raise _Rejected("unsafe_archive_member_path")
        # Names that differ only in case are one file on Windows and macOS.
        alias = key.casefold()
        if alias in self._names:
            raise _Rejected("duplicate_archive_member")
        self._names.add(alias)


def _header(sample: bytes) -> str | None:
    if not sample:
        return None
    return sample.splitlines()[0][:500].decode("utf-8", "replace")


def _is_tar_header(block: bytes) -> bool:
    """Recognize old tar headers, which have a checksum but no signature."""

    try:
        tarfile.TarInfo.frombuf(block, "utf-8", "surrogateescape")
    except tarfile.TarError:
        return False
    return True


def _content_kind(sample: bytes) -> str | None:
    """Recognize containers and markup; plain data has no signature and returns None."""

    for magic, kind in _MAGIC:
        if sample.startswith(magic):
            return kind
    if sample[257:262] == b"ustar" or _is_tar_header(sample[:_TAR_BLOCK]):
        return "tar"
    text = sample.removeprefix(b"\xef\xbb\xbf").lstrip().lower()
    if text.startswith(_HTML):
        return "html"
    return "xml" if text.startswith(_XML) else None


def _check_plain(name: str, sample: bytes, policy: AuditPolicy) -> None:
    """Refuse a data file that is really an archive or a web page."""

    markup = (*_MARKUP_SUFFIXES, *policy.extra_markup_suffixes)
    accepted: dict[str | None, tuple[str, ...]] = {
        None: ("",),
        "parquet": (".parquet",),
        "html": markup,
        "xml": (*markup, *_XML_SUFFIXES),
    }
    if not name.endswith(accepted.get(_content_kind(sample), ())):
        raise _Rejected("content_type_mismatch")


class _Decoder(Protocol):
    @property
    def eof(self) -> bool: ...

    @property
    def needs_input(self) -> bool: ...

    @property
    def unused_data(self) -> bytes: ...

    def decompress(self, data: bytes, max_length: int, /) -> bytes: ...


class _GzipDecoder:
    """One gzip member; zlib verifies its CRC32 and size trailer before ``eof`` is set."""

    def __init__(self) -> None:
        self._inner = zlib.decompressobj(wbits=31)

    @property
    def eof(self) -> bool:
        return self._inner.eof

    @property
    def needs_input(self) -> bool:
        return not self._inner.unconsumed_tail

    @property
    def unused_data(self) -> bytes:
        return self._inner.unused_data

    def decompress(self, data: bytes, max_length: int, /) -> bytes:
        return self._inner.decompress(self._inner.unconsumed_tail + data, max_length)


class _XzDecoder:
    """One xz stream with bounded memory; streams without an integrity check are refused."""

    def __init__(self) -> None:
        self._inner = lzma.LZMADecompressor(format=lzma.FORMAT_XZ, memlimit=_MAX_XZ_MEMORY)

    @property
    def eof(self) -> bool:
        return self._inner.eof

    @property
    def needs_input(self) -> bool:
        return self._inner.needs_input

    @property
    def unused_data(self) -> bytes:
        return self._inner.unused_data

    def decompress(self, data: bytes, max_length: int, /) -> bytes:
        block = self._inner.decompress(data, max_length)
        if self._inner.check == lzma.CHECK_NONE:
            raise _Rejected("xz_integrity_check_missing")
        return block


_DECODERS: dict[str, Callable[[], _Decoder]] = {
    "gzip": _GzipDecoder,
    "bzip2": bz2.BZ2Decompressor,
    "xz": _XzDecoder,
}


class _DecompressedReader:
    """Bounded reads over concatenated compressed streams.

    ``read`` returns ``b""`` only after the last stream ended with a verified trailer.
    Truncation raises EOFError and trailing data that is not zero padding is decoded as
    another stream, so it fails as well.
    """

    def __init__(self, source: BinaryIO, kind: str) -> None:
        self._source = source
        self._new_decoder = _DECODERS[kind]
        self._decoder: _Decoder | None = self._new_decoder()
        self._pending = b""

    def _compressed(self) -> bytes:
        data = self._pending or self._source.read(_COMPRESSED_BLOCK)
        self._pending = b""
        return data

    def read(self, size: int) -> bytes:
        while True:
            if self._decoder is None:
                data = self._compressed()
                if not data:
                    return b""
                self._pending = data.lstrip(b"\x00")
                if not self._pending:
                    continue
                self._decoder = self._new_decoder()
            data = b""
            if self._decoder.needs_input:
                data = self._compressed()
                if not data:
                    raise EOFError("compressed stream is truncated")
            block = self._decoder.decompress(data, size)
            if self._decoder.eof:
                self._pending = self._decoder.unused_data
                self._decoder = None
            if block:
                return block


class _TarArchive(tarfile.TarFile):
    members: list[tarfile.TarInfo]


class _TarStream(io.RawIOBase):
    """Forward-only file object for ``tarfile`` that charges every byte it hands out.

    ``read`` serves headers and refuses a request above the per-member header allowance
    before anything is decompressed for it. Member data is read with ``data``.
    """

    def __init__(self, read_block: Callable[[int], bytes], scan: _Scan) -> None:
        super().__init__()
        self._read_block = read_block
        self._scan = scan
        self._position = 0
        self._header_allowance = _MAX_TAR_HEADER_BYTES
        self.last_header = b""

    def begin_member(self) -> None:
        self._header_allowance = _MAX_TAR_HEADER_BYTES

    def data(self, size: int) -> bytes:
        block = self._scan.charge(self._read_block(min(size, self._scan.policy.stream_block_bytes)))
        self._position += len(block)
        return block

    def read(self, size: int = -1, /) -> bytes:
        if size < 0 or size > self._header_allowance:
            raise _Rejected("tar_header_limit_exceeded")
        self._header_allowance -= size
        parts: list[bytes] = []
        while size > 0 and (block := self.data(size)):
            parts.append(block)
            size -= len(block)
        self.last_header = b"".join(parts)
        return self.last_header

    def tell(self) -> int:
        return self._position

    def seek(self, position: int, whence: int = os.SEEK_SET, /) -> int:
        if whence != os.SEEK_SET or position < self._position:
            raise _Rejected("tar_read_error")
        while self._position < position and self.data(position - self._position):
            pass
        return self._position


def _scan_tar(read_block: Callable[[int], bytes], scan: _Scan) -> None:
    stream = _TarStream(read_block, scan)
    with _TarArchive.open(fileobj=stream, mode="r:") as archive:
        while (member := archive.next()) is not None:
            if not (member.isdir() or (member.isreg() and not member.issparse())):
                raise _Rejected("archive_link_or_device_member")
            if member.size < 0 or len(archive.pax_headers) > _MAX_TAR_GLOBAL_HEADERS:
                raise _Rejected("tar_read_error")
            scan.member(member.name, is_directory=member.isdir())
            if member.isreg():
                scan.require(member.size)
                remaining = member.size
                while remaining:
                    block = stream.data(remaining)
                    if not block:
                        raise _Rejected("tar_declared_size_mismatch")
                    scan.payload(block)
                    remaining -= len(block)
            # tarfile keeps every parsed member; none is needed again.
            archive.members.clear()
            stream.begin_member()
        # tarfile also stops, without an error, at a corrupt header or at a missing one.
        ended_on_marker = (
            stream.last_header == bytes(_TAR_BLOCK) and stream.tell() == archive.offset + _TAR_BLOCK
        )
    stream.begin_member()
    if not ended_on_marker or stream.read(_TAR_BLOCK) != bytes(_TAR_BLOCK):
        raise _Rejected("tar_end_marker_missing")
    while block := stream.data(scan.policy.stream_block_bytes):
        if block.count(0) != len(block):
            raise _Rejected("tar_trailing_data")


def _audit_tar(path: Path, scan: _Scan, compression: str | None) -> None:
    with path.open("rb") as source:
        _scan_tar(
            source.read if compression is None else _DecompressedReader(source, compression).read,
            scan,
        )


def _audit_stream(path: Path, scan: _Scan, compression: str) -> None:
    scan.members = 1
    with path.open("rb") as source:
        reader = _DecompressedReader(source, compression)
        head = b""
        while block := scan.charge(reader.read(scan.policy.stream_block_bytes)):
            head += block[: _SNIFF_BYTES - len(head)]
            scan.payload(block)
    # The suffix promises one compressed file; a container inside would go unaudited.
    _check_plain(path.name.lower().rpartition(".")[0], head, scan.policy)


class _ZipSource(io.BufferedReader):
    """Bounds a single read, because zipfile loads the whole central directory in one."""

    def __init__(self, path: Path, largest_read: int) -> None:
        super().__init__(io.FileIO(path))
        self.largest_read = largest_read
        self._size = path.stat().st_size

    def read(self, size: int | None = -1, /) -> bytes:
        wanted = self._size - self.tell() if size is None or size < 0 else size
        if wanted > self.largest_read:
            raise _Rejected("too_many_archive_members")
        return super().read(size)


def _check_zip_end(source: BinaryIO) -> None:
    """Require the end record, with the comment it declares, to finish the file."""

    size = source.seek(0, os.SEEK_END)
    source.seek(max(0, size - _ZIP_END_BYTES - (1 << 16)))
    tail = source.read()
    # zipfile picks the record in the same two steps, and ignores what follows it.
    at = len(tail) - _ZIP_END_BYTES
    if not (tail.startswith(_ZIP_END, at) and tail.endswith(b"\x00\x00")):
        at = tail.rfind(_ZIP_END)
    record = tail[at:]
    if len(record) < _ZIP_END_BYTES or (
        len(record) != _ZIP_END_BYTES + int.from_bytes(record[20:22], "little")
    ):
        raise _Rejected("zip_trailing_data")


def _is_zip_descriptor(member: zipfile.ZipInfo, data: bytes) -> bool:
    """Recognize the sizes that a streaming writer puts behind the member data."""

    fields = (member.CRC, member.compress_size, member.file_size)
    layouts = ("<LLL", "<LQQ") if max(fields) <= 0xFFFFFFFF else ("<LQQ",)
    return bool(member.flag_bits & 0x8) and data.removeprefix(_ZIP_DESCRIPTOR) in {
        struct.pack(layout, *fields) for layout in layouts
    }


def _check_zip_layout(
    source: BinaryIO, members: list[zipfile.ZipInfo], directory_offset: int
) -> None:
    """Require the listed members to fill the file from its start to the central directory.

    Bytes between them, such as a member that the directory does not list, would be extracted
    by some tools and never audited here.
    """

    ordered = sorted(members, key=lambda member: member.header_offset)
    offsets = [*(member.header_offset for member in ordered), directory_offset]
    if offsets[0] != 0:
        raise _Rejected("zip_unlisted_data")
    for member, following in zip(ordered, offsets[1:], strict=True):
        source.seek(member.header_offset)
        header = source.read(_ZIP_LOCAL_HEADER_BYTES)
        if len(header) != _ZIP_LOCAL_HEADER_BYTES or not header.startswith(_ZIP_LOCAL_HEADER):
            raise _Rejected("invalid_zip")
        name_bytes, extra_bytes = struct.unpack_from("<2H", header, 26)
        end = source.tell() + name_bytes + extra_bytes + member.compress_size
        gap = following - end
        if gap and not 0 < gap <= 24:
            raise _Rejected("zip_unlisted_data")
        source.seek(end)
        if gap and not _is_zip_descriptor(member, source.read(gap)):
            raise _Rejected("zip_unlisted_data")


def _audit_zip(path: Path, scan: _Scan) -> None:
    block_bytes = scan.policy.stream_block_bytes
    with _ZipSource(path, 1024 * 1024 + 128 * scan.policy.max_members) as source:
        try:
            archive = zipfile.ZipFile(source)
        except zipfile.BadZipFile as exc:
            raise _Rejected("invalid_zip") from exc
        with archive:
            members = archive.infolist()
            for member in members:
                scan.member(member.orig_filename, is_directory=member.is_dir())
                # Newer Python versions take the name from an extra field when there is one.
                if member.filename.replace("\\", "/") != member.orig_filename.replace("\\", "/"):
                    raise _Rejected("unsafe_archive_member_path")
                # Bits 0, 6 and 13: encrypted, strong encryption, masked headers.
                if member.flag_bits & 0x2041:
                    raise _Rejected("encrypted_archive_member")
                kind = stat.S_IFMT((member.external_attr >> 16) & 0xFFFF)
                if kind not in {0, stat.S_IFREG, stat.S_IFDIR}:
                    raise _Rejected("archive_link_member")
                # zipfile decompresses the other methods without an output bound.
                if member.compress_type not in {zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED}:
                    raise _Rejected("unsupported_zip_compression")
            _check_zip_end(source)
            _check_zip_layout(source, members, archive.start_dir)
            source.largest_read = max(block_bytes, _COMPRESSED_BLOCK)
            scan.require(sum(member.file_size for member in members))
            for member in members:
                received = 0
                with archive.open(member) as stream:
                    while block := scan.charge(stream.read(block_bytes)):
                        received += len(block)
                        scan.payload(block)
                if received != member.file_size:
                    raise _Rejected("zip_declared_size_mismatch")


def _audit_parquet_magic(path: Path) -> None:
    if path.stat().st_size < 8:
        raise _Rejected("invalid_parquet_magic")
    with path.open("rb") as stream:
        head = stream.read(4)
        stream.seek(-4, os.SEEK_END)
        tail = stream.read(4)
    if not head == tail == b"PAR1":
        raise _Rejected("invalid_parquet_magic")


_FORMAT_WARNINGS = {
    "parquet": ("parquet_semantic_validation_not_performed",),
    "plain": ("archive_validation_not_applicable",),
}


def _expected_format(name: str, policy: AuditPolicy) -> tuple[str, str | None]:
    """Return the format and tar compression that a lower-case file name promises."""

    for suffix, compression in _TAR_SUFFIXES.items():
        if name.endswith(suffix):
            return "tar", compression
    if name.endswith((*_ZIP_SUFFIXES, *policy.extra_zip_suffixes)):
        return "zip", None
    for suffix, compression in _STREAM_SUFFIXES.items():
        if name.endswith(suffix):
            return compression, None
    if name.endswith(".parquet"):
        return "parquet", None
    return ("unsupported" if _UNSUPPORTED_SUFFIX.search(name) else "plain"), None


def _audit_structure(path: Path, archive_format: str, compression: str | None, scan: _Scan) -> None:
    with path.open("rb") as stream:
        sample = stream.read(_SNIFF_BYTES)
    if archive_format == "unsupported":
        raise _Rejected("unsupported_archive_type")
    if archive_format == "plain":
        _check_plain(path.name.lower(), sample, scan.policy)
        return
    if archive_format == "parquet":
        _audit_parquet_magic(path)
        return
    outer = compression or archive_format
    # A damaged tar header is not recognized; the tar reader then reports the reason.
    if _content_kind(sample) not in ({"tar", None} if outer == "tar" else {outer}):
        raise _Rejected("invalid_zip" if outer == "zip" else "content_type_mismatch")
    if archive_format == "zip":
        _audit_zip(path, scan)
    elif archive_format == "tar":
        _audit_tar(path, scan, compression)
    else:
        _audit_stream(path, scan, archive_format)
    if not scan.members or (archive_format in _DECODERS and not scan.payload_bytes):
        raise _Rejected("empty_archive")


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
    if expected_bytes is not None and size != expected_bytes:
        errors.append("size_mismatch")
    if expected_sha256 is not None and sha256 != expected_sha256.lower():
        errors.append("sha256_mismatch")
    if expected_md5 is not None and md5 != expected_md5.lower():
        errors.append("md5_mismatch")

    archive_format, compression = _expected_format(path.name.lower(), effective_policy)
    scan = _Scan(path, effective_policy)
    try:
        _audit_structure(path, archive_format, compression, scan)
    except _Rejected as exc:
        errors.append(str(exc))
    except zipfile.BadZipFile as exc:
        errors.append("zip_crc_failure" if "CRC" in str(exc) else "zip_read_error")
    except Exception:
        # The archive modules raise many unrelated types on hostile input (zlib.error,
        # LZMAError, struct.error, ValueError, RecursionError). None of them may pass.
        errors.append(f"{archive_format}_read_error")
    unique_errors = tuple(sorted(set(errors)))
    return AuditResult(
        status="PASS" if not unique_errors else "FAIL",
        format=archive_format,
        bytes=size,
        sha256=sha256,
        md5=md5,
        errors=unique_errors,
        warnings=_FORMAT_WARNINGS.get(archive_format, ()),
        members=scan.members,
        uncompressed_bytes=scan.payload_bytes,
        sample_header=_header(scan.sample),
    )
