from __future__ import annotations

import bz2
import gzip
import io
import lzma
import random
import struct
import tarfile
import tracemalloc
import zipfile
import zlib
from collections.abc import Callable
from pathlib import Path

import pytest

from neot.data.acquisition import audit as acquisition_audit
from neot.data.acquisition.audit import AuditPolicy, AuditResult, audit_artifact

COMPRESSORS: dict[str, Callable[[bytes], bytes]] = {
    ".tar": bytes,
    ".tar.gz": gzip.compress,
    ".tgz": gzip.compress,
    ".tar.bz2": bz2.compress,
    ".tbz2": bz2.compress,
    ".tar.xz": lzma.compress,
    ".txz": lzma.compress,
}
CSV = "".join(f"{i},{random.Random(i).random()}\n" for i in range(3000)).encode()


def tar_member(name: str, payload: bytes = b"x", **fields: object) -> tuple[tarfile.TarInfo, bytes]:
    info = tarfile.TarInfo(name)
    info.size = len(payload)
    for field, value in fields.items():
        setattr(info, field, value)
    return info, payload


def tar_bytes(*members: tuple[tarfile.TarInfo, bytes]) -> bytes:
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w", format=tarfile.PAX_FORMAT) as archive:
        for info, payload in members:
            archive.addfile(info, io.BytesIO(payload) if info.size else None)
    return buffer.getvalue()


def zip_bytes(*members: tuple[str, bytes], method: int = zipfile.ZIP_STORED) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        for name, payload in members:
            info = zipfile.ZipInfo("placeholder")
            info.filename = name
            info.compress_type = method
            archive.writestr(info, payload)
    return buffer.getvalue()


def with_checksum(header: bytearray) -> bytes:
    header[148:156] = b" " * 8
    header[148:156] = f"{sum(header):06o}\0 ".encode()
    return bytes(header)


def audit_bytes(
    directory: Path, name: str, content: bytes, policy: AuditPolicy | None = None
) -> AuditResult:
    path = directory / name
    path.write_bytes(content)
    return audit_artifact(path, policy=policy)


@pytest.mark.parametrize("suffix", COMPRESSORS)
def test_tar_family_is_audited_as_an_archive(tmp_path: Path, suffix: str) -> None:
    compress = COMPRESSORS[suffix]
    good = tar_bytes(tar_member("./data", b"", type=tarfile.DIRTYPE), tar_member("data/a.csv", CSV))
    passed = audit_bytes(tmp_path, f"good{suffix}", compress(good))
    assert (passed.status, passed.format, passed.members) == ("PASS", "tar", 2)
    assert (passed.uncompressed_bytes, passed.sample_header) == (len(CSV), "0,0.8444218515250481")

    traversal = tar_bytes(tar_member("../../evil"))
    failed = audit_bytes(tmp_path, f"traversal{suffix}", compress(traversal))
    assert failed.errors == ("unsafe_archive_member_path",)

    for kind in (tarfile.SYMTYPE, tarfile.LNKTYPE, tarfile.FIFOTYPE, tarfile.CHRTYPE):
        special = tar_bytes(tar_member("link", b"", type=kind, linkname="/etc/passwd"))
        failed = audit_bytes(tmp_path, f"special{suffix}", compress(special))
        assert failed.errors == ("archive_link_or_device_member",)


@pytest.mark.parametrize("suffix", [".tar.gz", ".tar.bz2", ".tar.xz"])
def test_damaged_compressed_tar_fails(tmp_path: Path, suffix: str) -> None:
    good = COMPRESSORS[suffix](tar_bytes(tar_member("a.csv", CSV)))
    generator = random.Random(1)
    for _ in range(40):
        damaged = bytearray(good)
        # A gzip stream starts with fields such as a timestamp that no checksum covers.
        damaged[generator.randrange(12, len(good))] ^= 1 << generator.randrange(8)
        assert not audit_bytes(tmp_path, f"flipped{suffix}", bytes(damaged)).passed
    for missing in (1, 4, 8, 9, len(good) // 2):
        assert not audit_bytes(tmp_path, f"cut{suffix}", good[:-missing]).passed


@pytest.mark.parametrize("position", [-8, -1])
def test_gzip_trailer_is_verified_behind_the_last_tar_member(tmp_path: Path, position: int) -> None:
    damaged = bytearray(gzip.compress(tar_bytes(tar_member("a.csv", CSV))))
    damaged[position] ^= 0x01
    assert audit_bytes(tmp_path, "crc.tar.gz", bytes(damaged)).errors == ("tar_read_error",)


def test_tar_without_a_clean_end_fails(tmp_path: Path) -> None:
    raw = tar_bytes(*(tar_member(name, b"x" * 600) for name in ("a.csv", "b.csv", "c.csv")))
    member_size = 512 + 1024
    missing_end = ("tar_end_marker_missing",)
    at_boundary = audit_bytes(tmp_path, "boundary.tar", raw[:member_size])
    assert (at_boundary.members, at_boundary.errors) == (1, missing_end)
    one_zero_block = raw[: 3 * member_size + 512]
    assert audit_bytes(tmp_path, "one-block.tar", one_zero_block).errors == missing_end
    in_header = raw[: member_size + 100]
    assert audit_bytes(tmp_path, "in-header.tar", in_header).errors == missing_end

    corrupt_header = bytearray(raw)
    corrupt_header[member_size] ^= 0xFF
    assert audit_bytes(tmp_path, "header.tar", bytes(corrupt_header)).errors == missing_end

    concatenated = raw + tar_bytes(tar_member("hidden.csv"))
    assert audit_bytes(tmp_path, "two.tar", concatenated).errors == ("tar_trailing_data",)


def test_tar_member_shorter_than_its_header_says_fails(tmp_path: Path) -> None:
    info, _ = tar_member("a.csv", b"x" * 4000)
    content = info.tobuf() + b"x" * 1000
    assert audit_bytes(tmp_path, "short.tar", content).errors == ("tar_declared_size_mismatch",)


def test_tar_header_tricks_become_fail_results(tmp_path: Path) -> None:
    header = bytearray(tar_member("a.csv", b"")[0].tobuf(tarfile.GNU_FORMAT))
    header[124:136] = b"\xff" * 11 + b"\x00"
    negative = with_checksum(header) + bytes(1024)
    assert audit_bytes(tmp_path, "negative.tar", negative).errors == ("tar_read_error",)

    extended = tar_member("x", b"", type=tarfile.XHDTYPE)[0].tobuf(tarfile.USTAR_FORMAT)
    chained = extended * 5000 + bytes(1024)
    assert audit_bytes(tmp_path, "chain.tar", chained).errors == ("tar_header_limit_exceeded",)

    keys = {f"key{index}": "value" for index in range(100)}
    crowded = tarfile.TarInfo.create_pax_global_header(keys) + tar_bytes(tar_member("a.csv"))
    assert audit_bytes(tmp_path, "globals.tar", crowded).errors == ("tar_read_error",)

    records = {"GNU.sparse.map": "0,5", "GNU.sparse.size": "9"}
    sparse = tar_bytes(tar_member("a.csv", b"x" * 10, pax_headers=records))
    assert audit_bytes(tmp_path, "sparse.tar", sparse).errors == ("archive_link_or_device_member",)


class CountingDecoder(acquisition_audit._GzipDecoder):
    produced = 0

    def decompress(self, data: bytes, max_length: int, /) -> bytes:
        block = super().decompress(data, max_length)
        CountingDecoder.produced += len(block)
        return block


@pytest.fixture
def decoded(monkeypatch: pytest.MonkeyPatch) -> type[CountingDecoder]:
    CountingDecoder.produced = 0
    monkeypatch.setitem(acquisition_audit._DECODERS, "gzip", CountingDecoder)
    return CountingDecoder


@pytest.mark.parametrize("kind", [tarfile.XHDTYPE, tarfile.XGLTYPE, tarfile.GNUTYPE_LONGNAME])
def test_oversized_extended_header_is_refused_before_it_is_read(
    tmp_path: Path, decoded: type[CountingDecoder], kind: bytes
) -> None:
    size = 50 * 1024 * 1024
    header = tar_member("x", b"", type=kind, size=size)[0].tobuf(tarfile.USTAR_FORMAT)
    path = tmp_path / "header.tar.gz"
    path.write_bytes(gzip.compress(header + bytes(size) + tar_bytes(tar_member("a.csv"))))
    tracemalloc.start()
    try:
        # Neither the size cap nor this ratio stops the header, only its own limit does.
        result = audit_artifact(path, policy=AuditPolicy(max_expansion_ratio=5000))
        peak = tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()
    assert result.errors == ("tar_header_limit_exceeded",)
    assert decoded.produced == tarfile.BLOCKSIZE
    assert peak < size // 4


@pytest.mark.parametrize("name", ["bomb.csv.gz", "bomb.tar.gz"])
def test_decompression_stops_at_the_first_crossed_limit(
    tmp_path: Path, decoded: type[CountingDecoder], name: str
) -> None:
    megabyte = 1024 * 1024
    block = 64 * 1024
    payload = bytes(20 * megabyte)
    path = tmp_path / name
    path.write_bytes(
        gzip.compress(tar_bytes(tar_member("a.csv", payload)) if ".tar" in name else payload)
    )
    result = audit_artifact(
        path, policy=AuditPolicy(max_uncompressed_bytes=megabyte, stream_block_bytes=block)
    )
    assert result.errors == ("uncompressed_size_limit_exceeded",)
    assert 0 < decoded.produced <= megabyte + block

    decoded.produced = 0
    strict = AuditPolicy(
        max_expansion_ratio=200, ratio_exempt_bytes=2 * megabyte, stream_block_bytes=block
    )
    result = audit_artifact(path, policy=strict)
    assert result.errors == ("archive_expansion_ratio_exceeded",)
    assert 0 < decoded.produced <= 200 * path.stat().st_size + block


def test_ratio_limit_starts_after_the_exempt_size(tmp_path: Path) -> None:
    path = tmp_path / "zeros.csv.gz"
    path.write_bytes(gzip.compress(bytes(100_000)))
    for exempt, passed in ((100_000, True), (99_999, False)):
        policy = AuditPolicy(max_expansion_ratio=2, ratio_exempt_bytes=exempt)
        assert audit_artifact(path, policy=policy).passed is passed
    # By default a small file may expand by any ratio, and a large one may not.
    monster = bz2.compress(bytes(70 * 1024 * 1024))
    result = audit_bytes(tmp_path, "zeros.csv.bz2", monster)
    assert result.errors == ("archive_expansion_ratio_exceeded",)
    assert result.uncompressed_bytes <= 64 * 1024 * 1024


def test_member_limit_stops_the_scan(tmp_path: Path, decoded: type[CountingDecoder]) -> None:
    content = tar_bytes(*(tar_member(f"{index}.csv") for index in range(2000)))
    path = tmp_path / "many.tar.gz"
    path.write_bytes(gzip.compress(content))
    result = audit_artifact(path, policy=AuditPolicy(max_members=3))
    assert (result.members, result.errors) == (4, ("too_many_archive_members",))
    assert 0 < decoded.produced < len(content) // 100


def test_xz_needs_an_integrity_check_and_bounded_memory(tmp_path: Path) -> None:
    unchecked = lzma.compress(b"ts,price\n", check=lzma.CHECK_NONE)
    result = audit_bytes(tmp_path, "unchecked.csv.xz", unchecked)
    assert result.errors == ("xz_integrity_check_missing",)

    # Declare a 4 GiB dictionary in the block header that follows the 12-byte stream header.
    greedy = bytearray(lzma.compress(b"ts,price\n"))
    checksum_at = 12 + (greedy[12] + 1) * 4 - 4
    assert greedy[14:16] == b"\x21\x01"
    greedy[16] = 40
    greedy[checksum_at : checksum_at + 4] = struct.pack("<I", zlib.crc32(greedy[12:checksum_at]))
    assert audit_bytes(tmp_path, "greedy.csv.xz", bytes(greedy)).errors == ("xz_read_error",)


@pytest.mark.parametrize(
    ("suffix", "compress", "name"),
    [
        (".gz", gzip.compress, "gzip"),
        (".bz2", bz2.compress, "bzip2"),
        (".xz", lzma.compress, "xz"),
    ],
)
def test_single_compressed_files(
    tmp_path: Path, suffix: str, compress: Callable[[bytes], bytes], name: str
) -> None:
    good = compress(CSV)
    passed = audit_bytes(tmp_path, f"a.csv{suffix}", good)
    assert (passed.status, passed.format, passed.uncompressed_bytes) == ("PASS", name, len(CSV))
    two_streams = audit_bytes(tmp_path, f"b.csv{suffix}", good + compress(CSV) + bytes(8))
    assert (two_streams.status, two_streams.uncompressed_bytes) == ("PASS", 2 * len(CSV))

    for damaged in (good + b"trailing garbage", good[:-3], good[: len(good) // 2]):
        failed = audit_bytes(tmp_path, f"c.csv{suffix}", damaged)
        assert failed.errors == (f"{name}_read_error",)
    assert audit_bytes(tmp_path, f"d.csv{suffix}", compress(b"")).errors == ("empty_archive",)

    nested = compress(tar_bytes(tar_member("../../evil")))
    assert audit_bytes(tmp_path, f"nested{suffix}", nested).errors == ("content_type_mismatch",)


@pytest.mark.parametrize(
    "name",
    [
        "C:/Windows/evil.txt",
        "C:evil.txt",
        "file.txt:ads",
        "NUL.txt",
        "dir/com1",
        "trailing.",
        "trailing /x",
        "a/./b.txt",
        "a//b.txt",
        "/absolute",
        "..\\up.txt",
        "\\\\server\\share\\x",
        "n" * 2000,
    ],
)
def test_unsafe_member_names_fail_on_every_platform(tmp_path: Path, name: str) -> None:
    expected = ("unsafe_archive_member_path",)
    assert audit_bytes(tmp_path, "names.zip", zip_bytes((name, b"1"))).errors == expected
    archive = tar_bytes(tar_member("ok.csv"), tar_member(name))
    assert audit_bytes(tmp_path, "names.tar", archive).errors == expected


@pytest.mark.parametrize(
    ("first", "second"),
    [("A.csv", "a.csv"), ("./a.csv", "a.csv"), ("d/x.csv", "d\\x.csv")],
)
def test_names_that_become_one_file_are_duplicates(tmp_path: Path, first: str, second: str) -> None:
    expected = ("duplicate_archive_member",)
    zipped = zip_bytes((first, b"1"), (second, b"2"))
    assert audit_bytes(tmp_path, "pair.zip", zipped).errors == expected
    tarred = tar_bytes(tar_member(first), tar_member(second))
    assert audit_bytes(tmp_path, "pair.tar", tarred).errors == expected


def test_every_zip_member_is_checked_against_its_crc(tmp_path: Path) -> None:
    raw = bytearray(zip_bytes(("first.csv", b"first-payload"), ("second.csv", b"second-payload")))
    raw[raw.find(b"second-payload")] ^= 0x01
    assert audit_bytes(tmp_path, "crc.zip", bytes(raw)).errors == ("zip_crc_failure",)

    deflated = bytearray(zip_bytes(("a.csv", CSV), method=zipfile.ZIP_DEFLATED))
    middle = len(deflated) // 2
    deflated[middle : middle + 40] = bytes(byte ^ 0xFF for byte in deflated[middle : middle + 40])
    assert not audit_bytes(tmp_path, "deflate.zip", bytes(deflated)).passed


def test_zip_member_with_two_different_names_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    real_infolist = zipfile.ZipFile.infolist

    def renamed(archive: zipfile.ZipFile) -> list[zipfile.ZipInfo]:
        members = real_infolist(archive)
        for member in members:
            member.filename = "../evil"
        return members

    # Stands in for the Unicode path extra field, which not every Python version reads.
    monkeypatch.setattr(zipfile.ZipFile, "infolist", renamed)
    result = audit_bytes(tmp_path, "alias.zip", zip_bytes(("a.csv", b"1")))
    assert result.errors == ("unsafe_archive_member_path",)


@pytest.mark.parametrize("bit", [0x1, 0x40, 0x2000])
def test_encrypted_zip_member_fails(tmp_path: Path, bit: int) -> None:
    raw = bytearray(zip_bytes(("a.csv", b"payload")))
    for offset in (6, raw.find(b"PK\x01\x02") + 8):
        raw[offset : offset + 2] = struct.pack("<H", bit)
    result = audit_bytes(tmp_path, "encrypted.zip", bytes(raw))
    assert result.errors == ("encrypted_archive_member",)


@pytest.mark.parametrize("method", [zipfile.ZIP_BZIP2, zipfile.ZIP_LZMA])
def test_unbounded_zip_methods_are_refused(tmp_path: Path, method: int) -> None:
    result = audit_bytes(tmp_path, "method.zip", zip_bytes(("a.csv", CSV), method=method))
    assert result.errors == ("unsupported_zip_compression",)


def test_zip_limits_use_declared_sizes_and_real_bytes(tmp_path: Path) -> None:
    bomb = zip_bytes(("a.csv", bytes(4 * 1024 * 1024)), method=zipfile.ZIP_DEFLATED)
    strict = AuditPolicy(max_expansion_ratio=200, ratio_exempt_bytes=0)
    result = audit_bytes(tmp_path, "ratio.zip", bomb, strict)
    assert (result.errors, result.uncompressed_bytes) == (("archive_expansion_ratio_exceeded",), 0)
    assert audit_bytes(tmp_path, "wide.zip", bomb).passed

    # The directory claims more bytes than the member holds, with a correct checksum.
    padded = bytearray(zip_bytes(("a.csv", b"payload"), method=zipfile.ZIP_DEFLATED))
    size_at = padded.find(b"PK\x01\x02") + 24
    padded[size_at : size_at + 4] = struct.pack("<I", 700)
    result = audit_bytes(tmp_path, "claims.zip", bytes(padded))
    assert result.errors == ("zip_declared_size_mismatch",)


def test_declared_zip_sizes_are_summed_before_any_member_is_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def read(*_args: object, **_options: object) -> None:
        pytest.fail("a member was decompressed")

    trio = zip_bytes(*((f"{index}.csv", bytes(50)) for index in range(3)))
    monkeypatch.setattr(zipfile.ZipFile, "open", read)
    result = audit_bytes(tmp_path, "trio.zip", trio, AuditPolicy(max_uncompressed_bytes=149))
    assert result.errors == ("uncompressed_size_limit_exceeded",)


def test_oversized_zip_directory_is_refused_before_it_is_parsed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def parsed(archive: zipfile.ZipFile) -> list[zipfile.ZipInfo]:
        pytest.fail("the whole directory was loaded")

    crowded = zip_bytes(*((f"{index:0200d}.csv", b"") for index in range(6000)))
    monkeypatch.setattr(zipfile.ZipFile, "infolist", parsed)
    result = audit_bytes(tmp_path, "crowded.zip", crowded, AuditPolicy(max_members=1))
    assert result.errors == ("too_many_archive_members",)


def test_zip_member_count_and_first_offset_are_checked(tmp_path: Path) -> None:
    pair = zip_bytes(("a.csv", b"1"), ("b.csv", b"2"))
    result = audit_bytes(tmp_path, "pair.zip", pair, AuditPolicy(max_members=1))
    assert result.errors == ("too_many_archive_members",)

    joined = zip_bytes(("visible.csv", b"1")) + zip_bytes(("other.csv", b"2"))
    assert audit_bytes(tmp_path, "joined.zip", joined).errors == ("zip_unlisted_data",)


@pytest.mark.parametrize("comment", [b"", b"checked by hand", b"c" * 65535])
def test_zip_must_end_with_its_end_record(tmp_path: Path, comment: bytes) -> None:
    buffer = io.BytesIO(zip_bytes(("a.csv", CSV)))
    with zipfile.ZipFile(buffer, "a") as archive:
        archive.comment = comment
    good = buffer.getvalue()
    # Small blocks must not limit how much of the comment is read.
    small = AuditPolicy(stream_block_bytes=1024)
    assert audit_bytes(tmp_path, "good.zip", good, small).passed
    for garbage in (b"G", bytes(1), b"G" * 1000, bytes(1000)):
        failed = audit_bytes(tmp_path, "trailing.zip", good + garbage)
        assert failed.errors in {("zip_trailing_data",), ("invalid_zip",)}
    if len(comment) < 1000:
        failed = audit_bytes(tmp_path, "trailing.zip", good + b"G" * 1000)
        assert failed.errors == ("zip_trailing_data",)


def unlist(content: bytes, name: str) -> bytes:
    """Remove one member from the central directory and keep its data."""

    buffer = io.BytesIO(content)
    with zipfile.ZipFile(buffer, "a") as archive:
        archive.filelist = [member for member in archive.filelist if member.filename != name]
        archive.comment = b"x"  # makes zipfile write the directory again
    return buffer.getvalue()


@pytest.mark.parametrize("hidden", ["first.csv", "../evil", "last.csv"])
def test_member_missing_from_the_zip_directory_fails(tmp_path: Path, hidden: str) -> None:
    members = (("first.csv", b"1"), ("../evil", b"hidden"), ("last.csv", b"3"))
    content = unlist(zip_bytes(*members), hidden)
    with zipfile.ZipFile(io.BytesIO(content)) as archive:
        assert hidden not in archive.namelist() and len(archive.namelist()) == 2
    ordinary = [name for name, _ in members if name != hidden]
    if "../evil" in ordinary:
        content = content.replace(b"../evil", b"xx_evil")
    assert audit_bytes(tmp_path, "hidden.zip", content).errors == ("zip_unlisted_data",)


def test_overlapping_zip_members_fail_before_they_are_read(tmp_path: Path) -> None:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("a.csv", bytes(10_000_000))
        for index in range(50):
            twin = zipfile.ZipInfo(f"b{index}.csv")
            for field in ("CRC", "compress_size", "file_size", "compress_type", "header_offset"):
                setattr(twin, field, getattr(archive.filelist[0], field))
            archive.filelist.append(twin)
    result = audit_bytes(tmp_path, "overlap.zip", buffer.getvalue())
    assert (result.errors, result.uncompressed_bytes) == (("zip_unlisted_data",), 0)


class Unseekable(io.RawIOBase):
    """Makes zipfile write sizes behind the data, as streaming writers do."""

    def __init__(self) -> None:
        super().__init__()
        self.content = bytearray()

    def writable(self) -> bool:
        return True

    def write(self, data: object) -> int:
        block = bytes(memoryview(data))
        self.content += block
        return len(block)


@pytest.mark.parametrize("zip64", [False, True])
def test_streamed_zip_with_data_descriptors_passes(tmp_path: Path, zip64: bool) -> None:
    stream = Unseekable()
    with zipfile.ZipFile(stream, "w", zipfile.ZIP_DEFLATED) as archive:
        for name in ("a.csv", "b.csv"):
            with archive.open(zipfile.ZipInfo(name), "w", force_zip64=zip64) as member:
                member.write(CSV)
    content = bytes(stream.content)
    assert content.count(b"PK\x07\x08") == 2
    assert audit_bytes(tmp_path, "streamed.zip", content).passed
    # The signature of a descriptor is optional; its values are not.
    wrong = bytearray(content)
    wrong[content.find(b"PK\x07\x08") + 4] ^= 1
    failed = audit_bytes(tmp_path, "wrong.zip", bytes(wrong))
    assert failed.errors == ("zip_unlisted_data",)


@pytest.mark.parametrize(
    ("name", "content"),
    [
        ("trades.csv", zip_bytes(("a.csv", b"1"))),
        ("trades.csv", gzip.compress(b"1")),
        ("trades.csv", bz2.compress(b"1")),
        ("trades.csv", lzma.compress(b"1")),
        ("trades.csv", tar_bytes(tar_member("a.csv"))),
        ("trades.csv", b"<!DOCTYPE html><html><body>Log in</body></html>"),
        ("trades.csv", b"\xef\xbb\xbf\r\n <HTML>Log in</HTML>"),
        ("trades.json", b'<?xml version="1.0"?><Error><Code>AccessDenied</Code></Error>'),
        ("trades.bin", b"7z\xbc\xaf\x27\x1cdata"),
        ("trades.parquet.csv", b"PAR1dataPAR1"),
        ("trades.tar.gz", tar_bytes(tar_member("a.csv"))),
        ("trades.tar", gzip.compress(tar_bytes(tar_member("a.csv")))),
        ("trades.gz", zip_bytes(("a.csv", b"1"))),
        ("trades.gz", b"<html>Log in</html>"),
        ("trades.csv.gz", gzip.compress(b"<html>Log in</html>")),
        ("trades.csv", b"<?xml version='1.0'?><Error/>"),
        ("trades.dbn", b"<!DOCTYPE html><html></html>"),
        ("schema.xsd", b"<html>Log in</html>"),
        ("README.md", b"<!doctype html><html>Not found</html>"),
        ("notes.txt", b"<html>Log in</html>"),
    ],
)
def test_content_that_contradicts_its_name_fails(tmp_path: Path, name: str, content: bytes) -> None:
    assert audit_bytes(tmp_path, name, content).errors == ("content_type_mismatch",)


def test_old_tar_without_a_signature_is_recognized(tmp_path: Path) -> None:
    header = bytearray(tar_member("../evil")[0].tobuf(tarfile.USTAR_FORMAT))
    header[257:265] = bytes(8)
    content = with_checksum(header) + b"x" + bytes(511 + 1024)
    assert audit_bytes(tmp_path, "a.csv", content).errors == ("content_type_mismatch",)
    assert audit_bytes(tmp_path, "a.tar", content).errors == ("unsafe_archive_member_path",)


@pytest.mark.parametrize(
    ("name", "content"),
    [
        ("ticks.csv", b"<DATE>\t<TIME>\t<OPEN>\n2026.09.01\t00:00\t1\n"),
        ("page.html", b"<html></html>"),
        ("empty.csv", b""),
        ("trades.csv", b"ts,price\n1,100\n"),
    ],
)
def test_plain_content_is_accepted(tmp_path: Path, name: str, content: bytes) -> None:
    assert audit_bytes(tmp_path, name, content).passed


MARKUP = b"<?xml version='1.0'?><root/>"
PARQUET = b"PAR1" + bytes(100) + b"PAR1"
NPY = b"\x93NUMPY\x01\x00v\x00{'descr': '<f8'}" + bytes(80)
JSON = b'{"symbol": "BTCUSDT", "bids": [[1, 2]]}'
# A symbol without trades repeats one row; xz and bzip2 shrink it several thousand times.
HALTED = b"1757894400000,0.00000000,0.00000000,0.00000000,0.00000000,0.00000000,0\n" * 50_000


def wheel_like(*names: str) -> bytes:
    return zip_bytes(*((name, MARKUP) for name in names), method=zipfile.ZIP_DEFLATED)


def tar_file(name: str, mode: str, layout: int, *directories: str) -> bytes:
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode=mode, format=layout) as archive:
        for directory in directories:
            archive.addfile(tar_member(directory, b"", type=tarfile.DIRTYPE)[0])
        info, payload = tar_member(name, CSV)
        archive.addfile(info, io.BytesIO(payload))
    return buffer.getvalue()


def realistic_files() -> dict[str, bytes]:
    """File types that market-data archives and their documentation really contain."""

    zipped = zip_bytes(("BTCUSDT-aggTrades-2026-09-01.csv", CSV), method=zipfile.ZIP_DEFLATED)
    return {
        "BTCUSDT-aggTrades-2026-09-01.csv": CSV,
        "BTCUSDT-aggTrades-2026-09-01.zip": zipped,
        "BTCUSDT-aggTrades-2026-09-01.zip.CHECKSUM": b"ab" * 32 + b"  BTCUSDT.zip\n",
        "upper.CSV": CSV,
        "upper.ZIP": zipped,
        "double.csv.zip": zipped,
        "no-extension": CSV,
        "tabs.tsv": b"ts\tprice\n1\t2\n",
        "notes.txt": b"ts,price\n",
        "bom.csv": b"\xef\xbb\xbfts,price\n",
        "utf16.csv": "ts,price\n1,2\n".encode("utf-16"),
        "empty.csv": b"",
        "one-byte.csv": b"1",
        "book.json": JSON,
        "book.jsonl": JSON + b"\n" + JSON,
        "book.ndjson": JSON,
        "a.parquet": PARQUET,
        "part-0000.snappy.parquet": PARQUET,
        "part-0000.c000.gz.parquet": PARQUET,
        "a.parquet.gz": gzip.compress(PARQUET),
        "a.npy": NPY,
        "a.npz": zip_bytes(("arr_0.npy", NPY)),
        "a.feather": b"ARROW1\0\0" + bytes(50),
        "a.arrow": b"ARROW1\0\0" + bytes(50),
        "a.h5": b"\x89HDF\r\n\x1a\n" + bytes(50),
        "a.pkl": b"\x80\x04K\x01.",
        "a.bin": bytes(2000),
        "a.dbn": b"DBN\x01" + bytes(50),
        "a.db": b"SQLite format 3\0" + bytes(100),
        "a.csv.gz": gzip.compress(CSV),
        "a.json.gz": gzip.compress(JSON),
        "a.csv.bz2": bz2.compress(CSV),
        "a.csv.xz": lzma.compress(CSV),
        "a.gz": gzip.compress(CSV),
        "members.csv.gz": gzip.compress(CSV) + gzip.compress(CSV),
        "halted.csv.gz": gzip.compress(HALTED),
        "halted.csv.bz2": bz2.compress(HALTED),
        "halted.csv.xz": lzma.compress(HALTED),
        "halted.zip": zip_bytes(("halted.csv", HALTED), method=zipfile.ZIP_DEFLATED),
        "plain.tar": tar_file("a" * 150 + ".csv", "w:", tarfile.PAX_FORMAT),
        "directory.tar.gz": tar_file("d/a.csv", "w:gz", tarfile.GNU_FORMAT, "d"),
        "dot.tar.gz": tar_file("./a.csv", "w:gz", tarfile.GNU_FORMAT, "."),
        "ustar.tgz": tar_file("a.csv", "w:gz", tarfile.USTAR_FORMAT),
        "a.tar.bz2": tar_file("a.csv", "w:bz2", tarfile.GNU_FORMAT),
        "a.tar.xz": tar_file("a.csv", "w:xz", tarfile.GNU_FORMAT),
        "tiny.tar.gz": gzip.compress(tar_bytes(tar_member("a.csv", b"1"))),
        "a.xlsx": wheel_like("[Content_Types].xml", "_rels/.rels", "xl/workbook.xml"),
        "a.docx": wheel_like("[Content_Types].xml", "_rels/.rels", "word/document.xml"),
        "a.pptx": wheel_like("[Content_Types].xml", "ppt/presentation.xml"),
        "a.ods": wheel_like("mimetype", "content.xml", "META-INF/manifest.xml"),
        "a.odt": wheel_like("mimetype", "content.xml"),
        "neot-0.2.0-py3-none-any.whl": wheel_like(
            "neot/__init__.py", "neot-0.2.0.dist-info/RECORD"
        ),
        "a.jar": wheel_like("META-INF/MANIFEST.MF"),
        "a.kmz": wheel_like("doc.kml"),
        "a.xml": MARKUP,
        "a.xsd": MARKUP,
        "filing.xbrl": MARKUP,
        "a.kml": b"<!DOCTYPE kml><kml/>",
        "a.svg": b"<svg/>",
        "a.html": b"<!doctype html><html></html>",
        "README.md": b"<!-- generated table of contents -->\n# Data\n",
        "schema.xsd.gz": gzip.compress(MARKUP),
    }


def test_realistic_files_are_not_rejected(tmp_path: Path) -> None:
    files = realistic_files()
    assert len(files) > 60
    assert len(HALTED) > 1000 * len(files["halted.csv.xz"])
    rejected = {
        name: result.errors
        for name, content in files.items()
        if not (result := audit_bytes(tmp_path, name, content)).passed
    }
    assert rejected == {}


def test_office_and_package_files_are_audited_as_zip_files(tmp_path: Path) -> None:
    for name in ("evil.docx", "evil.ods", "evil.whl", "evil.jar"):
        result = audit_bytes(tmp_path, name, zip_bytes(("../evil", b"1")))
        assert (result.format, result.errors) == ("zip", ("unsafe_archive_member_path",))
    assert audit_bytes(tmp_path, "text.docx", b"plain text").errors == ("invalid_zip",)


def test_other_zip_and_markup_formats_need_an_explicit_policy(tmp_path: Path) -> None:
    package, page = zip_bytes(("a.csv", b"1")), b"<html>report</html>"
    policy = AuditPolicy(extra_zip_suffixes=(".nupkg",), extra_markup_suffixes=(".report.txt",))
    for name, content, kind in (("a.nupkg", package, "zip"), ("a.report.txt", page, "plain")):
        assert audit_bytes(tmp_path, name, content).errors == ("content_type_mismatch",)
        accepted = audit_bytes(tmp_path, name, content, policy)
        assert (accepted.passed, accepted.format) == (True, kind)
    unsafe = audit_bytes(tmp_path, "b.nupkg", zip_bytes(("../evil", b"1")), policy)
    assert unsafe.errors == ("unsafe_archive_member_path",)
    # The options add formats; they do not relax the check of data files.
    assert audit_bytes(tmp_path, "a.csv", page, policy).errors == ("content_type_mismatch",)
    for suffix in ("nupkg", ".NUPKG", "", "."):
        with pytest.raises(ValueError, match="suffix"):
            AuditPolicy(extra_zip_suffixes=(suffix,))
    with pytest.raises(ValueError, match="ratio_exempt_bytes"):
        AuditPolicy(ratio_exempt_bytes=-1)


@pytest.mark.parametrize("name", ["a.7z", "a.rar", "a.csv.zst", "a.tar.lz4", "a.tar.lzma", "a.Z"])
def test_unknown_archive_types_fail_closed(tmp_path: Path, name: str) -> None:
    assert audit_bytes(tmp_path, name, b"anything").errors == ("unsupported_archive_type",)
