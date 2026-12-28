# Historical acquisition

`neot.data.acquisition` is a bounded, standard-library-first pipeline for obtaining public
historical artifacts without treating downloaded bytes as trusted data.

The lifecycle is deliberately one-way:

```text
remote artifact
    -> quarantine (.part + identity/validator metadata, then file + source record)
    -> size, checksum and archive audit
    -> immutable SHA256 object
    -> logical copy: quality_source or unverified_source
    -> promotion receipt, then catalog entry
```

`quality_source` means that the bytes matched a hash declared by the caller and passed the
implemented technical checks. It does not mean that licensing, causal suitability, semantic
correctness, or training value have been proven.

## What each declaration proves

The pipeline can only compare content with something. What the caller declares decides what is
checked, and where the result goes:

| Declared | What is established | Logical copy | `verification` |
|---|---|---|---|
| `expected_sha256` | The content is the declared content. | `quality_source` | `sha256` |
| `expected_md5` | The same against accidental damage; MD5 does not resist a deliberate collision. | `quality_source` | `md5` |
| `expected_bytes` only | The size is right. Content is not checked. | `unverified_source` | `none` |
| `expected_etag` only | The server reports the expected object. Content is not checked. | `unverified_source` | `none` |
| Nothing | The transfer was complete according to the server. | `unverified_source` | `none` |

Content without a declared hash is therefore stored and catalogued, but never as quality data:
its catalog entry has `quality_key = null`, an `unverified_key`, and `verification = "none"`, and
its receipt says `STORED_UNVERIFIED`. Acquiring the same bytes again with a declared hash moves the
entry to `quality_source`; the unverified copy stays on disk.

Checks that do not depend on a declaration: the received length against `Content-Length`,
`Content-Range`, or the end of a chunked body; archive structure and embedded checksums; the
content type; and that the bytes audited and copied are the bytes that were downloaded.

## Guarantees

### Transfer

- The network transport is injectable. Production may use `UrllibTransport`; tests use local or
  in-memory transports.
- A body shorter than the server announced is a retryable incomplete transfer. A response that
  states no length is refused unless a size or a hash is declared.
- An announced size that differs from `expected_bytes` is refused before the body is read. A body
  is cut off as soon as it exceeds the declared or announced size, or `RetryPolicy.maximum_bytes`
  (16 GiB by default).
- An interrupted download keeps a `.part` file bound to its artifact identity and full URL. It is
  continued only if a strong ETag or a `Last-Modified` value was recorded, which is then sent as
  `If-Range`, or if a hash is declared. Otherwise the transfer restarts from zero.
- A `206` must continue at the exact offset with an unchanged ETag, modification time, and total
  size. If it does not, the run fails and the part is set aside, so the next run starts clean. A
  `200` always causes a clean restart, not an append, also when the ETag changed.
- A `.part` that is already complete is verified and finished without a request. A part larger
  than the object is deleted. After `416` the part is set aside and the transfer restarts.
- Permanent HTTP failures and checksum mismatches fail closed. Transient transport failures,
  `408`, `429`, and `5xx` responses use the configured bounded backoff. `RetryPolicy.attempts`
  counts attempts in a row that got no further than any attempt before them in the run, so a slow
  line that keeps making progress finishes. A full or read-only local disk is reported at once and
  not retried.
- SHA256 and MD5 are content checks. ETag is checked as a remote object identity and is never
  silently assumed to be MD5. A missing ETag is recorded as null.
- Redirects are followed to any host, because public archives commonly hand downloads to a CDN,
  but only over `https`, or over `http` if the request itself used `http`. The address that served
  the bytes is recorded as `final_url`. A redirect target has no trust of its own: only a declared
  hash makes the content quality data.
- Signed links carry credentials in their query. Both the caller's URL and `final_url` are
  therefore stored without user info, query, and fragment. A SHA256 of the caller's full URL next to
  it shows whether a later request uses the same one. Error messages, and the rejection receipts made
  from them, are cleaned the same way. The cause of an exception is the original transport error,
  which may quote the whole address, so log the message rather than the traceback. A link whose
  signature changes is another URL: a partial download then starts again, and so does a finished one
  without a declared hash.

### Archives

- ZIP, TAR (plain, gzip, bzip2, xz), single gzip/bzip2/xz files, and the Parquet envelope are
  validated without extracting archive paths. ZIP members must be stored or deflated.
- Compressed streams are read to their end, so gzip CRC and size trailers, and bzip2 and xz
  integrity checks, cover the whole file. ZIP members are read against their CRC. A TAR must end
  with its end-of-archive blocks, followed by zero padding only.
- A ZIP must end with its end record and the comment declared there. The members listed in its
  directory must fill the file without gaps, so nothing can hide before, between, or behind them.
  The sizes that streaming writers put behind a member are recognized.
- Member names must be portable relative names: traversal, absolute and drive paths, alternate data
  streams, device names, and trailing dots or spaces fail, as do links, devices, sparse and
  encrypted members, and two names that differ only in case.
- `AuditPolicy` limits are applied while reading. Decompression stops at the block that crosses
  `max_uncompressed_bytes` (64 GiB by default) or `max_expansion_ratio` (1000), and
  the scan stops after `max_members` (100,000). TAR headers above 64 KiB for one member are refused
  before they are read.
- The size limit is the real protection; set it to what your disk and time allow. The ratio only
  stops a bomb earlier, and it applies after `ratio_exempt_bytes` (64 MiB). Market data is
  repetitive: rows of a halted symbol reach about 300:1 in gzip and several thousand to one in
  bzip2 and xz. Deflate, and so gzip and ZIP, cannot exceed about 1030:1 at all.
- Content must match its file name. A data file such as `.csv`, `.json`, `.txt`, or `.bin` that is
  really an archive or a web page fails, and so does anything but a ZIP saved as `.zip`. Archive
  types that are not supported, such as `.7z` or `.zst`, fail.
- Formats that are ZIP files under another name, such as `.npz`, `.xlsx`, `.docx`, `.ods`, `.whl`,
  and `.jar`, are audited as ZIP files. XML formats such as `.xml`, `.xsd`, `.xbrl`, and `.kml`, and
  Markdown that starts with a comment, are accepted. For other formats of either kind name the
  suffix in `AuditPolicy(extra_zip_suffixes=(".nupkg",), extra_markup_suffixes=(".gexf",))`. Without
  that they fail as `content_type_mismatch`.
- Damaged or hostile input produces a `FAIL` audit result with an error code, not an exception. The
  first archive violation ends the scan, so a result names one archive error, not all of them.

### Store

- Promotion requires a passing audit and re-hashes quarantine bytes immediately before copying.
- Content objects and logical files are independent atomic copies. Mutable quarantine or
  logical paths cannot mutate the content-addressed object through a hardlink.
- Quarantine, logical, and receipt paths contain a digest of the artifact identity, so artifacts
  whose names differ only in case, or only in where `source_id` ends and `revision` begins, never
  share a file. A finished quarantine file is reused only if it has the declared size and hashes
  and, without a declared hash, only if its record names the same URL and ETag and its hash is
  unchanged. Otherwise it is renamed to `<name>.rejected.<hash>` and downloaded again, once per run,
  and the download receipt says why in `replaced`. A file that is recorded for another artifact is
  not touched; the run fails.
- An identity never changes its content. Different bytes for a catalogued identity are refused
  before anything is copied. The same bytes may add an ETag or a stronger verification.
- Receipts are never overwritten. The first receipt of a kind is
  `receipts/<kind>/<source_id>/<digest>.json`; a later one that differs is written next to it as
  `<digest>.<variant>.json`. Every rejection inside `acquire` leaves a `rejection`
  receipt with status `FAIL`.
- A catalog entry is written after its promotion receipt and equals the entry in that receipt. A
  crash between the two leaves a receipt without an entry; repeating the acquisition completes it.
- Receipts and the catalog contain relative keys, not local absolute paths. A storage error names
  the file, not its directory.
- Relative keys are validated with portable Windows/POSIX lexical rules, and every materialized
  path is resolved beneath its owned root before use; drive, UNC/device, traversal, reserved-name,
  and existing junction/symlink escapes fail closed.

### Sealed ranges

A `SealedRangeGuard` runs before download, on the final URL before the body is read, and again
before promotion. With protected ranges configured:

- The declared period, the dates in `remote_path`, and the dates in the URL must all stay outside
  every protected range. A month counts as the whole month and several dates as the span between
  them, so `BTCUSDT-2026-09.zip` and `BTCUSDT-2026-09-01_2026-09-30.zip` both cover September.
- A directory whose dates contain the period of the file is treated as a partition:
  `2026-09/BTCUSDT-2026-09-01.zip` covers one day.
- `period_start` and `period_end_exclusive` are required unless the file name states exactly one
  full calendar day with no other digits attached to it.
- Reading names is a cross-check, not a proof. Years, quarters, weeks, and unusual spellings are
  not interpreted; the declared period is then trusted.

## Deliberate boundaries

- This component does not discover exchange URLs or encode exchange-specific APIs.
- It does not canonicalize market events or decide training eligibility.
- It does not include credentials, private endpoints, datasets, or downloaded examples.
- Archive inspection is structural and does not descend into archives inside archives.
  Source-specific column, timestamp, sequence, and market semantics belong to later validators.
- For plain files such as CSV there is no embedded checksum. Without a declared hash, damage that
  keeps the length intact cannot be detected.
- All catalog objects for one file share a lock inside a process, so threads do not lose entries.
  Processes are not coordinated: readers always see a complete catalog, but of two processes that
  write at the same time one can lose its entry. Use an external lock or a single writer.
- One artifact must be downloaded by one writer at a time.
- Resolved containment assumes an owned directory tree; it cannot prevent another process from
  replacing an ancestor after validation.
- The catalog is not rebuilt from receipts automatically; `AtomicCatalog.rebuild` stores the
  entries that the caller supplies. Catalogs written with schema `v1` did not record verification
  and are refused.
- HTTP resume currently supports identity/range validation, not parallel chunk downloading.

## Errors

`acquire` raises one of three base errors, also when the store directories cannot be created.
More specific types tell the cases apart:

| Base error | Cause | Specific types |
|---|---|---|
| `AcquisitionError` | the transfer | `DownloadIntegrityError`, `DownloadExhausted`, `DownloadStorageError` |
| `PromotionError` | the audit or the store | `StorePathError` for a path that would leave the store |
| `CatalogIntegrityError` | the catalog | `SealedRangeViolation` for a protected range |

## Minimal API

```python
from pathlib import Path

from neot.data.acquisition import (
    ArtifactDescriptor,
    ContentAddressedStore,
    SealedRangeGuard,
)

artifact = ArtifactDescriptor(
    source_id="public_exchange_archive",
    revision="2026-10",
    remote_path="BTCUSDT/trades-2026-09-01.zip",
    url="https://example.invalid/BTCUSDT-trades-2026-09-01.zip",
    expected_bytes=123456,
    expected_sha256="...64 hexadecimal characters...",
    expected_etag="publisher-object-id",
)

store = ContentAddressedStore(Path("./local-corpus"), guard=SealedRangeGuard())
result = store.acquire(artifact)
print(result.promotion.quality_key)
```

For protected research allocations, pass explicit `SealedRange` objects and always declare the
half-open period of the artifact.

See `examples/historical_acquisition.py` for a command-line invocation.
`configs/examples/acquisition.example.toml` illustrates a configuration layout; the package does
not load that file itself.
