# Historical acquisition

`neot.data.acquisition` is a bounded, standard-library-first pipeline for obtaining public
historical artifacts without treating downloaded bytes as trusted data.

The lifecycle is deliberately one-way:

```text
remote artifact
    -> quarantine (.part + identity/ETag metadata)
    -> checksum and archive audit
    -> immutable SHA256 object
    -> logical quality copy
    -> atomic promotion receipt and catalog entry
```

`quality_source` means that the artifact passed the implemented technical checks. It does not
mean that licensing, causal suitability, semantic correctness, or training value have been
proven.

## Guarantees

- The network transport is injectable. Production may use `UrllibTransport`; tests use local or
  in-memory transports.
- Interrupted downloads retain a `.part` file and resume only after an exact `206 Content-Range`
  check. A server returning `200` causes a clean restart, not an append.
- SHA256 and MD5 are content checks. ETag is checked as a remote object identity and is never
  silently assumed to be MD5.
- A partial download is bound to its URL, artifact identity, and observed ETag.
- Permanent HTTP failures and checksum mismatches fail closed. Transient transport failures,
  `408`, `429`, and `5xx` responses use the configured bounded backoff.
- ZIP, TAR, GZIP, and Parquet-envelope validation never extracts archive paths. Traversal,
  links/devices, encryption, duplicate members, CRC failures, and configurable expansion limits
  are checked.
- Promotion requires a passing audit and re-hashes quarantine bytes immediately before copying.
- Content objects and logical quality files are independent atomic copies. Mutable quarantine or
  logical paths cannot mutate the content-addressed object through a hardlink.
- Promotion receipts and the catalog contain relative keys, not local absolute paths.
- Relative keys are validated with portable Windows/POSIX lexical rules, and every materialized
  path is resolved beneath its owned root before use; drive, UNC/device, traversal, reserved-name,
  and existing junction/symlink escapes fail closed.
- A `SealedRangeGuard` runs before download and again before promotion. With protected ranges
  configured, an artifact whose period cannot be resolved is rejected.

## Deliberate boundaries

- This component does not discover exchange URLs or encode exchange-specific APIs.
- It does not canonicalize market events or decide training eligibility.
- It does not include credentials, private endpoints, datasets, or downloaded examples.
- Archive inspection is structural. Source-specific column, timestamp, sequence, and market
  semantics belong to later validators.
- Atomicity is process-local for the catalog; multi-process writers require an external lock or
  single-writer orchestration.
- Resolved containment assumes an owned directory tree; it cannot prevent another process from
  replacing an ancestor after validation.
- HTTP resume currently supports identity/range validation, not parallel chunk downloading.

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
print(result.promotion.object_key)
```

For protected research allocations, pass explicit `SealedRange` objects and include a declared
half-open artifact period whenever the remote path does not contain a full calendar date.

See `configs/examples/acquisition.example.toml` and `examples/historical_acquisition.py` for a
configuration-oriented invocation pattern.
