from __future__ import annotations

import json

import pytest

from neot.data.cache_identity import (
    CacheIntegrityError,
    CacheState,
    CacheTransaction,
    build_cache_identity,
    fingerprint_file,
    validate_cache_directory,
)


def identity(tmp_path: object) -> object:
    from pathlib import Path

    root = Path(str(tmp_path))
    source = root / "source.bin"
    implementation = root / "implementation.py"
    source.write_bytes(b"source-v1")
    implementation.write_text("VERSION = 1\n", encoding="utf-8")
    return build_cache_identity(
        contract="causal-grid/v1",
        schema_version="market/v1",
        source_artifacts=[fingerprint_file(source, logical_name="inputs/source.bin", row_count=7)],
        implementation_artifacts=[
            fingerprint_file(implementation, logical_name="code/implementation.py")
        ],
        config={"interval_ms": 5_000},
    )


def test_same_row_count_corruption_is_rejected(tmp_path: object) -> None:
    from pathlib import Path

    root = Path(str(tmp_path))
    cache_identity = identity(root)
    transaction = CacheTransaction(root / "cache", cache_identity)  # type: ignore[arg-type]
    output = transaction.output_path("grid/data.bin")
    output.write_bytes(b"AAAA")
    transaction.commit([("grid/data.bin", 100)])
    output = transaction.final_path / "grid" / "data.bin"
    output.write_bytes(b"BBBB")
    with pytest.raises(CacheIntegrityError, match="corruption"):
        validate_cache_directory(transaction.final_path, cache_identity)  # type: ignore[arg-type]


def test_partial_cache_is_resumable_but_not_committed(tmp_path: object) -> None:
    from pathlib import Path

    root = Path(str(tmp_path))
    cache_identity = identity(root)
    first = CacheTransaction(root / "cache", cache_identity)  # type: ignore[arg-type]
    first.output_path("grid/chunk.bin").write_bytes(b"partial")
    first.checkpoint({"completed_chunks": 1})
    resumed = CacheTransaction(root / "cache", cache_identity)  # type: ignore[arg-type]
    assert resumed.state is CacheState.PARTIAL
    assert (resumed.work_path / "grid" / "chunk.bin").read_bytes() == b"partial"
    with pytest.raises(CacheIntegrityError, match="complete identity/receipt"):
        validate_cache_directory(resumed.work_path, cache_identity)  # type: ignore[arg-type]


def test_crash_after_receipt_is_promoted_on_restart(tmp_path: object) -> None:
    from pathlib import Path

    root = Path(str(tmp_path))
    cache_identity = identity(root)
    first = CacheTransaction(root / "cache", cache_identity)  # type: ignore[arg-type]
    first.output_path("grid/data.bin").write_bytes(b"complete")
    with pytest.raises(RuntimeError, match="injected_crash"):
        first.commit([("grid/data.bin", 1)], crash_before_promote=True)
    resumed = CacheTransaction(root / "cache", cache_identity)  # type: ignore[arg-type]
    assert resumed.state is CacheState.COMMITTED
    assert (resumed.final_path / "grid" / "data.bin").read_bytes() == b"complete"


def test_partial_identity_tampering_is_rejected(tmp_path: object) -> None:
    from pathlib import Path

    root = Path(str(tmp_path))
    cache_identity = identity(root)
    transaction = CacheTransaction(root / "cache", cache_identity)  # type: ignore[arg-type]
    identity_path = transaction.partial_path / "identity.json"
    stored = json.loads(identity_path.read_text(encoding="utf-8"))
    stored["contract"] = "other/v1"
    identity_path.write_text(json.dumps(stored), encoding="utf-8")
    with pytest.raises(CacheIntegrityError, match="identity mismatch"):
        CacheTransaction(root / "cache", cache_identity)  # type: ignore[arg-type]


def test_source_byte_change_changes_identity_even_with_same_row_count(tmp_path: object) -> None:
    from pathlib import Path

    root = Path(str(tmp_path))
    first = identity(root)
    source = root / "source.bin"
    source.write_bytes(b"source-v2")
    second = build_cache_identity(
        contract="causal-grid/v1",
        schema_version="market/v1",
        source_artifacts=[fingerprint_file(source, logical_name="inputs/source.bin", row_count=7)],
        implementation_artifacts=[
            fingerprint_file(root / "implementation.py", logical_name="code/implementation.py")
        ],
        config={"interval_ms": 5_000},
    )
    assert first.digest != second.digest  # type: ignore[attr-defined]
