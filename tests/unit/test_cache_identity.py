from __future__ import annotations

import json
import math
import os
import subprocess
import sys
from dataclasses import replace
from pathlib import Path

import pytest

import neot
from neot.data.cache_identity import (
    ArtifactFingerprint,
    CacheIdentity,
    CacheIntegrityError,
    CacheState,
    CacheTransaction,
    build_cache_identity,
    canonical_digest,
    fingerprint_file,
    validate_cache_directory,
)
from neot.storage import atomic
from neot.storage.durable_writer import atomic_write_json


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


SOURCE = ArtifactFingerprint("source.bin", "1" * 64, 9)
CODE = ArtifactFingerprint("code.py", "2" * 64, 9)


def key(
    *,
    contract: str = "causal-grid/v1",
    schema_version: str = "market/v1",
    sources: tuple[ArtifactFingerprint, ...] = (SOURCE,),
    code: tuple[ArtifactFingerprint, ...] = (CODE,),
    config: dict[str, object] | None = None,
) -> CacheIdentity:
    return build_cache_identity(
        contract=contract,
        schema_version=schema_version,
        source_artifacts=sources,
        implementation_artifacts=code,
        config=config or {},
    )


def staged(root: Path, **outputs: bytes) -> CacheTransaction:
    transaction = CacheTransaction(root / "cache", key())
    for name, content in outputs.items():
        transaction.output_path(name).write_bytes(content)
    return transaction


def test_everything_that_determines_content_changes_the_key() -> None:
    base = key()
    changed = [
        key(contract="causal-grid/v2"),
        key(schema_version="market/v2"),
        key(config={"interval_ms": 5_000}),
        key(config={"interval_ms": 5_001}),
        key(sources=(replace(SOURCE, sha256="3" * 64),)),
        key(sources=(replace(SOURCE, logical_name="other.bin"),)),
        key(code=(replace(CODE, sha256="3" * 64),)),
        key(sources=(CODE,), code=(SOURCE,)),
        replace(base, python_version="0.0.0"),
        replace(base, python_implementation="other"),
    ]
    assert len({item.digest for item in [base, *changed]}) == len(changed) + 1


def test_row_count_and_artifact_order_do_not_change_the_key(tmp_path: Path) -> None:
    other = ArtifactFingerprint("another.bin", "4" * 64, 1)
    first = CacheIdentity("c", "v", (SOURCE, other), (CODE, other), "0" * 64)
    second = CacheIdentity("c", "v", (other, replace(SOURCE, row_count=7)), (other, CODE), "0" * 64)
    assert first == second and first.digest == second.digest
    assert "row_count" not in json.dumps(first.to_dict())
    # A cache staged without a row count is resumed by a run that knows it.
    CacheTransaction(tmp_path, first).checkpoint({})
    assert CacheTransaction(tmp_path, second).state is CacheState.PARTIAL


def test_canonical_digest_never_merges_different_values() -> None:
    values: list[object] = [
        *(None, True, False, 0, 1, 1.0, -0.0, "", "null", "true", "1"),
        *([], {}, [None], [[]], [1, 2], ["1", "2"], ["1,2"]),
        *({"a": None}, {"a": "null"}, {"1": 1}, {"null": 1}, {"true": 1}, {"a": {"b": 1}}),
    ]
    assert len({canonical_digest(value) for value in values}) == len(values)
    assert canonical_digest({"a": 1, "b": (1, 2)}) == canonical_digest({"b": [1, 2], "a": 1})


@pytest.mark.parametrize("ambiguous", [1, None, True, 1.5])
def test_non_string_keys_are_rejected_instead_of_becoming_text(ambiguous: object) -> None:
    for config in ({ambiguous: "x"}, {"nested": [{"deeper": ({ambiguous: "x"},)}]}):
        with pytest.raises(TypeError, match="keys must be strings"):
            key(config=config)  # type: ignore[arg-type]


@pytest.mark.parametrize("value", [math.nan, math.inf, "\ud800"])
def test_values_without_a_json_form_are_rejected(value: object) -> None:
    with pytest.raises(ValueError):
        canonical_digest({"value": value})


@pytest.mark.parametrize(
    "name",
    ["progress.json", "Progress.json", "RECEIPT.JSON", "Identity.json", "receipt.json/part.bin"],
)
def test_metadata_names_are_reserved_in_every_case(tmp_path: Path, name: str) -> None:
    transaction = staged(tmp_path)
    with pytest.raises(CacheIntegrityError, match="reserved"):
        transaction.output_path(name)
    with pytest.raises(CacheIntegrityError, match="reserved"):
        transaction.commit([(name, None)])
    assert transaction.output_path("nested/progress.json").parent.is_dir()


def test_crash_before_the_identity_was_written_is_resumable(tmp_path: Path) -> None:
    staging = tmp_path / "cache" / f".{key().digest}.partial"
    staging.mkdir(parents=True)
    # atomic_write_json was killed between creating and renaming its temporary file.
    (staging / ".identity.json.0123abcd.tmp").write_text("{", encoding="utf-8")
    transaction = staged(tmp_path, data=b"x")
    assert transaction.state is CacheState.NEW
    (staging / ".progress.json.0123abcd.tmp").write_text("{", encoding="utf-8")
    resumed = CacheTransaction(tmp_path / "cache", key())
    assert resumed.state is CacheState.PARTIAL
    resumed.commit([("data", 1)])
    assert sorted(path.name for path in resumed.final_path.iterdir()) == [
        "data",
        "identity.json",
        "receipt.json",
    ]


KILLED_WRITER = """
import json, os, sys
from pathlib import Path
from neot.data.cache_identity import CacheIdentity, CacheTransaction
from neot.storage.durable_writer import atomic_write_json

identity = CacheIdentity.from_mapping(json.loads(sys.argv[2]))
transaction = CacheTransaction(Path(sys.argv[1]), identity)
target = transaction.output_path("grid/panel.json")
os.replace = lambda *_: os._exit(9)
atomic_write_json(target, {"half": "written"})
"""


def test_a_writer_killed_inside_an_atomic_write_does_not_block_later_commits(
    tmp_path: Path,
) -> None:
    root = tmp_path / "cache"
    process = subprocess.run(
        [sys.executable, "-c", KILLED_WRITER, str(root), json.dumps(key().to_dict())],
        env={**os.environ, "PYTHONPATH": str(Path(neot.__file__).parents[1])},
        check=False,
    )
    assert process.returncode == 9
    resumed = CacheTransaction(root, key())
    assert resumed.state is CacheState.PARTIAL
    leftovers = list((resumed.partial_path / "grid").iterdir())
    assert len(leftovers) == 1 and leftovers[0].name.endswith(".tmp")
    atomic_write_json(resumed.output_path("grid/panel.json"), {"complete": True})
    resumed.commit([("grid/panel.json", 1)])
    files = {path.name for path in resumed.final_path.rglob("*") if path.is_file()}
    assert files == {"identity.json", "receipt.json", "panel.json"}


def test_opening_a_transaction_leaves_the_files_of_a_live_writer_alone(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    writer = staged(tmp_path)
    rename = os.replace
    opened: list[CacheState] = []

    def rename_while_another_run_starts(source: Path, target: Path) -> None:
        monkeypatch.setattr(os, "replace", rename)
        opened.append(CacheTransaction(tmp_path / "cache", key()).state)
        rename(source, target)

    monkeypatch.setattr(os, "replace", rename_while_another_run_starts)
    writer.checkpoint({"completed_chunks": 1})
    assert opened == [CacheState.PARTIAL]
    assert (writer.partial_path / "progress.json").is_file()


@pytest.mark.parametrize("action", ["output", "checkpoint", "commit"])
def test_a_second_writer_cannot_damage_a_committed_cache(tmp_path: Path, action: str) -> None:
    first = staged(tmp_path, data=b"first")
    second = CacheTransaction(tmp_path / "cache", key())
    committed = first.commit([("data", 1)])
    if action == "commit":
        assert second.commit([("data", 1)]) == committed
    else:
        with pytest.raises(CacheIntegrityError, match="immutable"):
            second.output_path("other") if action == "output" else second.checkpoint({})
    assert second.state is CacheState.COMMITTED
    assert second.work_path == first.final_path
    assert not first.partial_path.exists()
    assert CacheTransaction(tmp_path / "cache", key()).state is CacheState.COMMITTED


def test_a_valid_committed_cache_wins_over_leftover_staging(tmp_path: Path) -> None:
    transaction = staged(tmp_path, data=b"x")
    transaction.commit([("data", 1)])
    leftover = transaction.partial_path / "grid"
    leftover.mkdir(parents=True)
    (leftover / "late.bin").write_bytes(b"written after the commit")
    assert CacheTransaction(tmp_path / "cache", key()).state is CacheState.COMMITTED
    assert not transaction.partial_path.exists()

    # Staging is discarded only for a valid cache; a damaged one is reported and nothing deleted.
    leftover.mkdir(parents=True)
    (transaction.final_path / "data").write_bytes(b"y")
    with pytest.raises(CacheIntegrityError, match="corruption"):
        CacheTransaction(tmp_path / "cache", key())
    assert leftover.is_dir()


def test_a_cache_under_another_name_is_rejected(tmp_path: Path) -> None:
    transaction = staged(tmp_path, data=b"x")
    transaction.commit([("data", 1)])
    renamed = transaction.final_path.rename(tmp_path / "cache" / ("0" * 64))
    with pytest.raises(CacheIntegrityError, match="identity mismatch"):
        validate_cache_directory(renamed, key())


def test_promotion_waits_for_a_reader_and_syncs_the_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    transaction = staged(tmp_path, data=b"x")
    rename = os.replace
    refusals = [PermissionError("held open by a reader")] * 2
    synced: list[Path] = []

    def busy(source: Path, target: Path) -> None:
        if Path(target) == transaction.final_path and refusals:
            raise refusals.pop()
        rename(source, target)

    monkeypatch.setattr(os, "replace", busy)
    monkeypatch.setattr(atomic.time, "sleep", lambda _seconds: None)
    monkeypatch.setattr(atomic, "fsync_directory", synced.append)
    transaction.commit([("data", 1)])
    assert refusals == [] and transaction.state is CacheState.COMMITTED
    assert synced[-1] == transaction.root


@pytest.mark.parametrize("receipt_staged", [False, True])
def test_losing_the_race_for_the_promotion_is_not_an_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, receipt_staged: bool
) -> None:
    transaction = staged(tmp_path, data=b"x")
    if receipt_staged:
        with pytest.raises(RuntimeError, match="injected_crash"):
            transaction.commit([("data", 1)], crash_before_promote=True)
    rename = os.replace

    def another_writer_is_faster(source: Path, target: Path) -> None:
        rename(source, target)
        if Path(target) == transaction.final_path:
            raise FileNotFoundError("the staging directory is gone")

    monkeypatch.setattr(os, "replace", another_writer_is_faster)
    if receipt_staged:
        transaction = CacheTransaction(tmp_path / "cache", key())
    else:
        transaction.commit([("data", 1)])
    assert transaction.state is CacheState.COMMITTED


def test_staged_files_without_an_identity_are_not_adopted(tmp_path: Path) -> None:
    staging = tmp_path / "cache" / f".{key().digest}.partial"
    staging.mkdir(parents=True)
    (staging / "data").write_bytes(b"of unknown origin")
    with pytest.raises(CacheIntegrityError, match=r"identity\.json"):
        CacheTransaction(tmp_path / "cache", key())


def test_rejected_commit_leaves_the_staging_directory_usable(tmp_path: Path) -> None:
    transaction = staged(tmp_path, data=b"x")
    for outputs, message in (
        ([], "at least one"),
        ([("data", 1), ("data", 1)], "duplicate"),
        ([("missing", 1)], "does not exist"),
    ):
        with pytest.raises(CacheIntegrityError, match=message):
            transaction.commit(outputs)
        assert not (transaction.partial_path / "receipt.json").exists()
    resumed = CacheTransaction(tmp_path / "cache", key())
    assert resumed.state is CacheState.PARTIAL
    resumed.commit([("data", 1)])
    assert resumed.state is CacheState.COMMITTED


def test_unlisted_files_are_neither_promoted_nor_accepted(tmp_path: Path) -> None:
    transaction = staged(tmp_path, data=b"x")
    leftover = transaction.output_path("grid/chunk-2.bin")
    leftover.write_bytes(b"from a crashed run")
    with pytest.raises(CacheIntegrityError, match=r"unlisted files: grid/chunk-2\.bin"):
        transaction.commit([("data", 1)])
    leftover.unlink()
    transaction.commit([("data", 1)])
    (transaction.final_path / "added.bin").write_bytes(b"later")
    with pytest.raises(CacheIntegrityError, match=r"unlisted files: added\.bin"):
        validate_cache_directory(transaction.final_path, key())


def _without(name: str) -> bytes:
    value = key().to_dict()
    del value[name]
    return json.dumps(value).encode()


@pytest.mark.parametrize(
    "content",
    [
        b"",
        b"[]",
        b"\xff\xfe{}",
        b'{"source_artifacts": NaN}',
        *(_without(name) for name in key().to_dict()),
        json.dumps({**key().to_dict(), "contract": 1}).encode(),
        json.dumps({**key().to_dict(), "source_artifacts": [1]}).encode(),
        json.dumps({**key().to_dict(), "source_artifacts": [{"size_bytes": 1}]}).encode(),
        json.dumps(
            {
                **key().to_dict(),
                "source_artifacts": [{"logical_name": "a", "sha256": 1, "size_bytes": 1}],
            }
        ).encode(),
        json.dumps({**key().to_dict(), "source_artifacts": [{"size_bytes": "1"}]}).encode(),
    ],
)
def test_malformed_identity_is_an_integrity_error(tmp_path: Path, content: bytes) -> None:
    transaction = staged(tmp_path, data=b"x")
    (transaction.partial_path / "identity.json").write_bytes(content)
    with pytest.raises(CacheIntegrityError):
        transaction.commit([("data", 1)])
    assert not (transaction.partial_path / "receipt.json").exists()
    with pytest.raises(CacheIntegrityError):
        CacheTransaction(tmp_path / "cache", key())
