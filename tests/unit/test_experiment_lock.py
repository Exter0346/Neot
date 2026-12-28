from __future__ import annotations

import json
import shutil
from collections.abc import Callable
from dataclasses import replace
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path

import pytest

import neot.experiments
from neot.experiments import lock, provenance
from neot.experiments.lock import (
    AccessMode,
    Allocation,
    ExperimentProtocol,
    LockedProtocol,
    ProtocolError,
    ResourceKind,
    authorize_access,
    load_locked_protocol,
    open_official,
    opening_marker_path,
    opening_sidecar_path,
    seal_protocol,
    validate_opening,
)
from neot.experiments.provenance import (
    FileManifest,
    FileRole,
    ImmutableWriteError,
    build_file_manifest,
    canonical_json_bytes,
    capture_environment,
    sha256_bytes,
)

BOUNDARY = datetime(2026, 3, 1, tzinfo=UTC)


def at(moment: datetime) -> Callable[[], datetime]:
    return lambda: moment


AFTER_BOUNDARY = at(BOUNDARY)


def write(path: Path, value: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(value, encoding="utf-8")
    return path


def make_protocol(root: Path) -> ExperimentProtocol:
    data = write(root / "data" / "fit.csv", "x\n1\n")
    code = write(root / "src" / "pipeline.py", "VALUE = 1\n")
    config = write(root / "config" / "trial.json", '{"seed":11}\n')
    files = build_file_manifest(
        root,
        {FileRole.INPUT: [data], FileRole.CODE: [code], FileRole.CONFIG: [config]},
    )
    return ExperimentProtocol(
        protocol_id="generic-trial-v1",
        allocations=(
            Allocation(
                "fit",
                "2026-01-01T00:00:00Z",
                "2026-02-01T00:00:00Z",
                AccessMode.DEVELOPMENT,
            ),
            Allocation(
                "official",
                "2026-02-01T00:00:00Z",
                "2026-03-01T00:00:00Z",
                AccessMode.SEALED,
            ),
            Allocation(
                "prospective",
                "2026-03-01T00:00:00Z",
                "2026-04-01T00:00:00Z",
                AccessMode.PROTECTED,
            ),
        ),
        files=files,
        config={"cost_bps": 16, "policy": {"one_position": True}},
    )


def seal(
    root: Path,
    *,
    clock: Callable[[], datetime] = AFTER_BOUNDARY,
    config: dict[str, provenance.JsonValue] | None = None,
) -> LockedProtocol:
    protocol = make_protocol(root)
    if config is not None:
        protocol = replace(protocol, config=config)
    return seal_protocol(root, protocol, root / "protocol.json", clock=clock)


def fail_second_immutable_write(monkeypatch: pytest.MonkeyPatch) -> None:
    """Stop between the two files of a sealed pair, as a crash would."""

    real = provenance.create_immutable_file
    written: list[Path] = []

    def create(path: Path, payload: bytes) -> None:
        if written:
            raise ImmutableWriteError("simulated crash")
        real(path, payload)
        written.append(path)

    monkeypatch.setattr(provenance, "create_immutable_file", create)


def test_allocation_overlap_is_rejected() -> None:
    with pytest.raises(ProtocolError, match="overlap"):
        ExperimentProtocol(
            protocol_id="overlap",
            allocations=(
                Allocation(
                    "first",
                    "2026-01-01T00:00:00Z",
                    "2026-02-02T00:00:00Z",
                    AccessMode.DEVELOPMENT,
                ),
                Allocation(
                    "second",
                    "2026-02-01T00:00:00Z",
                    "2026-03-01T00:00:00Z",
                    AccessMode.SEALED,
                ),
            ),
            files=build_file_manifest(Path.cwd(), {}),
            config={},
        )


def test_allocation_order_and_role_uniqueness_are_enforced() -> None:
    empty = build_file_manifest(Path.cwd(), {})
    late = Allocation("same", "2026-02-01T00:00:00Z", "2026-03-01T00:00:00Z", AccessMode.SEALED)
    early = Allocation(
        "same", "2026-01-01T00:00:00Z", "2026-02-01T00:00:00Z", AccessMode.DEVELOPMENT
    )
    with pytest.raises(ProtocolError, match="chronological"):
        ExperimentProtocol("bad-order", (late, early), empty, {})
    with pytest.raises(ProtocolError, match="unique"):
        ExperimentProtocol("bad-role", (early, late), empty, {})


def test_lock_rebuild_is_deterministic(tmp_path: Path) -> None:
    protocol = make_protocol(tmp_path)
    first = canonical_json_bytes(protocol.to_dict())
    rebuilt = ExperimentProtocol.from_mapping(protocol.to_dict())
    assert canonical_json_bytes(rebuilt.to_dict()) == first


def test_seal_load_and_exact_file_verification(tmp_path: Path) -> None:
    protocol = make_protocol(tmp_path)
    locked = seal_protocol(tmp_path, protocol, tmp_path / "locks" / "protocol.json")
    loaded = load_locked_protocol(tmp_path, locked.lock_path)
    assert loaded.sha256 == locked.sha256
    assert loaded.protocol == protocol


def test_protocol_lock_tamper_is_detected(tmp_path: Path) -> None:
    locked = seal_protocol(tmp_path, make_protocol(tmp_path), tmp_path / "protocol.json")
    locked.lock_path.write_bytes(locked.lock_path.read_bytes() + b" ")
    with pytest.raises(ProtocolError, match="hash"):
        load_locked_protocol(tmp_path, locked.lock_path)


def test_premature_labels_and_evaluator_access_are_denied(tmp_path: Path) -> None:
    locked = seal(tmp_path)
    authorize_access(locked, "official", ResourceKind.INPUT)
    for resource in (ResourceKind.LABELS, ResourceKind.EVALUATOR):
        with pytest.raises(ProtocolError, match="absent"):
            authorize_access(locked, "official", resource)


def test_official_opening_is_one_shot_and_tamper_evident(tmp_path: Path) -> None:
    locked = seal(tmp_path)
    marker = open_official(locked, "official", opened_at_utc="2026-03-01T00:00:00Z")
    assert marker == tmp_path / "openings/generic-trial-v1/official.official-opening.json"
    authorize_access(locked, "official", ResourceKind.LABELS)
    before = marker.read_bytes()
    with pytest.raises(ProtocolError, match="already exists"):
        open_official(locked, "official")
    assert marker.read_bytes() == before
    marker.write_bytes(before + b" ")
    with pytest.raises(ProtocolError, match="mutated"):
        validate_opening(locked, "official")


@pytest.mark.parametrize(
    ("now", "declared", "message"),
    [
        (BOUNDARY - timedelta(seconds=1), None, "before"),
        # The allocation has not ended, whatever time the caller declares.
        (BOUNDARY - timedelta(seconds=1), "2026-03-01T00:00:00Z", "before"),
        (BOUNDARY + timedelta(days=1), "2026-02-28T23:59:59Z", "before"),
        (BOUNDARY + timedelta(days=1), "2026-03-02T00:00:01Z", "future"),
    ],
)
def test_opening_time_is_checked_against_the_clock(
    tmp_path: Path, now: datetime, declared: str | None, message: str
) -> None:
    locked = seal(tmp_path, clock=at(now))
    with pytest.raises(ProtocolError, match=message):
        open_official(locked, "official", opened_at_utc=declared)
    assert not (tmp_path / "openings").exists()
    assert not opening_sidecar_path(locked, "official").exists()


def test_default_clock_is_the_real_one(tmp_path: Path) -> None:
    protocol = make_protocol(tmp_path)
    future = replace(protocol.allocations[1], end_utc_exclusive="9998-01-01T00:00:00Z")
    protocol = replace(protocol, allocations=(protocol.allocations[0], future))
    locked = seal_protocol(tmp_path, protocol, tmp_path / "protocol.json")
    with pytest.raises(ProtocolError, match="before"):
        open_official(locked, "official", opened_at_utc="9998-01-01T00:00:00Z")


def test_marker_records_declared_and_actual_time(tmp_path: Path) -> None:
    now = datetime(2026, 3, 2, 3, 4, 5, 999, tzinfo=timezone(timedelta(hours=2)))
    locked = seal(tmp_path, clock=at(now))
    marker = open_official(locked, "official", opened_at_utc="2026-03-01T00:00:00Z")
    body = json.loads(marker.read_text(encoding="utf-8"))
    assert body["opened_at_utc"] == "2026-03-01T00:00:00Z"
    assert body["recorded_at_utc"] == "2026-03-02T01:04:05Z"


def test_marker_records_whether_the_system_clock_was_used(tmp_path: Path) -> None:
    supplied = open_official(seal(tmp_path / "supplied"), "official")
    assert json.loads(supplied.read_bytes())["system_clock"] is False
    past = Allocation("official", "2020-01-01T00:00:00Z", "2020-02-01T00:00:00Z", AccessMode.SEALED)
    protocol = replace(make_protocol(tmp_path), allocations=(past,))
    seal_protocol(tmp_path, protocol, tmp_path / "protocol.json")
    system = load_locked_protocol(tmp_path, tmp_path / "protocol.json")
    assert json.loads(open_official(system, "official").read_bytes())["system_clock"] is True


def test_naive_clock_is_rejected(tmp_path: Path) -> None:
    locked = seal(tmp_path, clock=at(datetime(2026, 3, 2)))
    with pytest.raises(ProtocolError, match="timezone-aware"):
        open_official(locked, "official")


def test_marker_written_by_a_fast_clock_gives_no_access(tmp_path: Path) -> None:
    early = seal(tmp_path, clock=at(BOUNDARY - timedelta(days=30)))
    open_official(replace(early, clock=at(BOUNDARY)), "official")
    with pytest.raises(ProtocolError, match="future"):
        authorize_access(early, "official", ResourceKind.LABELS)


def test_openings_location_is_sealed_and_shared_by_all_loads(tmp_path: Path) -> None:
    protocol = replace(make_protocol(tmp_path), openings_dir="audit/openings")
    locked = seal_protocol(tmp_path, protocol, tmp_path / "protocol.json", clock=at(BOUNDARY))
    marker = open_official(locked, "official")
    assert marker.is_relative_to(tmp_path / "audit" / "openings")
    reloaded = load_locked_protocol(tmp_path, locked.lock_path, clock=at(BOUNDARY))
    assert validate_opening(reloaded, "official") == sha256_bytes(marker.read_bytes())
    with pytest.raises(ProtocolError, match="already exists"):
        open_official(reloaded, "official")
    moved = replace(locked, protocol=replace(protocol, openings_dir="elsewhere"))
    with pytest.raises(ProtocolError, match="mutated"):
        open_official(moved, "official")
    assert not (tmp_path / "elsewhere").exists()


def test_emptied_openings_directory_does_not_allow_a_second_opening(tmp_path: Path) -> None:
    locked = seal(tmp_path)
    open_official(locked, "official")
    shutil.rmtree(tmp_path / "openings")
    with pytest.raises(ProtocolError, match=r"already exists .* marker is missing"):
        open_official(locked, "official")
    with pytest.raises(ProtocolError, match="absent"):
        authorize_access(locked, "official", ResourceKind.LABELS)


@pytest.mark.parametrize("name", ["copy/protocol.json", "protocol2.json"])
@pytest.mark.parametrize("lost", ["nothing", "marker", "directory"])
def test_copied_lock_file_does_not_allow_a_second_opening(
    tmp_path: Path, name: str, lost: str
) -> None:
    locked = seal(tmp_path)
    marker = open_official(locked, "official")
    copy = tmp_path / name
    copy.parent.mkdir(exist_ok=True)
    shutil.copy(locked.lock_path, copy)
    shutil.copy(locked.sha256_path, lock.lock_sidecar_path(copy))
    other = load_locked_protocol(tmp_path, copy, clock=at(BOUNDARY + timedelta(days=5)))
    if lost == "nothing":
        assert validate_opening(other, "official") == validate_opening(locked, "official")
    elif lost == "marker":
        marker.unlink()
    else:
        shutil.rmtree(tmp_path / "openings")
    with pytest.raises(ProtocolError, match="already exists"):
        open_official(other, "official")
    if lost != "nothing":
        assert not marker.exists()
        with pytest.raises(ProtocolError, match="absent"):
            authorize_access(other, "official", ResourceKind.LABELS)


def test_lock_sealed_under_a_second_name_shares_the_opening(tmp_path: Path) -> None:
    locked = seal(tmp_path)
    marker = open_official(locked, "official")
    marker.unlink()
    second = seal_protocol(
        tmp_path, locked.protocol, tmp_path / "second.json", clock=at(BOUNDARY + timedelta(days=5))
    )
    with pytest.raises(ProtocolError, match="already exists"):
        open_official(second, "official")


def test_interrupted_opening_is_completed_with_its_original_marker(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    locked = seal(tmp_path)
    fail_second_immutable_write(monkeypatch)
    with pytest.raises(ProtocolError, match="simulated"):
        open_official(locked, "official")
    monkeypatch.undo()
    marker = opening_marker_path(locked, "official")
    before = marker.read_bytes()
    with pytest.raises(ProtocolError, match="incomplete"):
        authorize_access(locked, "official", ResourceKind.LABELS)

    later = replace(locked, clock=at(BOUNDARY + timedelta(days=1)))
    assert open_official(later, "official").read_bytes() == before
    authorize_access(later, "official", ResourceKind.LABELS)
    with pytest.raises(ProtocolError, match="already exists"):
        open_official(later, "official")


@pytest.mark.parametrize("payload", [b"{", b"[]", b'{"schema":"neot/official-opening/v2"}'])
def test_foreign_file_at_the_marker_path_is_not_completed(tmp_path: Path, payload: bytes) -> None:
    locked = seal(tmp_path)
    marker = opening_marker_path(locked, "official")
    marker.parent.mkdir(parents=True)
    marker.write_bytes(payload)
    with pytest.raises(ProtocolError, match=r"invalid|does not match"):
        open_official(locked, "official")
    assert not opening_sidecar_path(locked, "official").exists()


def test_opening_marker_of_another_lock_is_rejected(tmp_path: Path) -> None:
    first = seal(tmp_path / "first")
    second = seal(tmp_path / "second", config={"cost_bps": 17})
    assert first.sha256 != second.sha256
    foreign = open_official(first, "official")
    marker = opening_marker_path(second, "official")
    marker.parent.mkdir(parents=True)
    shutil.copy(foreign, marker)
    with pytest.raises(ProtocolError, match="does not match"):
        open_official(second, "official")
    sidecar = opening_sidecar_path(second, "official")
    sidecar.parent.mkdir(parents=True)
    shutil.copy(opening_sidecar_path(first, "official"), sidecar)
    with pytest.raises(ProtocolError, match="does not match"):
        authorize_access(second, "official", ResourceKind.LABELS)


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"opened_at_utc": "2026-02-28T23:59:59Z"}, "before"),
        ({"opened_at_utc": "2026-03-01T00:00:01Z"}, "future"),
        ({"recorded_at_utc": "2026-03-01T00:00:01Z"}, "future"),
        ({"opened_at_utc": 5}, "does not match"),
        ({"opening_id": "x"}, "does not match"),
        ({"system_clock": "true"}, "does not match"),
        ({"extra": "field"}, "does not match"),
    ],
)
def test_forged_marker_content_is_rejected(
    tmp_path: Path, change: dict[str, object], message: str
) -> None:
    locked = seal(tmp_path)
    marker = open_official(locked, "official")
    forged = canonical_json_bytes({**json.loads(marker.read_bytes()), **change})
    marker.write_bytes(forged)
    sidecar = opening_sidecar_path(locked, "official")
    sidecar.write_text(f"{sha256_bytes(forged)}\n", encoding="ascii")
    with pytest.raises(ProtocolError, match=message):
        validate_opening(locked, "official")


def test_only_a_sealed_allocation_can_open(tmp_path: Path) -> None:
    locked = seal(tmp_path)
    for role in ("fit", "prospective"):
        with pytest.raises(ProtocolError, match="only for a sealed"):
            open_official(locked, role)
    with pytest.raises(ProtocolError, match="unknown allocation"):
        open_official(locked, "missing")


def test_protected_allocation_denies_every_resource(tmp_path: Path) -> None:
    locked = seal(tmp_path)
    for resource in ResourceKind:
        with pytest.raises(ProtocolError, match="protected"):
            authorize_access(locked, "prospective", resource)


def test_protocol_fails_after_exact_manifest_input_mutation(tmp_path: Path) -> None:
    locked = seal_protocol(tmp_path, make_protocol(tmp_path), tmp_path / "protocol.json")
    (tmp_path / "data" / "fit.csv").write_text("x\n9\n", encoding="utf-8")
    with pytest.raises(ProtocolError, match="sha256 mismatch"):
        locked.verify()


def test_verify_checks_lock_and_sidecar_on_disk(tmp_path: Path) -> None:
    locked = seal(tmp_path)
    original = locked.lock_path.read_bytes()
    changed = replace(locked.protocol, config={"cost_bps": 0})
    forged = canonical_json_bytes(changed.to_dict())

    locked.lock_path.write_bytes(forged)
    with pytest.raises(ProtocolError, match="mutated"):
        locked.verify()
    locked.lock_path.write_bytes(original)
    locked.verify()

    locked.sha256_path.write_text(f"{sha256_bytes(forged)}\n", encoding="ascii")
    with pytest.raises(ProtocolError, match="mutated"):
        locked.verify()


@pytest.mark.parametrize("name", ["data/fit.csv", "protocol.json", "protocol.json.sha256"])
def test_missing_sealed_lock_or_sidecar_file_is_a_protocol_error(tmp_path: Path, name: str) -> None:
    locked = seal(tmp_path)
    (tmp_path / name).unlink()
    with pytest.raises(ProtocolError):
        locked.verify()
    with pytest.raises(ProtocolError):
        load_locked_protocol(tmp_path, locked.lock_path)


def test_sealing_opening_and_access_verify_the_files_first(tmp_path: Path) -> None:
    protocol = make_protocol(tmp_path)
    source = tmp_path / "src" / "pipeline.py"
    source.write_text("VALUE = 2\n", encoding="utf-8")
    with pytest.raises(ProtocolError, match="mismatch"):
        seal_protocol(tmp_path, protocol, tmp_path / "protocol.json")
    assert not (tmp_path / "protocol.json").exists()

    write(source, "VALUE = 1\n")
    locked = seal_protocol(
        tmp_path, make_protocol(tmp_path), tmp_path / "protocol.json", clock=at(BOUNDARY)
    )
    write(source, "VALUE = 2\n")
    with pytest.raises(ProtocolError, match="mismatch"):
        open_official(locked, "official")
    assert not (tmp_path / "openings").exists()
    with pytest.raises(ProtocolError, match="mismatch"):
        authorize_access(locked, "fit", ResourceKind.INPUT)


def test_interrupted_seal_is_completed_only_by_the_same_protocol(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    protocol = make_protocol(tmp_path)
    path = tmp_path / "locks" / "protocol.json"
    fail_second_immutable_write(monkeypatch)
    with pytest.raises(ProtocolError, match="simulated"):
        seal_protocol(tmp_path, protocol, path)
    monkeypatch.undo()
    assert path.exists()
    with pytest.raises(ProtocolError, match="sidecar"):
        load_locked_protocol(tmp_path, path)
    with pytest.raises(ProtocolError, match="different content"):
        seal_protocol(tmp_path, replace(protocol, config={}), path)

    locked = seal_protocol(tmp_path, protocol, path)
    assert load_locked_protocol(tmp_path, path).sha256 == locked.sha256
    with pytest.raises(ProtocolError, match="already exists"):
        seal_protocol(tmp_path, protocol, path)


def test_sidecar_without_a_lock_is_not_sealed_again(tmp_path: Path) -> None:
    locked = seal(tmp_path)
    locked.lock_path.unlink()
    with pytest.raises(ProtocolError, match="already exists"):
        seal_protocol(tmp_path, locked.protocol, locked.lock_path)


def test_empty_file_manifest_cannot_be_sealed(tmp_path: Path) -> None:
    protocol = replace(make_protocol(tmp_path), files=FileManifest(()))
    with pytest.raises(ProtocolError, match="empty file manifest"):
        seal_protocol(tmp_path, protocol, tmp_path / "protocol.json")


def test_exact_directory_rejects_unlisted_files_and_ignores_bytecode(tmp_path: Path) -> None:
    protocol = replace(make_protocol(tmp_path), exact_directories=("src",))
    locked = seal_protocol(tmp_path, protocol, tmp_path / "protocol.json")
    write(tmp_path / "src" / "__pycache__" / "pipeline.cpython-311.pyc", "bytecode")
    write(tmp_path / "notes.txt", "outside the exact directory")
    load_locked_protocol(tmp_path, locked.lock_path)

    extra = write(tmp_path / "src" / "nested" / "helper.py", "VALUE = 2\n")
    with pytest.raises(ProtocolError, match=r"unlisted file .*src/nested/helper\.py"):
        locked.verify()
    with pytest.raises(ProtocolError, match="unlisted"):
        load_locked_protocol(tmp_path, locked.lock_path)
    extra.unlink()
    locked.verify()
    shutil.rmtree(tmp_path / "src")
    with pytest.raises(ProtocolError):
        locked.verify()


def test_exact_directory_cannot_hold_the_lock_or_the_openings(tmp_path: Path) -> None:
    protocol = make_protocol(tmp_path)
    with pytest.raises(ProtocolError, match="openings cannot be inside"):
        replace(protocol, openings_dir="src/openings", exact_directories=("src",))
    with pytest.raises(ProtocolError, match="openings cannot be inside"):
        replace(protocol, exact_directories=("openings/generic-trial-v1",))
    with pytest.raises(ProtocolError, match="openings cannot be inside"):
        replace(protocol, exact_directories=("openings-sidecars",))
    exact = replace(protocol, exact_directories=("src",))
    with pytest.raises(ProtocolError, match="lock cannot be inside"):
        seal_protocol(tmp_path, exact, tmp_path / "src" / "protocol.json")


@pytest.mark.parametrize(
    "changes",
    [
        {"openings_dir": "../outside"},
        {"openings_dir": "a\\b"},
        {"exact_directories": ("b", "a")},
        {"exact_directories": ("a", "a")},
        {"exact_directories": ("/a",)},
        {"environment": {"pytest": "1"}},
        {"config": {"name": "\ud800"}},
        {
            "allocations": (
                Allocation(
                    "nul", "2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z", AccessMode.SEALED
                ),
            )
        },
    ],
)
def test_malformed_protocol_values_are_protocol_errors(
    tmp_path: Path, changes: dict[str, object]
) -> None:
    protocol = make_protocol(tmp_path)
    with pytest.raises(ProtocolError):
        replace(protocol, **changes)


def test_environment_binding_detects_interpreter_and_package_changes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    protocol = replace(make_protocol(tmp_path), environment=capture_environment(["pytest"]))
    locked = seal_protocol(tmp_path, protocol, tmp_path / "protocol.json")
    assert load_locked_protocol(tmp_path, locked.lock_path).protocol == protocol
    monkeypatch.setattr(provenance.metadata, "version", lambda _name: "0.0.1")
    with pytest.raises(ProtocolError, match=r"pytest .* is now 0\.0\.1"):
        locked.verify()
    monkeypatch.undo()
    monkeypatch.setattr(provenance.platform, "python_version", lambda: "2.7.18")
    with pytest.raises(ProtocolError, match=r"python .* is now .*2\.7\.18"):
        locked.verify()


def test_package_exports_every_error_it_raises(tmp_path: Path) -> None:
    for name in ("EvidenceError", "ImmutableWriteError", "ProtocolError", "ProvenanceError"):
        assert name in neot.experiments.__all__
        assert issubclass(getattr(neot.experiments, name), neot.experiments.ProvenanceError)
    with pytest.raises(neot.experiments.ProtocolError):
        load_locked_protocol(tmp_path, tmp_path / "missing.json")


def test_older_protocol_schema_is_refused(tmp_path: Path) -> None:
    raw = make_protocol(tmp_path).to_dict()
    with pytest.raises(ProtocolError, match="unsupported protocol schema"):
        ExperimentProtocol.from_mapping({**raw, "schema": "neot/experiment-protocol/v1"})
    del raw["openings_dir"]
    with pytest.raises(ProtocolError, match=lock.PROTOCOL_SCHEMA):
        ExperimentProtocol.from_mapping(raw)


def test_allocation_rejects_non_ascii_digits_and_plain_string_access() -> None:
    with pytest.raises(ProtocolError, match="canonical UTC"):
        Allocation(
            "fit",
            "\u0662\u0660\u0662\u0666-01-01T00:00:00Z",
            "2026-02-01T00:00:00Z",
            AccessMode.DEVELOPMENT,
        )
    with pytest.raises(ProtocolError, match="AccessMode"):
        Allocation(
            "fit",
            "2026-01-01T00:00:00Z",
            "2026-02-01T00:00:00Z",
            "protected",  # type: ignore[arg-type]
        )
