from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path

import pytest

from neot.experiments import provenance
from neot.experiments.evidence import (
    EvidenceError,
    RunStatus,
    build_evidence_bundle,
    load_evidence_bundle,
    seal_evidence_bundle,
)
from neot.experiments.lock import (
    AccessMode,
    Allocation,
    ExperimentProtocol,
    LockedProtocol,
    ProtocolError,
    load_locked_protocol,
    open_official,
    opening_sidecar_path,
    seal_protocol,
)
from neot.experiments.provenance import (
    FileRole,
    ImmutableWriteError,
    build_file_manifest,
    canonical_json_bytes,
    sha256_bytes,
)


def after_boundary() -> datetime:
    return datetime(2026, 3, 1, tzinfo=UTC)


def locked_protocol(tmp_path: Path, *, seed: int = 1) -> LockedProtocol:
    tmp_path.mkdir(exist_ok=True)
    source = tmp_path / "source.py"
    source.write_text("VALUE = 1\n", encoding="utf-8")
    manifest = build_file_manifest(tmp_path, {FileRole.CODE: [source]})
    protocol = ExperimentProtocol(
        "evidence-test",
        (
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
        manifest,
        {"seed": seed},
    )
    return seal_protocol(tmp_path, protocol, tmp_path / "protocol.json", clock=after_boundary)


def write_output(tmp_path: Path) -> Path:
    output = tmp_path / "metrics.json"
    output.write_text('{"score":1}', encoding="utf-8")
    return output


def test_integrity_error_forces_invalid_run(tmp_path: Path) -> None:
    locked = locked_protocol(tmp_path)
    output = write_output(tmp_path)
    bundle = build_evidence_bundle(
        tmp_path,
        locked,
        run_id="run-1",
        requested_status=RunStatus.PASS,
        evaluated_roles=["fit"],
        output_files=[output],
        integrity_errors=["allocation mismatch"],
    )
    assert bundle.status is RunStatus.INVALID_RUN
    assert bundle.requested_status is RunStatus.PASS


def test_valid_scientific_fail_remains_fail(tmp_path: Path) -> None:
    locked = locked_protocol(tmp_path)
    bundle = build_evidence_bundle(
        tmp_path,
        locked,
        run_id="run-2",
        requested_status=RunStatus.FAIL,
        evaluated_roles=["fit"],
    )
    assert bundle.status is RunStatus.FAIL
    assert not bundle.integrity_errors


def test_explicit_invalid_run_requires_reason(tmp_path: Path) -> None:
    locked = locked_protocol(tmp_path)
    with pytest.raises(EvidenceError, match="requires"):
        build_evidence_bundle(
            tmp_path,
            locked,
            run_id="run-3",
            requested_status=RunStatus.INVALID_RUN,
            evaluated_roles=["fit"],
        )


def test_evidence_rebuild_is_deterministic(tmp_path: Path) -> None:
    locked = locked_protocol(tmp_path)
    output = write_output(tmp_path)
    first = build_evidence_bundle(
        tmp_path,
        locked,
        run_id="run-4",
        requested_status=RunStatus.PASS,
        evaluated_roles=["fit"],
        output_files=[output],
    )
    second = build_evidence_bundle(
        tmp_path,
        locked,
        run_id="run-4",
        requested_status=RunStatus.PASS,
        evaluated_roles=["fit"],
        output_files=[output],
    )
    assert canonical_json_bytes(first.to_dict()) == canonical_json_bytes(second.to_dict())


def test_sealed_evidence_detects_output_mutation(tmp_path: Path) -> None:
    locked = locked_protocol(tmp_path)
    output = write_output(tmp_path)
    bundle = build_evidence_bundle(
        tmp_path,
        locked,
        run_id="run-5",
        requested_status=RunStatus.PASS,
        evaluated_roles=["fit"],
        output_files=[output],
    )
    evidence_path = tmp_path / "evidence" / "run-5.json"
    seal_evidence_bundle(bundle, evidence_path)
    assert load_evidence_bundle(tmp_path, evidence_path, locked) == bundle
    output.write_text('{"score":9}', encoding="utf-8")
    with pytest.raises(EvidenceError, match="mismatch"):
        load_evidence_bundle(tmp_path, evidence_path, locked)


def test_evidence_file_tamper_is_detected(tmp_path: Path) -> None:
    locked = locked_protocol(tmp_path)
    bundle = build_evidence_bundle(
        tmp_path,
        locked,
        run_id="run-6",
        requested_status=RunStatus.FAIL,
        evaluated_roles=["fit"],
    )
    evidence_path = tmp_path / "evidence.json"
    seal_evidence_bundle(bundle, evidence_path)
    evidence_path.write_bytes(evidence_path.read_bytes() + b" ")
    with pytest.raises(EvidenceError, match="hash"):
        load_evidence_bundle(tmp_path, evidence_path, locked)


def test_evidence_records_the_marker_of_every_sealed_role(tmp_path: Path) -> None:
    locked = locked_protocol(tmp_path)
    marker = open_official(locked, "official")
    bundle = build_evidence_bundle(
        tmp_path,
        locked,
        run_id="official-1",
        requested_status=RunStatus.PASS,
        evaluated_roles=["official", "fit"],
        output_files=[write_output(tmp_path)],
    )
    assert bundle.status is RunStatus.PASS
    assert bundle.evaluated_roles == ("fit", "official")
    assert bundle.opening_sha256 == {"official": sha256_bytes(marker.read_bytes())}
    path = tmp_path / "evidence.json"
    seal_evidence_bundle(bundle, path)
    assert load_evidence_bundle(tmp_path, path, locked) == bundle


@pytest.mark.parametrize("role", ["official", "prospective"])
@pytest.mark.parametrize("requested", [RunStatus.PASS, RunStatus.FAIL])
def test_unopened_or_protected_role_forces_invalid_run(
    tmp_path: Path, role: str, requested: RunStatus
) -> None:
    locked = locked_protocol(tmp_path)
    bundle = build_evidence_bundle(
        tmp_path,
        locked,
        run_id="unopened",
        requested_status=requested,
        evaluated_roles=["fit", role],
        output_files=[write_output(tmp_path)],
    )
    assert bundle.status is RunStatus.INVALID_RUN
    assert role in bundle.integrity_errors[0]
    path = tmp_path / "evidence.json"
    seal_evidence_bundle(bundle, path)
    assert load_evidence_bundle(tmp_path, path, locked).status is RunStatus.INVALID_RUN


def test_hand_made_pass_without_an_opening_does_not_load(tmp_path: Path) -> None:
    locked = locked_protocol(tmp_path)
    honest = build_evidence_bundle(
        tmp_path,
        locked,
        run_id="forged",
        requested_status=RunStatus.PASS,
        evaluated_roles=["fit"],
        output_files=[write_output(tmp_path)],
    )
    path = tmp_path / "evidence.json"
    seal_evidence_bundle(replace(honest, evaluated_roles=("fit", "official")), path)
    with pytest.raises(EvidenceError, match="without a valid opening"):
        load_evidence_bundle(tmp_path, path, locked)


def test_deleted_and_repeated_opening_contradicts_existing_evidence(tmp_path: Path) -> None:
    locked = locked_protocol(tmp_path)
    marker = open_official(locked, "official")
    bundle = build_evidence_bundle(
        tmp_path,
        locked,
        run_id="first",
        requested_status=RunStatus.FAIL,
        evaluated_roles=["official"],
    )
    path = tmp_path / "evidence.json"
    seal_evidence_bundle(bundle, path)

    marker.unlink()
    opening_sidecar_path(locked, "official").unlink()
    with pytest.raises(EvidenceError, match="without a valid opening"):
        load_evidence_bundle(tmp_path, path, locked)
    # Same lock and same clock reading, yet the second marker is not the recorded one.
    open_official(locked, "official")
    with pytest.raises(EvidenceError, match="differs"):
        load_evidence_bundle(tmp_path, path, locked)


def test_pass_needs_an_artifact_and_a_result_needs_a_role(tmp_path: Path) -> None:
    locked = locked_protocol(tmp_path)
    with pytest.raises(EvidenceError, match="at least one output"):
        build_evidence_bundle(
            tmp_path,
            locked,
            run_id="empty",
            requested_status=RunStatus.PASS,
            evaluated_roles=["fit"],
        )
    for requested in (RunStatus.PASS, RunStatus.FAIL):
        with pytest.raises(EvidenceError, match="evaluated role"):
            build_evidence_bundle(
                tmp_path,
                locked,
                run_id="no-role",
                requested_status=requested,
                evaluated_roles=[],
                output_files=[write_output(tmp_path)],
            )
    with pytest.raises(ProtocolError, match="unknown allocation"):
        build_evidence_bundle(
            tmp_path,
            locked,
            run_id="unknown-role",
            requested_status=RunStatus.FAIL,
            evaluated_roles=["missing"],
        )


def test_tampering_found_by_a_new_process_is_recorded_as_invalid_run(tmp_path: Path) -> None:
    sealed = locked_protocol(tmp_path)
    (tmp_path / "source.py").write_text("VALUE = 2\n", encoding="utf-8")
    with pytest.raises(ProtocolError, match="mismatch"):
        load_locked_protocol(tmp_path, sealed.lock_path)

    locked = load_locked_protocol(tmp_path, sealed.lock_path, clock=after_boundary, verify=False)
    with pytest.raises(ProtocolError, match="mismatch"):
        open_official(locked, "official")
    bundle = build_evidence_bundle(
        tmp_path,
        locked,
        run_id="tampered",
        requested_status=RunStatus.PASS,
        evaluated_roles=["fit"],
        output_files=[write_output(tmp_path)],
    )
    assert bundle.status is RunStatus.INVALID_RUN
    assert bundle.integrity_errors == (
        "protocol verification failed: sha256 mismatch for source.py",
    )
    path = tmp_path / "evidence.json"
    seal_evidence_bundle(bundle, path)
    assert load_evidence_bundle(tmp_path, path, locked) == bundle


def test_valid_result_does_not_load_once_the_lock_is_broken(tmp_path: Path) -> None:
    locked = locked_protocol(tmp_path)
    bundle = build_evidence_bundle(
        tmp_path,
        locked,
        run_id="broken-later",
        requested_status=RunStatus.FAIL,
        evaluated_roles=["fit"],
    )
    path = tmp_path / "evidence.json"
    seal_evidence_bundle(bundle, path)
    (tmp_path / "source.py").write_text("VALUE = 2\n", encoding="utf-8")
    with pytest.raises(ProtocolError, match="mismatch"):
        load_evidence_bundle(tmp_path, path, locked)


def test_evidence_of_another_lock_is_rejected(tmp_path: Path) -> None:
    first = locked_protocol(tmp_path / "first")
    second = locked_protocol(tmp_path / "second", seed=2)
    path = tmp_path / "evidence.json"
    for status, errors in ((RunStatus.FAIL, []), (RunStatus.INVALID_RUN, ["reason"])):
        bundle = build_evidence_bundle(
            first.root,
            first,
            run_id="foreign",
            requested_status=status,
            evaluated_roles=["fit"],
            integrity_errors=errors,
        )
        target = path.with_name(f"{status.value}.json")
        seal_evidence_bundle(bundle, target)
        assert load_evidence_bundle(first.root, target, first) == bundle
        with pytest.raises(ProtocolError, match="different immutable protocol"):
            load_evidence_bundle(second.root, target, second)


def test_sealed_evidence_is_never_replaced_and_survives_a_crash(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    locked = locked_protocol(tmp_path)
    bundle = build_evidence_bundle(
        tmp_path,
        locked,
        run_id="crash",
        requested_status=RunStatus.FAIL,
        evaluated_roles=["fit"],
    )
    path = tmp_path / "evidence.json"
    real = provenance.create_immutable_file

    def crash_before_sidecar(target: Path, payload: bytes) -> None:
        if target.name.endswith(".sha256"):
            raise ImmutableWriteError("simulated crash")
        real(target, payload)

    monkeypatch.setattr(provenance, "create_immutable_file", crash_before_sidecar)
    with pytest.raises(EvidenceError, match="simulated"):
        seal_evidence_bundle(bundle, path)
    monkeypatch.undo()
    with pytest.raises(EvidenceError, match="sidecar"):
        load_evidence_bundle(tmp_path, path, locked)
    with pytest.raises(EvidenceError, match="different content"):
        seal_evidence_bundle(replace(bundle, run_id="other"), path)
    seal_evidence_bundle(bundle, path)
    assert load_evidence_bundle(tmp_path, path, locked) == bundle
    with pytest.raises(EvidenceError, match="already exists"):
        seal_evidence_bundle(bundle, path)


def test_missing_evidence_file_is_an_evidence_error(tmp_path: Path) -> None:
    locked = locked_protocol(tmp_path)
    with pytest.raises(EvidenceError):
        load_evidence_bundle(tmp_path, tmp_path / "absent.json", locked)
