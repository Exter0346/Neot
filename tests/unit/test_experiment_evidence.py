from __future__ import annotations

from pathlib import Path

import pytest

from neot.experiments.evidence import (
    EvidenceError,
    RunStatus,
    build_evidence_bundle,
    load_evidence_bundle,
    seal_evidence_bundle,
)
from neot.experiments.lock import AccessMode, Allocation, ExperimentProtocol, seal_protocol
from neot.experiments.provenance import FileRole, build_file_manifest, canonical_json_bytes


def locked_protocol(tmp_path: Path):  # type: ignore[no-untyped-def]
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
        ),
        manifest,
        {"seed": 1},
    )
    return seal_protocol(tmp_path, protocol, tmp_path / "protocol.json")


def test_integrity_error_forces_invalid_run(tmp_path: Path) -> None:
    locked = locked_protocol(tmp_path)
    output = tmp_path / "metrics.json"
    output.write_text('{"score":1}', encoding="utf-8")
    bundle = build_evidence_bundle(
        tmp_path,
        locked,
        run_id="run-1",
        requested_status=RunStatus.PASS,
        output_files=[output],
        integrity_errors=["allocation mismatch"],
    )
    assert bundle.status is RunStatus.INVALID_RUN
    assert bundle.requested_status is RunStatus.PASS


def test_valid_scientific_fail_remains_fail(tmp_path: Path) -> None:
    locked = locked_protocol(tmp_path)
    bundle = build_evidence_bundle(
        tmp_path, locked, run_id="run-2", requested_status=RunStatus.FAIL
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
        )


def test_evidence_rebuild_is_deterministic(tmp_path: Path) -> None:
    locked = locked_protocol(tmp_path)
    output = tmp_path / "metrics.json"
    output.write_text('{"score":1}', encoding="utf-8")
    first = build_evidence_bundle(
        tmp_path,
        locked,
        run_id="run-4",
        requested_status=RunStatus.PASS,
        output_files=[output],
    )
    second = build_evidence_bundle(
        tmp_path,
        locked,
        run_id="run-4",
        requested_status=RunStatus.PASS,
        output_files=[output],
    )
    assert canonical_json_bytes(first.to_dict()) == canonical_json_bytes(second.to_dict())


def test_sealed_evidence_detects_output_mutation(tmp_path: Path) -> None:
    locked = locked_protocol(tmp_path)
    output = tmp_path / "metrics.json"
    output.write_text('{"score":1}', encoding="utf-8")
    bundle = build_evidence_bundle(
        tmp_path,
        locked,
        run_id="run-5",
        requested_status=RunStatus.PASS,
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
        tmp_path, locked, run_id="run-6", requested_status=RunStatus.FAIL
    )
    evidence_path = tmp_path / "evidence.json"
    seal_evidence_bundle(bundle, evidence_path)
    evidence_path.write_bytes(evidence_path.read_bytes() + b" ")
    with pytest.raises(EvidenceError, match="hash"):
        load_evidence_bundle(tmp_path, evidence_path, locked)
