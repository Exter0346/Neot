from __future__ import annotations

from pathlib import Path

import pytest

from neot.experiments.evidence import (
    RunStatus,
    build_evidence_bundle,
    load_evidence_bundle,
    seal_evidence_bundle,
)
from neot.experiments.lock import (
    AccessMode,
    Allocation,
    ExperimentProtocol,
    ProtocolError,
    ResourceKind,
    authorize_access,
    load_locked_protocol,
    open_official,
    seal_protocol,
)
from neot.experiments.provenance import FileRole, build_file_manifest


def test_raw_to_one_shot_opening_to_evidence_chain(tmp_path: Path) -> None:
    raw = tmp_path / "inputs" / "market.jsonl"
    code = tmp_path / "src" / "evaluate.py"
    config = tmp_path / "configs" / "protocol.json"
    for path, payload in (
        (raw, '{"price":100}\n'),
        (code, "def evaluate(): return 1\n"),
        (config, '{"cost_bps":16}\n'),
    ):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(payload, encoding="utf-8")

    files = build_file_manifest(
        tmp_path,
        {FileRole.INPUT: [raw], FileRole.CODE: [code], FileRole.CONFIG: [config]},
    )
    protocol = ExperimentProtocol(
        "portfolio-example-v1",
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
        ),
        files,
        {"metric": "utility", "seed": 41},
    )
    sealed = seal_protocol(tmp_path, protocol, tmp_path / "locks" / "protocol.json")
    sealed = load_locked_protocol(tmp_path, sealed.lock_path)

    with pytest.raises(ProtocolError):
        authorize_access(
            sealed,
            "official",
            ResourceKind.EVALUATOR,
            openings_root=tmp_path / "openings",
        )
    marker = open_official(
        sealed,
        "official",
        openings_root=tmp_path / "openings",
        opened_at_utc="2026-03-01T00:00:00Z",
    )
    authorize_access(
        sealed,
        "official",
        ResourceKind.EVALUATOR,
        openings_root=tmp_path / "openings",
    )

    metrics = tmp_path / "outputs" / "metrics.json"
    metrics.parent.mkdir(parents=True)
    metrics.write_text('{"utility":1.25}\n', encoding="utf-8")
    bundle = build_evidence_bundle(
        tmp_path,
        sealed,
        run_id="official-run",
        requested_status=RunStatus.PASS,
        output_files=[metrics],
        evidence_files=[marker, marker.with_name(f"{marker.name}.sha256")],
    )
    evidence_path = tmp_path / "evidence" / "official-run.json"
    seal_evidence_bundle(bundle, evidence_path)
    assert load_evidence_bundle(tmp_path, evidence_path, sealed).status is RunStatus.PASS

    with pytest.raises(ProtocolError, match="already exists"):
        open_official(
            sealed,
            "official",
            openings_root=tmp_path / "openings",
            opened_at_utc="2026-03-01T00:00:01Z",
        )
