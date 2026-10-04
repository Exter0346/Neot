from __future__ import annotations

from pathlib import Path

import pytest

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
    validate_opening,
)
from neot.experiments.provenance import FileRole, build_file_manifest, canonical_json_bytes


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
    locked = seal_protocol(tmp_path, make_protocol(tmp_path), tmp_path / "protocol.json")
    openings = tmp_path / "openings"
    authorize_access(locked, "official", ResourceKind.INPUT, openings_root=openings)
    for resource in (ResourceKind.LABELS, ResourceKind.EVALUATOR):
        with pytest.raises(ProtocolError):
            authorize_access(locked, "official", resource, openings_root=openings)


def test_official_opening_is_one_shot_and_tamper_evident(tmp_path: Path) -> None:
    locked = seal_protocol(tmp_path, make_protocol(tmp_path), tmp_path / "protocol.json")
    openings = tmp_path / "openings"
    with pytest.raises(ProtocolError, match="before"):
        open_official(
            locked,
            "official",
            openings_root=openings,
            opened_at_utc="2026-02-28T23:59:59Z",
        )
    marker = open_official(
        locked,
        "official",
        openings_root=openings,
        opened_at_utc="2026-03-01T00:00:00Z",
    )
    authorize_access(locked, "official", ResourceKind.LABELS, openings_root=openings)
    with pytest.raises(ProtocolError, match="already exists"):
        open_official(
            locked,
            "official",
            openings_root=openings,
            opened_at_utc="2026-03-01T00:00:01Z",
        )
    marker.write_bytes(marker.read_bytes() + b" ")
    with pytest.raises(ProtocolError, match="mutated"):
        validate_opening(locked, "official", openings)


def test_protected_allocation_denies_every_resource(tmp_path: Path) -> None:
    locked = seal_protocol(tmp_path, make_protocol(tmp_path), tmp_path / "protocol.json")
    for resource in ResourceKind:
        with pytest.raises(ProtocolError, match="protected"):
            authorize_access(locked, "prospective", resource, openings_root=tmp_path / "openings")


def test_protocol_fails_after_exact_manifest_input_mutation(tmp_path: Path) -> None:
    locked = seal_protocol(tmp_path, make_protocol(tmp_path), tmp_path / "protocol.json")
    (tmp_path / "data" / "fit.csv").write_text("x\n9\n", encoding="utf-8")
    with pytest.raises(ProtocolError, match="sha256 mismatch"):
        locked.verify()
