from __future__ import annotations

import json
from pathlib import Path

import pytest

from neot.experiments.provenance import (
    FileManifest,
    FileRole,
    ProvenanceError,
    build_file_manifest,
    canonical_json_bytes,
    verify_file_manifest,
)


def write(path: Path, value: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(value, encoding="utf-8")
    return path


def test_manifest_is_deterministic_across_input_order(tmp_path: Path) -> None:
    code = write(tmp_path / "src" / "module.py", "VALUE = 1\n")
    config = write(tmp_path / "config.json", '{"seed":7}\n')
    data = write(tmp_path / "input.csv", "x\n1\n")
    first = build_file_manifest(
        tmp_path,
        {FileRole.INPUT: [data], FileRole.CODE: [code], FileRole.CONFIG: [config]},
    )
    second = build_file_manifest(
        tmp_path,
        {FileRole.CONFIG: [config], FileRole.CODE: [code], FileRole.INPUT: [data]},
    )
    assert first == second
    assert first.digest == second.digest
    assert canonical_json_bytes(first.to_dict()) == canonical_json_bytes(second.to_dict())


@pytest.mark.parametrize(
    ("role", "name"),
    [
        (FileRole.CONFIG, "config.json"),
        (FileRole.INPUT, "input.bin"),
        (FileRole.CODE, "model.py"),
    ],
)
def test_manifest_detects_config_input_and_code_mutation(
    tmp_path: Path, role: FileRole, name: str
) -> None:
    target = write(tmp_path / name, "before")
    manifest = build_file_manifest(tmp_path, {role: [target]})
    target.write_text("after", encoding="utf-8")
    with pytest.raises(ProvenanceError, match="mismatch"):
        verify_file_manifest(tmp_path, manifest)


def test_manifest_detects_same_size_mutation(tmp_path: Path) -> None:
    target = write(tmp_path / "input.bin", "ABCD")
    manifest = build_file_manifest(tmp_path, {FileRole.INPUT: [target]})
    target.write_text("WXYZ", encoding="utf-8")
    with pytest.raises(ProvenanceError, match="sha256 mismatch"):
        verify_file_manifest(tmp_path, manifest)


def test_manifest_rejects_duplicate_path_across_roles(tmp_path: Path) -> None:
    target = write(tmp_path / "shared.txt", "content")
    with pytest.raises(ProvenanceError, match="assigned more than once"):
        build_file_manifest(tmp_path, {FileRole.INPUT: [target], FileRole.CODE: [target]})


def test_corrupted_manifest_fails_closed(tmp_path: Path) -> None:
    target = write(tmp_path / "input.txt", "content")
    manifest = build_file_manifest(tmp_path, {FileRole.INPUT: [target]})
    raw = manifest.to_dict()
    assert isinstance(raw["entries"], list)
    raw["entries"].append(dict(raw["entries"][0]))
    with pytest.raises(ProvenanceError, match="duplicate paths"):
        FileManifest.from_mapping(raw)


def test_manifest_rejects_noncanonical_order(tmp_path: Path) -> None:
    first = write(tmp_path / "a.txt", "a")
    second = write(tmp_path / "b.txt", "b")
    manifest = build_file_manifest(tmp_path, {FileRole.INPUT: [first, second]})
    raw = manifest.to_dict()
    assert isinstance(raw["entries"], list)
    raw["entries"].reverse()
    with pytest.raises(ProvenanceError, match="canonically ordered"):
        FileManifest.from_mapping(raw)


def test_canonical_json_rejects_nonfinite_and_sorts_keys() -> None:
    assert canonical_json_bytes({"z": 1, "a": 2}) == b'{"a":2,"z":1}'
    with pytest.raises(ProvenanceError, match="non-finite"):
        canonical_json_bytes({"bad": float("nan")})


def test_manifest_json_roundtrip_is_exact(tmp_path: Path) -> None:
    target = write(tmp_path / "data.json", json.dumps({"x": 1}))
    manifest = build_file_manifest(tmp_path, {FileRole.INPUT: [target]})
    assert FileManifest.from_mapping(manifest.to_dict()) == manifest
