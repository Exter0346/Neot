from __future__ import annotations

import errno
import json
import os
import subprocess
from pathlib import Path

import pytest

from neot.experiments import provenance
from neot.experiments.provenance import (
    FileManifest,
    FileRole,
    ImmutableWriteError,
    ProvenanceError,
    build_file_manifest,
    canonical_json_bytes,
    capture_environment,
    create_immutable_file,
    sha256_file,
    verify_exact_directories,
    verify_file_manifest,
)


def write(path: Path, value: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(value, encoding="utf-8")
    return path


def link_directory(link: Path, target: Path) -> None:
    """Create a junction on Windows, where symbolic links need a privilege."""

    if os.name == "nt":
        command = ["cmd", "/c", "mklink", "/J", str(link), str(target)]
        subprocess.run(command, check=True, capture_output=True)
    else:
        link.symlink_to(target, target_is_directory=True)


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


@pytest.mark.parametrize(
    "value",
    ["\ud800", {"\udfff": 1}, 10**5000],
    ids=["surrogate-value", "surrogate-key", "huge-integer"],
)
def test_canonical_json_reports_unencodable_values(value: object) -> None:
    with pytest.raises(ProvenanceError, match="canonical"):
        canonical_json_bytes({"value": value})


def test_missing_files_are_provenance_errors(tmp_path: Path) -> None:
    target = write(tmp_path / "input.txt", "content")
    manifest = build_file_manifest(tmp_path, {FileRole.INPUT: [target]})
    target.unlink()
    with pytest.raises(ProvenanceError, match=r"missing .*input\.txt"):
        verify_file_manifest(tmp_path, manifest)
    with pytest.raises(ProvenanceError, match="missing"):
        build_file_manifest(tmp_path, {FileRole.INPUT: [target]})
    with pytest.raises(ProvenanceError, match="cannot read"):
        sha256_file(target)


def test_file_outside_the_root_is_rejected(tmp_path: Path) -> None:
    root = tmp_path / "root"
    root.mkdir()
    outside = write(tmp_path / "outside.txt", "content")
    for path in (outside, Path("..", "outside.txt")):
        with pytest.raises(ProvenanceError, match="outside provenance root"):
            build_file_manifest(root, {FileRole.INPUT: [path]})


def test_file_symlink_is_rejected_even_inside_the_root(tmp_path: Path) -> None:
    write(tmp_path / "real.txt", "content")
    link = tmp_path / "link.txt"
    try:
        link.symlink_to(tmp_path / "real.txt")
    except OSError:
        pytest.skip("symbolic links are not permitted here")
    with pytest.raises(ProvenanceError, match="symbolic links"):
        build_file_manifest(tmp_path, {FileRole.INPUT: [Path("link.txt")]})


def test_directory_link_inside_the_root_is_rejected(tmp_path: Path) -> None:
    root = tmp_path / "root"
    write(root / "src" / "nested" / "module.py", "VALUE = 1\n")
    link_directory(root / "alias", root / "src")
    for path in (Path("alias/nested/module.py"), root / "alias" / "nested" / "module.py"):
        with pytest.raises(ProvenanceError, match="symbolic links"):
            build_file_manifest(root, {FileRole.CODE: [path]})
    # The root itself may be reached through a link, because only paths below it are recorded.
    link_directory(tmp_path / "root_alias", root)
    aliased = tmp_path / "root_alias"
    manifest = build_file_manifest(
        aliased, {FileRole.CODE: [aliased / "src" / "nested" / "module.py"]}
    )
    assert [entry.path for entry in manifest.entries] == ["src/nested/module.py"]


def test_sealed_directory_replaced_by_a_link_is_detected(tmp_path: Path) -> None:
    target = write(tmp_path / "data" / "fit.csv", "x\n1\n")
    manifest = build_file_manifest(tmp_path, {FileRole.INPUT: [target]})
    (tmp_path / "data").rename(tmp_path / "moved")
    link_directory(tmp_path / "data", tmp_path / "moved")
    with pytest.raises(ProvenanceError, match="symbolic links"):
        verify_file_manifest(tmp_path, manifest)


def test_exact_directory_rejects_links(tmp_path: Path) -> None:
    module = write(tmp_path / "src" / "module.py", "VALUE = 1\n")
    (tmp_path / "other").mkdir()
    manifest = build_file_manifest(tmp_path, {FileRole.CODE: [module]})
    verify_exact_directories(tmp_path, manifest, ["src"])
    link_directory(tmp_path / "src" / "extra", tmp_path / "other")
    with pytest.raises(ProvenanceError, match=r"link in exact directory: src/extra"):
        verify_exact_directories(tmp_path, manifest, ["src"])
    link_directory(tmp_path / "alias", tmp_path / "other")
    with pytest.raises(ProvenanceError, match="through a link"):
        verify_exact_directories(tmp_path, manifest, ["alias"])
    with pytest.raises(ProvenanceError, match="cannot list"):
        verify_exact_directories(tmp_path, manifest, ["absent"])


def test_immutable_file_is_never_replaced(tmp_path: Path) -> None:
    target = tmp_path / "nested" / "artifact.json"
    create_immutable_file(target, b"first")
    with pytest.raises(ImmutableWriteError, match="already exists"):
        create_immutable_file(target, b"second")
    assert target.read_bytes() == b"first"
    assert [path.name for path in target.parent.iterdir()] == ["artifact.json"]


def test_immutable_file_is_synced_before_it_gets_its_name(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    target = tmp_path / "artifact.json"
    steps: list[str] = []
    real_fsync, real_publish = os.fsync, provenance.publish_file

    def fsync(descriptor: int) -> None:
        steps.append(f"sync {os.fstat(descriptor).st_size}")
        real_fsync(descriptor)

    def publish(source: Path, destination: Path) -> None:
        assert not target.exists()
        steps.append("publish")
        real_publish(source, destination)

    monkeypatch.setattr(os, "fsync", fsync)
    monkeypatch.setattr(provenance, "publish_file", publish)
    create_immutable_file(target, b"payload")
    assert steps[:2] == ["sync 7", "publish"]


def test_failed_immutable_write_leaves_nothing_behind(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def fail(_source: Path, _target: Path) -> None:
        raise OSError("synthetic disk failure")

    monkeypatch.setattr(provenance, "publish_file", fail)
    with pytest.raises(ImmutableWriteError, match="cannot create"):
        create_immutable_file(tmp_path / "artifact.json", b"payload")
    assert not list(tmp_path.iterdir())


def test_failed_immutable_write_names_the_cause_but_no_local_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def fail(_source: Path, target: Path) -> None:
        raise OSError(errno.EPERM, "the filesystem refuses hard links", str(target))

    monkeypatch.setattr(provenance, "publish_file", fail)
    with pytest.raises(
        ImmutableWriteError, match=r"artifact\.json: .* refuses hard links"
    ) as caught:
        create_immutable_file(tmp_path / "artifact.json", b"payload")
    assert tmp_path.name not in str(caught.value)


def test_environment_names_python_and_requires_installed_distributions() -> None:
    environment = capture_environment(["pytest"])
    assert environment["pytest"] == pytest.__version__
    assert set(environment) == {"python", "pytest"}
    with pytest.raises(ProvenanceError, match="not installed"):
        capture_environment(["neot-distribution-that-does-not-exist"])
