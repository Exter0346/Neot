# Immutable experiments

`neot.experiments` is a small model-agnostic integrity layer. It does not train a model, choose a
metric, or claim that an experiment is scientifically useful. It freezes what may run and makes
protocol violations distinguishable from an honest negative result.

## Three layers

1. **Provenance** builds a deterministic manifest of input, code, and config files. Every entry
   has a root-relative POSIX path, role, byte size, and SHA256.
2. **Protocol lock** binds that manifest to generic configuration, the location of official
   openings, and deterministic, end-exclusive allocations. Development data is available; sealed
   labels/evaluators require one official opening; protected allocations cannot be accessed
   through the API.
3. **Evidence** binds outputs, the evaluated allocations, and the SHA256 of every opening marker
   they needed back to the exact lock. Integrity faults always force `INVALID_RUN`; a valid
   experiment may still report scientific `PASS` or `FAIL`.

## Minimal lifecycle

```python
from pathlib import Path

from neot.experiments import (
    AccessMode,
    Allocation,
    ExperimentProtocol,
    FileRole,
    ResourceKind,
    RunStatus,
    authorize_access,
    build_evidence_bundle,
    build_file_manifest,
    open_official,
    seal_evidence_bundle,
    seal_protocol,
)

root = Path("portable-project-root")
files = build_file_manifest(
    root,
    {
        FileRole.INPUT: [Path("data/fit.jsonl")],
        FileRole.CODE: [Path("src/evaluate.py")],
        FileRole.CONFIG: [Path("configs/trial.json")],
    },
)
protocol = ExperimentProtocol(
    protocol_id="trial-v1",
    allocations=(
        Allocation(
            "fit",
            "2025-01-01T00:00:00Z",
            "2025-02-01T00:00:00Z",
            AccessMode.DEVELOPMENT,
        ),
        Allocation(
            "official",
            "2025-02-01T00:00:00Z",
            "2025-03-01T00:00:00Z",
            AccessMode.SEALED,
        ),
    ),
    files=files,
    config={"seed": 41, "metric": "utility"},
)
locked = seal_protocol(root, protocol, root / "locks/protocol.json")

# Input may be materialized without revealing official labels/evaluator.
authorize_access(locked, "official", ResourceKind.INPUT)

# Works once, and only after the end-exclusive boundary has passed on the clock.
open_official(locked, "official")
authorize_access(locked, "official", ResourceKind.LABELS)

metrics = Path("outputs/metrics.json")
(root / metrics).parent.mkdir(exist_ok=True)
(root / metrics).write_text('{"utility": 1.25}', encoding="utf-8")
bundle = build_evidence_bundle(
    root,
    locked,
    run_id="official-run",
    requested_status=RunStatus.PASS,
    evaluated_roles=["official"],
    output_files=[metrics],
)
seal_evidence_bundle(bundle, root / "evidence/official-run.json")
```

## Official openings

- The marker is `<openings_dir>/<protocol_id>/<role>.official-opening.json` under the experiment
  root. `openings_dir` (default `openings`) is a field of the sealed protocol, not an argument of
  the opening or access calls.
- The marker's SHA256 sidecar is
  `<openings_dir>-sidecars/<protocol_id>/<role>.official-opening.json.sha256`, also under the
  root. If either file exists without the other, access is refused; emptying the openings directory
  does not allow a second opening.
- Neither path depends on the name or place of the lock file. All copies of a lock under one root,
  and all locks there with the same `protocol_id`, share one opening.
- The boundary is compared with the system clock. An optional `opened_at_utc` may only lie
  between the boundary and that clock, and the marker records both times. `seal_protocol` and
  `load_locked_protocol` accept another `clock` for tests; the marker of an opening made with one
  says `"system_clock": false`.
- Every marker has a random identifier. Evidence stores the marker's SHA256, so a marker that was
  deleted and created again no longer matches evidence sealed before.

## Evidence rules

- `evaluated_roles` names the allocations whose labels or evaluator the run used. `PASS` and
  `FAIL` need at least one, and `PASS` also needs at least one output or evidence file.
- A lock that no longer verifies, a sealed role without a valid opening, and an evaluated
  protected role do not raise: the bundle is built as `INVALID_RUN` and lists the faults.
- After a restart, `load_locked_protocol(..., verify=False)` loads a lock whose files have changed
  so that the failed run can still be recorded. Access and openings stay refused for it. A lock
  file that does not match its own sidecar never loads.
- Loading a `PASS` or `FAIL` bundle verifies its files, the lock, and the openings again. An
  `INVALID_RUN` bundle loads without a valid lock or opening.

## Optional bindings

- `exact_directories=("src",)` also rejects files and links in `src` that the manifest does not
  list. `__pycache__` directories are ignored. The lock and the openings must be elsewhere.
- `environment=capture_environment(["numpy"])` binds the Python version and the installed version
  of each named distribution. The lock then loads only in a matching environment.

## Security and reproducibility boundaries

- Canonical JSON rejects NaN, infinity, and text that is not valid Unicode.
- Protocols, markers, and evidence are published complete under a new name and never overwritten.
  A crash before the sidecar is written leaves a file that is not trusted; repeating the same call
  completes it, and different content is refused. On Linux and macOS this needs a filesystem with
  hard links, because no other portable call refuses to replace an existing name. FAT, exFAT, and
  some network and FUSE mounts have none; sealing then fails with an error that says so. Put the
  lock, the openings, and the evidence on another filesystem, such as ext4, XFS, or APFS.
- Symbolic links and Windows junctions below the root, paths outside it, duplicate manifest paths,
  an empty manifest, overlapping allocations, malformed sidecars, and noncanonical JSON
  fail closed. The root itself may be reached through a link.
- `INPUT` access does not imply `LABELS` or `EVALUATOR` access.
- A protected allocation has no opening operation in this API.
- The protocol deliberately has no creation timestamp: rebuilding identical inputs produces
  byte-identical protocol material.
- Verification compares the live in-memory protocol/config canonical bytes with the sealed
  identity, so scalar, nested mapping, nested list, and serialization-view mutations fail closed.
- An official opening differs on every run because it is an audit event, not protocol identity.
- Schema `v1` locks and evidence are not accepted, because they do not record where openings live.

This layer cannot prevent a caller from bypassing it and opening a file directly. It supplies a
strict authority boundary for applications that route all sensitive access through the API and
an exact audit trail for detecting divergence.

## What the lock does not prove

- **When it was sealed, or that it is the first one.** There is no external anchor. Whoever can
  write to these files can delete the lock and its sidecar and seal another protocol, or delete a
  marker and its sidecar and open again; only evidence sealed earlier contradicts them. Copying the
  lock alone does not help, but a copy of the whole root, or of the lock and the files it lists into
  another root, can be opened again. The clock can be changed too. Publish the lock's
  SHA256, and later the evidence SHA256, somewhere you do not control, such as a timestamping
  service.
- **What it was not told.** Files outside the manifest, `__pycache__`, environment variables,
  hardware, and packages that `environment` does not name are not covered. Without
  `exact_directories`, a new module beside the locked code goes unnoticed.
- **What a run really read.** `evaluated_roles` is declared by the caller, and nothing links
  manifest files to allocations.
- **Continuous integrity.** Files are checked when a call verifies them, not between calls.
