# Immutable experiments

`neot.experiments` is a small model-agnostic integrity layer. It does not train a model, choose a
metric, or claim that an experiment is scientifically useful. It freezes what may run and makes
protocol violations distinguishable from an honest negative result.

## Three layers

1. **Provenance** builds a deterministic manifest of input, code, and config files. Every entry
   has a root-relative POSIX path, role, byte size, and SHA256.
2. **Protocol lock** binds that manifest to generic configuration and deterministic,
   end-exclusive allocations. Development data is available; sealed labels/evaluators require
   one official opening; protected allocations cannot be accessed through the API.
3. **Evidence** binds outputs and opening receipts back to the exact lock. Integrity faults always
   force `INVALID_RUN`; a valid experiment may still report scientific `PASS` or `FAIL`.

## Minimal lifecycle

```python
from pathlib import Path

from neot.experiments import (
    AccessMode,
    Allocation,
    ExperimentProtocol,
    FileRole,
    ResourceKind,
    authorize_access,
    build_file_manifest,
    open_official,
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
    files=files,
    config={"seed": 41, "metric": "utility"},
)
locked = seal_protocol(root, protocol, root / "locks/protocol.json")

# Input may be materialized without revealing official labels/evaluator.
authorize_access(
    locked,
    "official",
    ResourceKind.INPUT,
    openings_root=root / "openings",
)

# This is create-once and is valid only after the end-exclusive boundary.
open_official(
    locked,
    "official",
    openings_root=root / "openings",
    opened_at_utc="2026-03-01T00:00:00Z",
)
```

## Security and reproducibility boundaries

- Canonical JSON rejects NaN and infinity.
- Protocols and evidence are created with exclusive-create semantics and never overwritten.
- Symlinks, paths outside the selected root, duplicate manifest paths, overlapping allocations,
  malformed sidecars, and noncanonical JSON fail closed.
- `INPUT` access does not imply `LABELS` or `EVALUATOR` access.
- A protected allocation has no opening operation in this API.
- The protocol deliberately has no creation timestamp: rebuilding identical inputs produces
  byte-identical protocol material.
- Verification compares the live in-memory protocol/config canonical bytes with the sealed
  identity, so scalar, nested mapping, nested list, and serialization-view mutations fail closed.
- An official opening timestamp is expected to differ because it is an audit event, not protocol
  identity.

This layer cannot prevent a caller from bypassing it and opening a file directly. It supplies a
strict authority boundary for applications that route all sensitive access through the API and
an exact audit trail for detecting divergence.
