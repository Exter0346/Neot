# Private portfolio version — validation report

Validation date: 2026-10-04
Version: canonical clean-room V0.1 sanitized portfolio edition

## Quality gates

| Gate | Result |
|---|---|
| pytest | PASS — 255 tests |
| coverage | PASS — 87.58% total |
| Ruff lint | PASS |
| Ruff format | PASS — 91 files |
| strict mypy | PASS — 33 source files |
| compileall | PASS |
| standard isolated `python -m build` | PASS |
| isolated wheel install/import | PASS |
| offline synthetic examples | PASS — 5/5 |

The wheel was installed into a fresh environment and imported independently of the source tree.
The semantic coverage, replay, labels, causal reconstruction, and causal panel examples all
completed successfully against that installed wheel.

## Publication-boundary checks

- secret/private-key signatures: 0;
- credential assignments: 0;
- `.env`/PEM/key/certificate credential files: 0;
- absolute local paths: 0;
- files larger than 1 MiB: 0;
- private project/version identifiers: 0;
- raw migration reports and detailed internal provenance: absent;
- datasets, weights, checkpoints, private outputs, real ledgers, and logs: absent;
- `src/neot/config.py`: removed as unused surface;
- Git repository metadata: not created.

Research-specific replay defaults were replaced in this edition by neutral demonstration defaults
(10,000 units starting equity and 1x leverage). This does not change the execution contract.

`FILE_MANIFEST.sha256` lists every portfolio file except the manifest itself in deterministic
relative-path order.

Verdict: **READY_FOR_PRIVATE_GITHUB_INIT**.
