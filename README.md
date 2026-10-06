# NEOT

NEOT is a proprietary Python toolkit for building reproducible, causal market-data research
pipelines for crypto futures. This private portfolio edition focuses on engineering correctness:
explicit data availability, deterministic market replay, execution-aligned labels, reproducible
artifacts, and tamper-evident experiment protocols.

It is **not** a trading bot and makes **no claim of profitability**. Datasets, model weights,
private experiment results, account data, and exchange credentials are intentionally excluded.
All examples use small synthetic fixtures so the repository can be reviewed and tested without
access to private research material.

## What this repository demonstrates

- a versioned `neot_causal_market/v2` event contract where unavailable data is never silently
  replaced by zero and observed streams advance on explicit knowledge time;
- deterministic FLOW and limit-order-book reconstruction with sequence-gap recovery, stream
  identity binding, and snapshot-only readiness restoration;
- bid/ask-aware execution replay with fees, slippage, margin, liquidation, marked equity, and
  intratrade drawdown;
- terminal and first-passage labels that share Replay's execution semantics;
- label-instability diagnostics separated from temporal/domain shift;
- quarantine, checksum, archive-audit, and content-addressed acquisition primitives;
- fixed-population causal panels with explicit masks and prefix-invariance tests;
- public Binance market-data adapters with injectable transport and reconnect behavior;
- immutable experiment locks that verify both sealed files and their in-memory configuration;
- portable cache/acquisition path containment across Windows and POSIX.

## Architecture and data flow

```text
public archive / public live feed
              |
              v
     acquisition + quarantine
              |
              v
 canonical CausalEvent v2 contract
   |          |             |
   |          |             +--> availability/readiness state
   |          +----------------> FLOW/L2 reconstruction + cache identity
   |                                |
   |                                v
   |                         bounded causal panel
   |
   +--> deterministic replay <----> executable labels
                    |
                    v
           evidence + immutable experiment lock
```

Signal generation, execution, risk sizing, and accounting are separate interfaces. Label
generation does not implement a second execution model. See [architecture](docs/architecture.md)
and [data contract](docs/data_contract.md).

## Quick start

Requires Python 3.11 or newer.

```bash
python -m venv .venv
python -m pip install --upgrade pip
python -m pip install -e ".[dev]"
python -m pytest
```

Run the offline synthetic examples:

```bash
python examples/semantic_coverage_demo.py
python examples/synthetic_replay.py
python examples/synthetic_labels.py
python examples/causal_reconstruction.py
python examples/build_synthetic_causal_panel.py
```

Optional dependencies are isolated:

```bash
python -m pip install -e ".[data]"  # NumPy, pandas, PyArrow
python -m pip install -e ".[live]"  # public WebSocket ingestion
```

The historical-acquisition and live-ingestion examples access public network endpoints only when
the reviewer explicitly runs them. The test suite uses fake/local transports and does not require
network access or credentials.

## Components and maturity

| Component | Maturity | Important boundary |
|---|---|---|
| Semantic coverage | Tested | Metadata inference remains conservative and partly heuristic. |
| Durable storage | Tested | Process-local writer; distributed locking is out of scope. |
| Causal event/readiness contract | Tested | Exchange adapters remain responsible for source semantics. |
| Execution replay | Tested | Deterministic market-order simulator, not an exchange matching engine. |
| Executable labels | Tested | Fixed-event targets, not portfolio optimization. |
| Historical acquisition | Tested | Integrity checks do not grant data-usage rights. |
| FLOW/L2 reconstruction | Tested | Requires valid snapshots and exchange sequence policy. |
| Bounded causal panel | Tested | Reviewed FLOW/top-of-book features only. |
| Binance public ingestion | Tested with fakes | No authenticated endpoints or order placement. |
| Immutable experiment integrity | Tested | Audit boundary, not an operating-system sandbox. |

## Causal validation and leakage lesson

An earlier research pipeline allowed future-dependent candle/technical preprocessing to
contaminate observations. That failure invalidated the affected tensors, normalizations,
checkpoints, and metrics as causal evidence. This edition does not publish or reuse them.

The repair is structural rather than cosmetic:

- observation populations cannot depend on labels or horizons;
- candles become available only after their close;
- each stream declares historical-event-time or observed-time semantics;
- observed events become usable at knowledge time, never before their receive time;
- deterministic source identity and order define the causal prefix;
- future-suffix perturbation must not alter prefix features;
- missing, stale, gap-affected, or reset-required channels fail closed;
- labels inspect the future only after the observation prefix has been validated;
- replay and labels share the same executable quote and cost primitives.

See the [leakage postmortem](docs/case_studies/leakage_postmortem.md) and
[causal validation contract](docs/causal_validation.md).

## Testing and reproducibility

```bash
python -m pytest --cov=neot --cov-report=term-missing --cov-fail-under=85
python -m ruff check .
python -m ruff format --check .
python -m mypy
python -m compileall -q src tests examples
python -m build
```

The suite includes unit, integration, golden, independent-oracle, corruption, crash/restart,
prefix-invariance, replay/label-consistency, and immutable-lock tests. CI runs the same quality
contract on Python 3.11 and 3.12. See the
[V0.1.1 engineering validation](PORTFOLIO_V0_1_1_VALIDATION.md) for the bounded bugfix scope.

## Limitations

- No model training, alpha model, portfolio strategy, or live order execution is included.
- Synthetic fixtures prove deterministic contracts, not predictive value or market realism.
- Replay omits queue position, partial exchange matching, network jitter, and venue-specific
  liquidation engines.
- Historical-event-time mode is offline reconstruction and is not an as-known live-execution
  claim.
- Binance depth ingestion still requires callers to provide a coherent snapshot/delta bootstrap;
  the package does not implement a complete production bootstrap service.
- Public adapters require users to review current exchange terms, regional restrictions, and
  rate limits before use.
- This repository excludes private data and therefore cannot reproduce private research results.

## Provenance and publication boundary

The portfolio edition retains canonical code, synthetic fixtures, tests, and concise engineering
provenance. Raw migration reports, historical workspace names, source-selection history, private
hypotheses, datasets, weights, logs, ledgers, and experiment outputs are excluded. See
[PROVENANCE.md](PROVENANCE.md).

## Proprietary use notice

Copyright (c) 2026 Exter0346. All rights reserved.

All rights reserved. Source code is provided for portfolio review only. No permission is granted
to copy, redistribute, modify, sublicense, or use the code without explicit permission from the
owner.

This project is not affiliated with, endorsed by, or sponsored by Binance. Public API examples
are provided solely to demonstrate market-data ingestion. Reviewers are responsible for
complying with applicable Binance terms, regional restrictions, and API rate limits.
