# Provenance

This portfolio edition is a sanitized extraction of a larger proprietary research
codebase. Each included component was reviewed against substantially equivalent historical
implementations before a single canonical API was retained or reconstructed.

## Included component lineage

| Component | Portfolio provenance |
|---|---|
| Semantic coverage | Refactored into a typed, deterministic, path-agnostic standalone API. |
| Durable storage | Canonicalized from internal writer/archive behavior with atomicity and recovery tests. |
| Causal contracts/readiness | Clean reconstruction from reviewed data-contract invariants and defect evidence. |
| Execution replay | Clean canonical composition of independently reviewed execution/accounting semantics. |
| Executable labels | Reconstructed on top of Replay's public execution contract; no parallel fill model. |
| Historical acquisition | Extracted into transport, audit, catalog, and content-store interfaces. |
| FLOW/L2 reconstruction | Causal-repaired implementation selected with independent synthetic oracles. |
| Causal panel | Reconstructed around a fixed population and a frozen feature whitelist. |
| Binance ingestion | Standalone public-data adapters reconstructed behind injectable interfaces. |
| Experiment integrity | Generic reconstruction of immutable lock, provenance, and evidence invariants. |

Raw source paths, private version names, experiment hypotheses, machine identifiers, and detailed
source-selection records are intentionally excluded from this edition. Their absence does not
weaken the executable contract: every included component is covered by unit, integration, golden,
and synthetic-fixture tests.

## Clean-room boundaries

- No dataset, trained weight, checkpoint, private ledger, account history, credential, or private
  exchange response is included.
- Historical implementations affected by confirmed future leakage were not accepted as
  canonical source without causal repair.
- `tests/fixtures/captured` holds a few recorded public Binance market-data frames that check the
  wire format. All other fixtures are synthetic.
- No third-party source code is vendored.
- External packages are installed as dependencies and retain their own licenses.
- Binance examples call documented public market-data interfaces only; no Binance source code is
  included.

## Reproducibility evidence

The repository's canonical behavior is defined by source code plus synthetic tests, independent
oracles, golden replay cases, JSON schema, and deterministic artifact hashes. Exact private
research results are outside the portfolio publication boundary.
