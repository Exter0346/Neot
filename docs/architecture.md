# Architecture

NEOT uses a `src`-layout package and a narrow causal data contract shared by ingestion,
reconstruction, replay, and labeling.

## Layers

1. **Acquisition and ingestion** obtain public bytes/events through injectable REST, WebSocket,
   and HTTP transports. Historical artifacts remain quarantined until validation and promotion.
2. **Canonical events** normalize identity, timestamps, channel state, quality, and provenance.
   Availability and feature readiness are represented separately.
3. **State reconstruction** deduplicates FLOW, replays snapshot/delta L2 state, and binds caches to
   content/configuration/code identity.
4. **Causal panel** emits a fixed `symbol x decision_time` population using only prefix data and a
   frozen feature whitelist.
5. **Execution replay** separates causal signal intent, execution assumptions, risk sizing, and
   accounting.
6. **Executable labels** reuse Replay's quotes, fees, and slippage instead of inventing a second
   market model.
7. **Experiment integrity** freezes manifests, allocations, configuration, official openings,
   and resulting evidence.

## Dependency direction

```text
contracts <- ingestion
contracts <- FLOW/L2 reconstruction <- causal panel
contracts <- replay <- labels
storage/acquisition -> canonicalization boundary
provenance/lock/evidence -> experiment applications
```

The core package does not contain trading models. Nothing in an acquisition, reconstruction, or
integrity module may infer a signal or inspect future labels.

## Canonical modules

- `neot.data.semantic_coverage`: semantic identities and deterministic novelty selection.
- `neot.storage`: durable raw archive and writer primitives.
- `neot.data.contracts`, `neot.data.canonical_events`: typed causal event schema and ordering.
- `neot.features.availability`: stale/gap/reset/readiness state.
- `neot.simulation.replay`: deterministic execution, risk, and accounting.
- `neot.labels`: executable terminal/first-passage labels and stability audits.
- `neot.data.acquisition`: quarantine, verification, audit, promotion, and catalog.
- `neot.data.causal_flow`, `neot.data.causal_l2`: historical state reconstruction.
- `neot.data.cache_identity`: content-bound cache receipts and restart behavior.
- `neot.data.causal_panel`: bounded fixed-population feature integration.
- `neot.ingestion`: public Binance REST/WebSocket adapters.
- `neot.experiments`: immutable protocol, provenance, and evidence primitives.

## Deliberate exclusions

Models, private features, exchange credentials, portfolio strategies, order placement, private
datasets, and experiment results are outside this portfolio edition.
