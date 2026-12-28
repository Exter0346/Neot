# NEOT V0.1.1 engineering validation

> Dated record of version 0.1.1. The current version is 0.2.0; [CHANGELOG.md](CHANGELOG.md) lists
> what has changed since.

Validation date: 2026-10-06

V0.1.1 is a bounded engineering bugfix release. It selectively incorporates independently
validated canonical contract repairs without datasets, models, experiment outputs, private
research hypotheses, or historical validation evidence. The historical
`VALIDATION_REPORT.md` remains an unchanged pre-publication snapshot for V0.1.0.

## Corrected defect classes

1. Binance mark-price events now publish `mark_price`, matching Replay's executable consumer
   contract; index price remains a separate non-executable channel.
2. Observed streams publish at knowledge time and retain exchange time for diagnostics. Late or
   stale events cannot revise an earlier observation or decision.
3. Declared `channel_age_ms` is propagated through availability, OI, reconstruction, panels,
   Replay, and labels, with elapsed knowledge time counted exactly once.
4. An available-but-unready L2 delta invalidates the book. Deltas cannot restore readiness; a
   complete valid snapshot for the same stream can.
5. Incremental state is bound to exchange, market, symbol, source, revision, and logical path.
   Ambiguous or incompatible source identities fail closed.
6. `ExperimentProtocol` verification compares the current in-memory canonical config bytes with
   the sealed identity, detecting scalar and nested mutation.
7. Cache, acquisition, and provenance paths apply portable Windows/POSIX lexical validation and
   resolved-root containment.

## Contract changes

- Market events use `neot_causal_market/v2`; V1 artifacts are rejected rather than silently
  reinterpreted.
- Causal panels use `neot_causal_panel/v2` (0.1.1; 0.2.0 uses v3) and declare a `time_basis`.
- `TimeBasis.HISTORICAL_EVENT_TIME` is explicit offline reconstruction;
  `TimeBasis.OBSERVED_TIME` requires receive time and uses
  `max(exchange_event_time, receive_time)` as knowledge time.
- Event IDs, ordering, cache identity, stream state, Replay, and executable labels include the
  stronger timing/source identity contract.
- L2 reset recovery and panel masks follow snapshot-only restoration semantics.

## Validation results

The repository's CI-equivalent release commands passed against the final functional source:

- pytest: **314 passed**;
- line coverage: **87.79%** (required minimum: 85%);
- Ruff lint: **PASS**;
- Ruff format check: **PASS** after removing two blank EOF lines;
- strict mypy: **PASS** for 34 source files;
- compileall: **PASS**;
- isolated sdist/wheel build: **PASS** for version 0.1.1;
- fresh wheel install/import: **PASS**;
- installed schema checks for 0.1.1: `neot_causal_market/v2`, `neot_causal_panel/v2`;
- five offline synthetic examples: **PASS**.

The same quality workflow runs on GitHub for every push and pull request. Security, path, private
identifier, large-file, tracked-file, and manifest scans are separate publication gates; their
reports are not part of this repository.

## Remaining limitations

- The package does not implement authenticated trading, order placement, or a complete live
  REST/WebSocket order-book bootstrap service.
- Replay is deterministic but is not an exchange matching engine; queue position, network jitter,
  and venue-specific liquidation details remain out of scope.
- Historical-event-time mode is not an as-known execution claim.
- Resolved path containment assumes an owned directory tree and cannot eliminate a concurrent
  ancestor-replacement race by another process.
- Synthetic fixtures validate contracts and reproducibility, not market completeness,
  predictive value, profitability, or production readiness.

This release makes no profitability claim and does not reopen or reinterpret private research
results.
