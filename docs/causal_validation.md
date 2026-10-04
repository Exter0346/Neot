# Causal validation

NEOT treats causality as an executable contract rather than a documentation promise.

## Core invariants

- observation population is independent of labels, target horizon, and downstream usefulness;
- every feature event/observation timestamp is at or before the decision timestamp;
- future events and events exactly on a right-open decision boundary are excluded;
- candle features become available only after close;
- missingness is `None` plus a mask, never silent zero-fill;
- stale, gap-affected, reset-required, crossed, or incomplete book state fails closed;
- availability does not imply readiness;
- source bytes/configuration/schema/code bind materialized cache and panel artifacts;
- labels may inspect the future suffix only after validating the observation prefix;
- replay and labels use the same executable quotes and cost implementation.

## Test strategy

The suite includes:

1. **Prefix invariance:** changing a future suffix cannot change earlier features.
2. **Population independence:** injected labels/horizons cannot alter row keys or whitelisted
   features.
3. **Fresh-process determinism:** independent processes reconstruct byte-equivalent results.
4. **Independent oracles:** small FLOW, L2, and panel paths are computed by separate test logic.
5. **Fault injection:** duplicates, out-of-order events, sequence gaps, missing snapshots,
   crossed books, corruption with unchanged row count, partial cache state, and crash/restart.
6. **Replay/label consistency:** identical synthetic quote paths reconcile after-cost utility.
7. **Same-future-outcome checks:** incremental-information comparisons require identical entry,
   horizon, costs, quotes, and future-path fingerprints.
8. **Stability separation:** paired label perturbation is reported separately from unpaired
   temporal/domain shift.

Passing these checks demonstrates consistency of the implemented causal boundary. It does not
demonstrate predictive skill, profitability, data representativeness, or absence of every
possible source-specific timestamp defect.
