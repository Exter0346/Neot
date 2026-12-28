# Causal validation

NEOT treats causality as an executable contract rather than a documentation promise.

## Core invariants

- observation population is independent of labels, target horizon, and downstream usefulness;
- every feature event/observation timestamp is at or before the decision timestamp;
- future events and events exactly on a right-open decision boundary are excluded;
- candle features become available only after close;
- missingness is `None` plus a mask, never silent zero-fill;
- stale, gap-affected, reset-required, crossed, locked, or incomplete book state fails closed;
- availability does not imply readiness;
- source bytes, configuration, and schema bind cache and panel artifacts; caches also bind code;
- labels may inspect the future suffix only after validating the observation prefix;
- replay and labels use the same executable quotes and cost implementation.

## Decision boundary

A panel row at decision time `t` uses only events whose knowledge time is strictly before `t`.
`OpenInterestWindow` applies the same rule: a point at `as_of_ns` is not used, so its result at
`as_of_ns=t` can be joined to the row at `t`. It answers for any past decision time, and a later
event, a gap included, never changes such an answer. `AvailabilityTracker` is a streaming view and
has no such cutoff: `status(as_of_ns=t)` reflects every event it has observed, including one at
`t`. Before joining its state to a row, feed it only the events known before `t`.

## Test strategy

The suite includes:

1. **Prefix invariance:** changing a future suffix cannot change or fail earlier rows. Seeded
   random streams are checked at every decision time, with new events exactly on the boundary, late
   and gap events after it, and contradictory or malformed events after the panel end. Random
   open-interest histories are queried again after every later event.
2. **Population independence:** injected labels/horizons cannot alter row keys or whitelisted
   features.
3. **Fresh-process determinism:** independent processes reconstruct byte-equivalent results.
4. **Independent oracles:** small FLOW, L2, and panel paths are computed by separate test logic.
   The FLOW oracle recomputes every window from its own prefix, including gaps, coverage, and
   linear and inverse contract sizes. The L2 oracle rebuilds every book from its last snapshot and
   is compared on random streams with gaps, restarted numbering, repeated deltas, text and missing
   sequences, old snapshots, and late events in both time bases.
5. **Fault injection:** duplicates, out-of-order events, sequence gaps, outage markers, excluded
   rows, missing snapshots, crossed books, corruption with unchanged row count, partial cache
   state, and crash/restart.
6. **Replay/label consistency:** identical synthetic quote paths reconcile after-cost utility.
7. **Same-future-outcome checks:** incremental-information comparisons require identical entry,
   horizon, costs, quotes, and future-path fingerprints.
8. **Stability separation:** paired label perturbation is reported separately from unpaired
   temporal/domain shift.

Passing these checks demonstrates consistency of the implemented causal boundary. It does not
demonstrate predictive skill, profitability, data representativeness, or absence of every
possible source-specific timestamp defect.
