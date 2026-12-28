# Bounded causal panel

`neot.data.causal_panel` builds a fixed, deterministic observation grid from the canonical
FLOW and L2 reconstructions. It is intentionally a data-integration component, not a
feature factory for labels, candles, technical indicators, or a particular model.

## Population contract

`PanelContract` freezes:

- dataset role and schema version;
- sorted complete symbol roster;
- start, end, and interval;
- L2 freshness limit;
- the exact feature whitelist through the contract digest.

Every expected `symbol x decision_time` row is emitted. Population never depends on a future
label, prediction horizon, channel availability, or whether a row later becomes useful to a
model. A missing modality therefore creates a row with false masks and null values, not a
silently removed observation.

## Causal boundary

At decision time `t`:

- FLOW is aggregated over the right-open interval `[t - interval, t)`;
- L2 uses the latest reconstructed observation whose knowledge time is strictly less than `t`;
- stale, reset, unavailable, or unready L2 is represented as unavailable;
- a FLOW window touched by a gap that was known before `t` is represented as unavailable;
- events at `t` and all future events are excluded from the row at `t`.

Events that became known at or after `end_ns` are dropped before their market and time basis are
checked and before reconstruction, so nothing in them can change a row or make it fail. Sealing a
`PanelStream` is a separate step and covers all of its events: one of another symbol or modality is
rejected there, whatever its time. Later events inside the range cannot change an earlier row
either: a late trade counts where it became known, and a late L2 event invalidates the book from
then on. Contradictory or malformed input inside the range, such as one trade ID with two prices,
is rejected as a whole and produces no panel.

FLOW and L2 are never parsed or reconstructed inside the panel. Inputs are content-bound
`PanelStream` objects and are passed to `reconstruct_flow`/`aggregate_flow` and
`reconstruct_l2`. This prevents a second, incompatible event or readiness model. Both streams of a
symbol must come from the same exchange and market type; a symbol name alone does not identify an
instrument.

## Fixed feature contract

The V3 whitelist contains explicit FLOW/L2 masks plus bounded aggregates and top-of-book state.
The exact order is exported as `FEATURE_WHITELIST` and validated on every row and serialized
artifact. Extra or missing fields fail closed, in the features as well as in rows, source hashes,
and the bundle itself.

The FLOW masks answer three questions:

- `flow_available`: the window holds trades and no known gap, so its values are present;
- `flow_ready`: source sequences also attest that nothing is missing between those trades. See
  [gaps and coverage](causal_reconstruction.md#gaps-and-coverage);
- `flow_notional_available`: the contract size is known, so `flow_total_notional` is present.

V2 artifacts are rejected: there `flow_ready` only repeated `flow_available`, and an unknown
contract multiplier silently counted as 1.

`PanelContract.time_basis` must match every contributing stream. Panel rows preserve propagated
channel age; an available-but-unready delta invalidates L2 until a complete valid snapshot
restores the same bound stream identity.

Missing numeric values are `None`. Numeric zero remains a valid observed value—for example,
balanced signed FLOW can be exactly zero while `flow_available` is true.

## Integrity

- Each source stream stores an event count and a SHA256 over its canonical events, which does not
  depend on the order in which they were supplied.
- The bundle stores the contract SHA256 and per-symbol FLOW/L2 source hashes.
- Persistence is atomic and returns a file `ArtifactFingerprint` with SHA256, size, and row count.
- Reading requires the frozen artifact fingerprint and source manifest, and parses the same bytes
  that were verified.
- Duplicate keys, wrong role/schema/contract, incomplete rosters, non-finite values, whitelist
  drift, and same-row-count byte corruption fail closed.

## Example

```powershell
python examples/build_synthetic_causal_panel.py
```

The example builds a complete two-symbol, 24-hour synthetic panel once and prints its row count
and digest. It contains no external data or local paths.
`tests/integration/test_causal_panel_end_to_end.py` runs it in two fresh Python processes and
requires identical output.

## Non-goals and limitations

- No candle or technical-indicator features are included.
- No label, horizon, target, model, or training split is accepted by the API.
- L2 output is deliberately limited to bounded top-of-book features; deeper derived features
  require a future separately reviewed component.
- Batch reconstruction is in memory and intended for bounded shards.
- Source adapters remain responsible for correct canonical events and exchange semantics.
- Causal/integrity PASS is not evidence of predictive value or profitability.
