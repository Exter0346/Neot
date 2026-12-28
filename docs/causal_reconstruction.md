# Causal FLOW/L2 reconstruction

`neot.data.causal_flow` and `neot.data.causal_l2` transform canonical events into deterministic,
testable historical state. They do not download archives or encode a specific corpus layout.

## FLOW contract

- Input is one canonical `TRADE` stream with normalized aggressor side. Mixed streams, time bases,
  or contract multipliers are rejected.
- Exact duplicate exchange trade IDs are retained once, as the copy that became known first. A
  conflicting duplicate is rejected, and so are two trades that share one `source_sequence` without
  a reset between them. A venue sequence that covers a message with several trades does not identify
  a trade; leave it out.
- Input may arrive in any order and is sorted by canonical knowledge time. In
  historical-event-time mode this equals exchange event time; observed-time mode includes receive
  time and is suitable for as-known reconstruction. A trade that arrives late counts in the window
  in which it became known and never revises an earlier one.
- Empty windows are unavailable and expose `None`; a real balanced signed flow is numeric zero.
- Totals and VWAP are computed in decimal arithmetic, so 0.1 + 0.2 - 0.3 is zero and results do not
  depend on the Python version or the caller's decimal context.

### Gaps and coverage

A trade event that is unavailable, not ready, `row_excluded`, or of `FAIL` replay quality is
accepted but never consumed. It opens a gap, and so does a trade whose declared previous sequence
is not the last one seen. `FlowReconstruction.gaps` lists every gap, and `aggregate_flow` reports
each window a gap touches as unavailable, even if the window also holds good trades:

- an unavailable or unready marker affects every window up to and including that of the next good
  trade. If the sequence of that trade continues the last known one, nothing was lost and only the
  window of the marker is affected. A `reset_required` marker replaces the last known sequence with
  its own, so without one the loss it declares cannot be disproved;
- an excluded or failed row affects its own window;
- a broken declared chain affects the window of the trade that revealed it.

A gap masks windows from the moment it became known. A window that had already closed keeps its
values, because a decision at that time could not have known better. `FlowGap.last_trade_ns` shows
how far back trades may be missing, for an offline audit of such windows.

`FlowWindow.ready` is stronger than `available`: it means that source sequences link every trade
in the window to the trade before it, by a declared previous sequence or by consecutive integers.
It is false for unsequenced streams, for an integer hole without a declared previous sequence, and
for the window in which a record begins, unless its first trade is exactly at the window start. No
window can attest that nothing was lost after its last trade.

### Contract size

`total_notional` is in quote currency:

| Market type | Notional | Without `contract_multiplier` |
|---|---|---|
| `spot` | price x quantity x multiplier | the multiplier is 1 |
| `perpetual`, `dated_future` | price x quantity x multiplier | `None` |
| `inverse_perpetual` | quantity x multiplier | `None` |
| `unknown` | `None` | `None` |

The event contract has no inverse dated type, so a `dated_future` is read as a linear contract.
VWAP is quote value per unit of base quantity, which for an inverse contract is the harmonic mean
weighted by contracts.

## L2 contract

- A complete valid snapshot is required before any delta can produce an available book.
- Price is represented internally with `Decimal`; quantity zero in a delta deletes a level.
- Sequence discontinuity, explicit gap, empty side, or crossed/locked book invalidates all state.
  So does an event that is unavailable, unready, or rejected by its quality flags.
- The exchange sequence decides the order wherever it can. An observed event is late only if its
  exchange time precedes the latest one behind the book and no sequence proves its place: a delta
  that is linked to its predecessor is never late, and neither is a numbered snapshot after a
  numbered event. Exchange times come from the service that sent each message, so a REST snapshot
  and the delta that continues it can disagree by milliseconds. A late event invalidates the book
  from its arrival on and does not change earlier observations.
- After invalidation, deltas remain unavailable until a new complete snapshot for the same bound
  stream identity. Its exchange time may be older than that of the lost state, but its numeric
  sequence may not be below the last applied one, so an old snapshot never rolls the book back.
- A malformed event raises `L2ReconstructionError`. The book is invalidated first, so the stateful
  API cannot continue from the state before that event.
- Fixed-bps depth uses inclusive decimal cross-multiplication with 64 significant digits,
  independent of the caller's decimal context.

### Sequence checks

| Delta | Result |
|---|---|
| declares a previous sequence | must equal the last applied one, and the sequence must increase |
| both sequences numeric, no declared previous | must be the last one plus one |
| opaque or missing sequence, no declared previous | applied, but `sequence_verified` is false |
| the last applied event had no sequence | applied, but `sequence_verified` is false |
| repeats the last applied delta: same sequence, predecessor, and updates | ignored, the book stays |

`sequence_verified` covers the whole chain since the last snapshot: one unproven delta makes it
false until the next complete valid snapshot. It is always false for an unavailable book.

Ignoring a repeated delta is safe because quantities are absolute and the next delta must still
follow the same sequence. A repeat of an older delta, or one with other content, is a sequence gap.

### Restarted numbering

A venue may start its sequence numbers over, and one corrupt message may carry an absurdly large
sequence. Both leave the last known sequence above everything that follows. Lower numbers are then
accepted again only after an explicit declaration, an event of the same stream with
`reset_required=True` and `gap_before=False`:

```python
reset = build_event(..., payload=None, available=False, ready=False, reset_required=True)
```

| Marker | L2: a snapshot below the last sequence | FLOW: a reused sequence | FLOW: a reused trade ID |
|---|---|---|---|
| none | outdated, the book stays unavailable | error | must be an exact duplicate |
| gap (`gap_before=True`) | outdated, the book stays unavailable | accepted | must be an exact duplicate |
| restart (`gap_before=False`) | accepted | accepted | accepted as a new trade |

A gap cannot lift the L2 limit, because a snapshot from before the gap would roll the book back, or
the trade ID check, because a feed may deliver known trades again after a disconnect. `gap_event`
and the live adapters create gap markers only: whether the numbering restarted is for the caller to
establish. A new `OrderBookReconstructor` has the same effect as a restart marker.

The batch helper sorts one historical stream before replay. The stateful API requires callers to
provide events in the order of `causal_order_key`, the same order `sort_causal` and
`AvailabilityTracker` use, and is suitable for adapters that already serialize a feed.

## Cache identity

`neot.data.cache_identity` binds a cache to source bytes, implementation bytes, schema/contract,
configuration, and Python runtime identity. The order in which artifacts are listed does not
matter. Row count is diagnostic metadata: it is not part of the key and never substitutes for byte
integrity.

Configuration is hashed as canonical JSON. Object keys must be strings, because JSON would turn
`{1: x}` and `{"1": x}` into the same text; other keys raise `TypeError`. A tuple and the equal
list are the same value.

A committed cache has an atomic receipt containing SHA256 and byte length for every output.
Outputs, their names, the stored identity, and the absence of unlisted files are checked before
the receipt is written, so a rejected commit leaves the staging directory usable. An incomplete
staging directory can resume, even after a crash before its identity was written; a
receipt-complete one is validated and promoted after restart. Malformed metadata raises
`CacheIntegrityError`.

Use one writer per identity: all transactions of an identity share one staging directory, and
nothing locks it.

- Opening a transaction deletes nothing from staging, because a file there may belong to a writer
  that is still running. A writer that was killed inside `atomic_write_json` leaves a temporary file
  (`.name.<hex>.tmp`) behind. Such files never count as outputs, and the next commit removes them.
- A valid committed cache always wins. A transaction that finds one refuses further output and
  checkpoints, `commit` returns the committed outputs, and leftover staging is discarded.
- Two writers that write the same output at the same time can still make the commit fail its hash
  check.

Cache identity covers the schema version and source bytes; a time basis or source identity that is
not recorded in those bytes must be passed in `config`. Cache paths use the same portable
contained-path rules as acquisition: Windows device names, unpaired surrogates, and names that are
not NFC-normalized are rejected, and `identity.json`, `progress.json`, and `receipt.json` are
reserved in any letter case. Validation rejects same-row-count byte corruption.

The component is intentionally fail-closed. It does not silently delete mismatched or corrupted
caches (staging is discarded only next to a valid committed cache), infer an exchange sequence
policy, or repair missing market events.
