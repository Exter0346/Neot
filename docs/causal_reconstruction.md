# Causal FLOW/L2 reconstruction

`neot.data.causal_flow` and `neot.data.causal_l2` transform canonical events into deterministic,
testable historical state. They do not download archives or encode a specific corpus layout.

## FLOW contract

- Input is one canonical `TRADE` stream with normalized aggressor side.
- Exact duplicate exchange trade IDs are retained once; conflicting duplicates fail closed.
- Historical input may arrive out of order and is sorted by the canonical event-time order.
- Empty windows are unavailable and expose `None`; a real balanced signed flow is numeric zero.
- Receive time is never part of the causal order.

## L2 contract

- A complete valid snapshot is required before any delta can produce an available book.
- Price is represented internally with `Decimal`; quantity zero in a delta deletes a level.
- Sequence discontinuity, explicit gap, empty side, or crossed/locked book invalidates all state.
- After invalidation, deltas remain unavailable until a new complete snapshot.
- Fixed-bps depth uses inclusive exact decimal cross-multiplication.

The batch helper sorts one historical stream before replay. The stateful API requires callers to
provide events in strict causal order and is suitable for adapters that already serialize a feed.

## Cache identity

`neot.data.cache_identity` binds a cache to source bytes, implementation bytes, schema/contract,
configuration, and Python runtime identity. A committed cache has an atomic receipt containing
SHA256 and byte length for every output. Row count is diagnostic metadata and never substitutes
for byte integrity. Incomplete staging directories can resume; a receipt-complete staging
directory is validated and promoted after restart.

The component is intentionally fail-closed. It does not silently delete mismatched or corrupted
caches, infer an exchange sequence policy, or repair missing market events.
