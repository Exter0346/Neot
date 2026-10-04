# Canonical causal market-data contract

`neot.data.contracts.CausalEvent` is the single normalized event type used by live ingestion,
historical reconstruction, panels, replay, and labels.

## Event identity and order

Every event contains:

- exchange, market type, canonical symbol, and exchange symbol;
- exchange event time plus optional source/receive times;
- source sequence and a deterministic source-order tie breaker;
- channel, quality flags, exact provenance, and optional payload.

`causal_order_key` orders by exchange event time, stable stream identity, source sequence,
source order, and event ID. Receive time is never used to reorder historical causality.
Duplicate event IDs, source orders, or comparable source sequences fail closed.

## Availability is not readiness

The contract carries `channel_available`, `channel_ready`, `channel_age_ms`, `gap_before`, and
`reset_required` separately.

- unavailable data has `payload=None`; numeric zero is never a missing-value sentinel;
- an available point does not prove a windowed feature has enough history;
- a sequence gap requires reset and makes the stream unavailable;
- an invalid book remains unavailable until a complete valid snapshot;
- a candle cannot become available before its declared window close;
- OI snapshot availability and OI-change readiness are independent;
- channel freshness is stream-local, so one feed cannot make another appear available.

## Quality and provenance

Quality flags represent snapshot completeness, replay quality, crossed/locked state, exclusion,
missing-update diagnostics, clock drift, and notes. Provenance binds every event to source ID,
revision, remote path, SHA256, and raw row index.

JSON payloads reject unsupported values and non-finite numbers. The declarative schema is stored
at `src/neot/schemas/neot_causal_market_v1.schema.json` and is checked against the Python
contract by tests.

## Failure policy

Malformed identity, invalid timestamps, non-finite values, unavailable payloads, impossible
availability/readiness combinations, and gap/reset violations raise contract errors. Consumers
must not repair such events with zero-fill or guessed state.
