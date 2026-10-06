# Canonical causal market-data contract

`neot.data.contracts.CausalEvent` is the single normalized event type used by live ingestion,
historical reconstruction, panels, replay, and labels.

The current schema is `neot_causal_market/v2`. Version 1 artifacts are rejected rather than
silently reinterpreted under the stronger timing and identity contract.

## Event identity, time basis, and order

Every event contains:

- exchange, market type, canonical symbol, and exchange symbol;
- exchange event time plus optional source/receive times and an explicit `time_basis`;
- source sequence and a deterministic source-order tie breaker;
- channel, quality flags, exact provenance, and optional payload.

Historical-event-time mode is an offline reconstruction contract: knowledge time equals exchange
event time. Observed-time mode requires receive time and defines knowledge time as
`max(exchange_event_time, receive_time)`. `causal_order_key` orders by knowledge time, stable
source identity, sequence, source order, and event ID. Consumers reject incompatible time bases
instead of guessing a conversion. Duplicate event IDs, source orders, or comparable source
sequences fail closed.

## Availability is not readiness

The contract carries `channel_available`, `channel_ready`, `channel_age_ms`, `gap_before`, and
`reset_required` separately.

- unavailable data has `payload=None`; numeric zero is never a missing-value sentinel;
- an available point does not prove a windowed feature has enough history;
- a sequence gap requires reset and makes the stream unavailable;
- an invalid book remains unavailable until a complete valid snapshot;
- a candle cannot become available before its declared window close;
- OI snapshot availability and OI-change readiness are independent;
- channel freshness is stream-local, so one feed cannot make another appear available;
- declared `channel_age_ms` is propagated and combined with elapsed knowledge time exactly once.

## Quality and provenance

Quality flags represent snapshot completeness, replay quality, crossed/locked state, exclusion,
missing-update diagnostics, clock drift, and notes. Provenance binds every event to source ID,
revision, remote path, SHA256, raw row index, and time basis. Incremental consumers bind this
identity before accepting state, so independent streams cannot collide or repair one another.

JSON payloads reject unsupported values and non-finite numbers. The declarative schema is stored
at `src/neot/schemas/neot_causal_market_v2.schema.json` and is checked against the Python
contract by tests.

## Failure policy

Malformed identity, invalid timestamps, non-finite values, unavailable payloads, impossible
availability/readiness combinations, and gap/reset violations raise contract errors. Consumers
must not repair such events with zero-fill or guessed state.
