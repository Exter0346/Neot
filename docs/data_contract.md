# Canonical causal market-data contract

`neot.data.contracts.CausalEvent` is the single normalized event type used by live ingestion,
historical reconstruction, panels, replay, and labels.

The current schema is `neot_causal_market/v2`. Version 1 artifacts are rejected rather than
silently reinterpreted under the stronger timing and identity contract.

## Event identity, time basis, and order

Every event contains:

- exchange, market type, canonical symbol, and exchange symbol;
- exchange event time plus optional source/receive times and an explicit `time_basis`;
- optional source sequence and a deterministic source-order tie breaker;
- channel, quality flags, exact provenance, and optional payload.

Historical-event-time mode is an offline reconstruction contract: knowledge time equals exchange
event time. Observed-time mode requires receive time and defines knowledge time as
`max(exchange_event_time, receive_time)`. `causal_order_key` orders by knowledge time, stable
source identity, sequence, source order, and event ID. Consumers reject incompatible time bases
instead of guessing a conversion.

Snapshots and deltas of one book are one stream for ordering: they share the order key and one
`source_order` numbering, so a snapshot and its first delta at the same nanosecond follow their
sequence everywhere. A sequence written as decimal digits is compared as a number (`5`, `"5"`, and
`"05"` are the same sequence); other text is opaque. `sort_causal` rejects duplicate event IDs,
duplicate source orders, and equal sequences of available events in one channel. An unavailable
marker may repeat the sequence of the message that revealed a gap.

`gap_before` says that events are missing while the numbering goes on. `reset_required` without
`gap_before` says that the source starts its sequence numbers and trade IDs over, so earlier ones
no longer constrain later events. See
[restarted numbering](causal_reconstruction.md#restarted-numbering).

`deterministic_event_id` covers the instrument (exchange, market type, both symbols), the source
row, event and knowledge time, channel, and payload. Two markers built from one template differ by
their `source_order`. The event keeps its own copy of the payload, so changing the original object
later does not affect it.

## Time values

Times, orders, and row indexes are built-in integers. Floats, booleans, and NumPy scalars are
rejected; convert NumPy integers with `int(...)`. Times are Unix nanoseconds, and two checks catch
other units and broken clocks:

- one event or stream cannot hold current nanoseconds next to seconds, milliseconds, or
  microseconds. An event whose times are all in the same wrong unit looks like a valid event of
  1970 and is not detected;
- an observed event may be received at most 60 seconds before its exchange event time
  (`MAX_CLOCK_SKEW_NS`), which allows for a local clock that runs behind. `build_event` and
  `BinanceEventAdapter` accept a smaller `max_clock_skew_ns`; a larger one is an error.

## Availability is not readiness

The contract carries `channel_available`, `channel_ready`, `channel_age_ms`, `gap_before`, and
`reset_required` separately.

- unavailable data has `payload=None`; numeric zero is never a missing-value sentinel;
- a ready event has a payload, and a ready observation has a finite value;
- an available point does not prove a windowed feature has enough history;
- a sequence gap requires reset and makes the stream unavailable;
- a book is unavailable until an available, ready, complete snapshot, and again after any gap or
  unusable book event;
- every other channel, open interest included, publishes complete points and recovers with its next
  ready event;
- a candle cannot become available before its declared window close;
- OI snapshot availability and OI-change readiness are independent;
- channel freshness is stream-local, so one feed cannot make another appear available;
- declared `channel_age_ms` is propagated and combined with elapsed knowledge time exactly once. It
  cannot be smaller than the delay between exchange event time and knowledge time, which is also
  what `build_event` declares by default. A source may round it down to whole milliseconds.

`AvailabilityTracker` relies on what events declare. It does not compare sequences, prices, or
exchange times, so it can report a book as ready that `neot.data.causal_l2` has invalidated because
of a sequence gap, an outdated snapshot, a crossed price, or a late event.

### Open interest

`OpenInterestWindow` follows one instrument and stream. An unavailable, unready, or excluded event,
or one with an invalid value, hides the value until the next ready point, and so does a gap or
reset. As in `AvailabilityTracker`, a point needs no `snapshot_complete` flag to end a gap.

A change is ready only if a point was known at the start of the horizon, was at most
`baseline_tolerance_ms` old at that time (`stale_after_ms` by default), another point followed it,
and no gap lies between the two.

The answer for a decision time depends only on events known before it, so later events never change
it. The window keeps the last `max_points` points; asking for a time before the oldest of them is an
error once older ones have been dropped.

## Quality and provenance

Quality flags represent snapshot completeness, replay quality, crossed/locked state, exclusion,
missing-update diagnostics, clock drift, and notes. `CausalEvent.rejected_by_quality` is true for
`row_excluded` or `FAIL` replay quality, and for a crossed or locked flag on a book event; book and
availability state treat such an event as unavailable. Provenance binds every event to source ID,
revision, remote path, SHA256, raw row index, and time basis. Order-book and availability state is
bound to the source ID, revision, remote path, and time basis, so independent streams cannot
collide or repair one another.

JSON payloads reject unsupported values and non-finite numbers. Text with an unpaired surrogate and
integers of more than 4,300 digits are rejected everywhere, because an event that holds them could
not be hashed or stored. The declarative schema is stored
at `src/neot/schemas/neot_causal_market_v2.schema.json`. `CausalEvent.from_mapping` accepts exactly
the fields of the schema: a missing or unknown one is an error at every level. Tests mutate every
field and require the same verdict from both, except for rules that JSON Schema cannot express:
declared age, clock skew, time units, the candle window, and values without a stored form. Integers
are written without a fraction; a generic JSON Schema validator also accepts `5.0`, the Python
contract does not.

## Failure policy

Malformed identity, invalid timestamps, unknown enum values, non-finite values, unavailable
payloads, impossible availability/readiness combinations, and gap/reset violations raise
`ContractError`. Consumers
must not repair such events with zero-fill or guessed state.
