# Executable labels

`neot.labels` turns a canonical two-sided quote stream into fixed-notional,
after-cost outcomes.  It is a research target builder, not a second backtester.

## Shared execution semantics

The label package imports these primitives from `neot.simulation.replay`:

- `ExecutableQuote`, `QuoteObservation`, `ExecutionPolicy`, and `Side`;
- `observe_quote` and `is_stream_lost`, which read quotes and stream state;
- `round_trip_utility`, which prices a round trip;
- `require_linear_market`, which rejects unsupported markets.

Consequently, a LONG enters at ask and exits at bid, a SHORT enters at bid and
exits at ask, adverse slippage is applied to every fill, and both actual fill
notionals pay their configured fees.  Integration tests require label utilities,
hit times, and peaks to equal the Replay trades that exit at the same times, on
random paths with several quotes per timestamp.  They also require both to refuse a
path whose quotes stop too early for the horizon while the run goes on.  The two differ
in two places.  A label has no margin, so it has no liquidation and no loss limit.  And
where a run ends before the horizon, Replay closes the position at its last quote with
`END_OF_REPLAY`, while the label still needs data up to the horizon.

A label needs both directions, so only linear markets that can be shorted are
supported: `PERPETUAL` and `DATED_FUTURE`.  Other market types are rejected.

## Outcomes

`build_executable_labels` produces both:

1. terminal LONG/SHORT utility at a fixed horizon; and
2. an ordered first-passage outcome for a net executable utility barrier.

First passage is evaluated from canonical `BOOK_TICKER` events.  Candle high and
low are never executable evidence.  As in [Replay](execution_replay.md), only the
last quote of a timestamp is executable; earlier quotes of the same timestamp are
not part of the path.  One quote cannot pay both directions, so the outcome is
`LONG_FIRST`, `SHORT_FIRST`, or `NO_HIT`.  A barrier counts as hit when utility is
equal to it or above.

## Window and missing data

A label reads the quotes of its instrument from the last one known at entry to the
horizon, both included.  Nothing outside this window can change it or make it fail.

Inside the window the label is unavailable and `LabelContractError` is raised when

- there is no usable quote at entry, or none after entry;
- the previous quote is older than `max_quote_age_ns` when the next one arrives, at
  entry, or at the horizon.  A hole, or a stream that ends too early, is never reported
  as `NO_HIT`;
- the stream reports a gap, a reset, unready state, or an event that its own quality
  flags reject after entry, even after a barrier was hit.  At the entry time itself such
  an event counts only if no valid quote follows it in the same timestamp; or
- the last quote of a timestamp is locked, crossed, or malformed.

Missing state is not converted to zero and is not replaced by mark/index/candle
prices.  Labels do not read mark prices, so a hole in the mark stream invalidates a
Replay run but not a label.

## Causal boundary

`ObservationPrefix` lists the event/observation timestamps available to the
model.  Every timestamp must be at or before `decision_time_ns`.  The label
builder may read the future suffix only after this prefix has been validated.

`compare_same_future_outcome` accepts two labels only when instrument, decision,
entry, horizon, entry/terminal executable quotes, execution costs, target
thresholds, and future-path fingerprint are identical.  This prevents an
incremental-information comparison from quietly changing its outcome window.

## Stability versus domain shift

`audit_label_stability` is paired: the same candidate event is re-labelled under
predeclared horizon, delay, fee, or slippage perturbations.  Without perturbations
the flip rates are `None`, not zero.  `summarize_label_instability` requires every
pair to share its instrument and decision time.

`audit_temporal_domain_shift` is unpaired: it compares outcome populations from
different time/domain cohorts.  All labels must share one definition: horizon,
entry delay, notional, costs, and thresholds.  Its side-mix, Wasserstein, KS, and
utility-shift statistics must not be interpreted as local label instability.

## Intentional boundary

Labels use fixed notional and do not model portfolio compounding, one-position
arbitration, margin liquidation, or position sizing.  Those are policy
and accounting concerns handled by Replay.  This keeps the target generic and
prevents portfolio assumptions from being duplicated inside label generation.
Neither Labels nor Replay models funding payments.
