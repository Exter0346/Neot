# Executable labels

`neot.labels` turns a canonical two-sided quote stream into fixed-notional,
after-cost outcomes.  It is a research target builder, not a second backtester.

## Shared execution semantics

The label package imports these primitives from `neot.simulation.replay`:

- `ExecutableQuote`;
- `ExecutionPolicy`;
- `Side`;
- `executable_quote_from_event`;
- `round_trip_utility`.

Consequently, a LONG enters at ask and exits at bid, a SHORT enters at bid and
exits at ask, adverse slippage is applied to every fill, and both actual fill
notionals pay their configured fees.  Integration tests require the terminal
label utility and a Replay trade over the same synthetic path to reconcile.

## Outcomes

`build_executable_labels` produces both:

1. terminal LONG/SHORT utility at a fixed horizon; and
2. an ordered first-passage outcome for a net executable utility barrier.

First passage is evaluated from canonical `BOOK_TICKER` events.  Candle high and
low are never executable evidence.  If both directions cross the barrier at the
earliest timestamp represented by the source, the result is `AMBIGUOUS` rather
than an invented ordering.

Missing, stale, crossed, reset, or gap-affected quote state fails closed.  It is
not converted to zero and is not replaced by mark/index/candle prices.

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
predeclared horizon, delay, fee, or slippage perturbations.

`audit_temporal_domain_shift` is unpaired: it compares outcome populations from
different time/domain cohorts.  Its side-mix, Wasserstein, KS, and utility-shift
statistics must not be interpreted as local label instability.

## Intentional boundary

Labels use fixed notional and do not model portfolio compounding, one-position
arbitration, margin liquidation, funding, or position sizing.  Those are policy
and accounting concerns handled by Replay.  This keeps the target generic and
prevents portfolio assumptions from being duplicated inside label generation.
