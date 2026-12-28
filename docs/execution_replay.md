# Execution replay

`neot.simulation.replay` turns causal signals and canonical market events into
trades, marked equity, and a reconciled ledger. It holds one position at a time
and fills market orders at the best quote. It is an accounting model, not an
exchange matching engine.

The engine consumes two channels per instrument: `BOOK_TICKER` for every fill and
`MARK_PRICE` for the liquidation trigger. Mark, index, and candle prices never
replace a missing quote.

`ReplayEngine.run` requires `utc_day_ids`, the days since 1970-01-01 UTC that the run
covers. Every event, signal, and reached maximum holding time must fall on one of them,
or the run raises. Days without trades still get their two 12-hour blocks. With
`ReplayPolicy(require_explicit_day_ids=False)`, `None` takes the days from the data.

## Order of work inside one timestamp

Time is the knowledge time of an event. All events and signals that share a
timestamp are processed as one group:

1. The book of each instrument becomes the **last** quote of the timestamp in
   canonical order.
2. Mark prices are applied one by one in canonical order. Each mark of the held
   instrument is checked for liquidation, and the first one that triggers closes
   the position, even if a later mark of the same timestamp recovers.
3. A position that reaches its maximum holding time closes.
4. `EXIT` signals run, then `ENTER` signals.

So an order at a timestamp sees the last quote of that timestamp and never a later
one. There is no order latency; add it to the signal time. Earlier quotes of the
same timestamp are never executable, and executable labels use the same rule.

`EXIT` closes the held instrument. If it names a side, the side must match, or the
signal is recorded as `POSITION_MISMATCH`. If several instruments receive `ENTER`
at once, the highest confidence wins, then the symbol, then the signal id. The others are
not tried when the risk model or the margin check then rejects the winner, so that
timestamp ends without an entry.

## What happened to a signal

Every signal gets one `SignalRecord`:

| Status | Meaning |
|---|---|
| `EXECUTED` | `ENTER` opened a position, or `EXIT` closed one |
| `LIQUIDATED` | the position this `ENTER` opened was liquidated later |
| `PORTFOLIO_BUSY` | `ENTER` while any position was open, also in the same instrument |
| `SIMULTANEOUS_ARBITRATION_LOSS` | another `ENTER` of the same timestamp ranked higher |
| `DATA_NOT_READY` | no fresh quote or no fresh mark |
| `RISK_REJECTED` | the risk model refused, or margin plus entry fee exceeds the equity |
| `STOPPED` | equity is zero, so no later entry is considered |
| `NO_POSITION` | `EXIT` while no position was open |
| `POSITION_MISMATCH` | `EXIT` for another instrument or side than the open position |

`EXIT` runs first, so a position can be closed and another opened at one timestamp.

## Fills and costs

| Order | LONG | SHORT |
|---|---|---|
| Entry | `ask * (1 + slippage)` | `bid * (1 - slippage)` |
| Exit | `bid * (1 - slippage)` | `ask * (1 + slippage)` |

`quantity = notional / entry fill`. Each fee is `quantity * fill price * rate`, with
separate rates for entry, exit, and liquidation. One function settles all of this
for closed trades, marked equity, and label utility.

## Isolated margin and the loss limit

The entry fee is paid on top of the margin, so an entry requires
`margin + entry fee <= equity`; otherwise the signal is `RISK_REJECTED`. For the
built-in risk models the engine also applies this rule at construction, to the largest
position they would open with the starting equity, `max_notional_usd` included. A margin
fraction of 1.0 is therefore valid only without an entry fee. Because of the notional cap
a configuration that passes can still be rejected later, when the equity is smaller.

A position can lose at most `margin + entry fee`. This holds for every exit reason
and for every marked-equity point, so equity cannot fall below zero and drawdown
cannot exceed 100%. The part of a loss beyond the limit is reported in
`Trade.absorbed_loss_usd`, and its total in `ReplayMetrics.absorbed_loss_usd`; no
account pays it. A strategy whose profit is small next to that total lives off the loss
limit, not off its signals. Every trade satisfies

```text
gross_pnl - entry_fee - exit_fee + absorbed_loss = net_pnl
```

## Liquidation

A mark price `m` triggers liquidation when

```text
margin + gross PnL at m - liquidation fee at m <= quantity * m * maintenance_margin_rate
```

The entry fee is not part of the margin and does not move this threshold. The check
also runs on the current mark right after an entry.

The fill is the **worst** of three prices: the exit fill at the book, the mark that
triggered it, and the entry price. A book that lags the mark therefore cannot soften
a liquidation, and a liquidation cannot book a profit. The entry price matters only
when the maintenance requirement is larger than the posted margin. Margin that
remains after the fill and the liquidation fee is returned.

## Marked equity

While a position is open, marked equity is what closing it now would leave: equity
before the trade plus the net PnL of an exit at the current book, after both fees
and the loss limit. It is recorded at the entry, at each timestamp with a quote or
mark of the held instrument, and at the close. Drawdown is measured on this series,
so moves inside one timestamp or between events are not visible in it.

12-hour blocks are half-open: `[start, end)`. An event at exactly 12:00 belongs to
the second block of the day, both for its equity and for the entry count.

## Missing data

A quote or mark is fresh while its declared age plus the time since it was known
does not exceed `max_quote_age_ns` or `max_mark_age_ns`. An `ENTER` signal without
both is `DATA_NOT_READY`.

While a position is open, its instrument must stay observed. The run raises
`INVALID_RUN_POST_ENTRY_ACCOUNTING_GAP` when

- the previous quote or mark is no longer fresh when the next one arrives, even if
  both channels resume in the same instant;
- an event of the instrument or an order on it finds a stale quote or mark;
- a stream reports a gap, a reset, unready state, or an event that its own quality
  flags reject;
- the book is locked or crossed after the last quote of a timestamp; or
- the quotes or marks of the instrument stop and are no longer fresh when the run ends.

A locked or crossed book of any other instrument only makes that instrument
unavailable until its next valid quote. A malformed ready event, such as a zero price,
always raises.

### The end of a run

A run ends at its last event of any instrument or channel or at its last signal,
whichever is later. A position that is still open then is closed there, at its last
quote, with `END_OF_REPLAY`, or raises if `close_open_position_at_end` is false. This also
applies to a position whose maximum holding time ends after the run: no data is missing, the
run is just too short for it. Such a trade was held for less than `max_holding_ns`, while a
[label](executable_labels.md) needs data up to its horizon. To compare the two, stop entries
one maximum holding time before the data ends.

A stream that dies earlier is not a normal end: nobody knows what happened to the
position, and a feed often dies in the very crash that caused the loss. Other instruments
therefore never make the held one stale sooner than its own data does, but they do show
that time went on. A run on one instrument has no such witness: if its quotes and marks stop
together, the run simply ends there.

### Choosing the age limits

**A healthy but quiet instrument can invalidate a run.** Both limits default to 5 seconds.
Venues such as Binance send `bookTicker` only when the best quote changes, so a book that
does not move for longer than the limit looks exactly like a dead stream. The age that an
event declares counts on top: marks that arrive every 3 seconds and are 2.5 seconds old
on arrival reach 5.5 seconds and fail.

- Set each limit above the longest normal interval between events of the *least* active
  instrument you hold, plus the largest declared age. Measure both on the data.
- The limit is also the longest outage that goes unnoticed, and the oldest price an order
  can fill at. If a sparse instrument needs a limit that is too long for that, use a source
  that repeats its state, such as periodic book snapshots, or leave the instrument out.

## Supported markets

| Market type | Support |
|---|---|
| `PERPETUAL`, `DATED_FUTURE` | LONG and SHORT, linear in the quote currency |
| `SPOT` | LONG with notional up to the margin; it still needs a `MARK_PRICE` stream |
| `INVERSE_PERPETUAL`, `UNKNOWN` | rejected with `UnsupportedMarketError` |

## Reconciliation

Before a result is returned, the engine checks that each trade satisfies the
identity above, that trade PnL sums to the change in equity, and that 12-hour
blocks sum to the same change. The tolerance is a few floating-point rounding
errors per term at the size of the account, not a fixed dollar amount.

## Metrics

`win_rate` and `after_cost_expectancy_bps` (total net PnL over total entry notional) are averages
over trades. A run without trades has none, so both are `None`, not zero. `absorbed_loss_usd` is
the total of the losses beyond the isolated margins.

## Not modelled

- funding payments;
- queue position, partial fills, and limit orders;
- market impact and depth beyond the best quote, whatever the order size;
- latency between a signal and its fill;
- venue-specific liquidation engines, tiered maintenance margin, and insurance or
  auto-deleveraging mechanisms;
- cross margin, several positions at once, and adding margin to an open position.
