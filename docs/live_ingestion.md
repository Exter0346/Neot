# Binance public live ingestion

The ingestion package provides dependency-light Binance USD-M public market-data adapters. It does not place
orders, authenticate, read private account data, or write directly to a feature store.

## Boundaries

- `BinanceWebSocketClient` owns public WebSocket subscription, routing, reconnect, malformed-frame
  isolation, staleness checks, and graceful shutdown.
- `BinanceRestClient` owns an explicit allowlist of public REST routes.
- `OpenInterestPoller` converts `/fapi/v1/openInterest` responses into canonical events.
- `EventSink` is the only downstream dependency.
- Every emitted item is a canonical `CausalEvent`.
- Observed events publish on knowledge time and retain exchange timestamps for diagnostics.
- Mark-price payloads expose `mark_price`, which Replay reads for its liquidation check; index price
  remains a separate channel.
- WebSocket events carry `contract_multiplier=1.0`, which lets FLOW report quote notional. Binance
  defines one USD-M contract as one unit of the base asset
  ([contract units](https://www.binance.com/en/support/faq/what-are-usd%E2%93%A2-margined-futures-and-coin-margined-futures-85eac2bba0b342819122dc9bd4745e9b)),
  and `exchangeInfo` publishes no contract size for these symbols, so the value is a constant of the
  adapter. COIN-M contracts are worth a fixed amount of USD instead; their frames are rejected.

The optional `websockets` package is imported lazily. Importing `neot` or using REST does not
require the live extra.

## Stream routing

Binance serves order-book streams (`bookTicker`, `depth`) under `/public` and every other public
stream (`aggTrade`, `markPrice`, `ticker`, `forceOrder`) under `/market`. When this was tested
against the live service, a stream subscribed on the wrong route was accepted and then stayed
silent; Binance does not document that case. The client picks the route for each stream and opens
one connection per route in use, each with its own reconnect. The reconnect delay grows with every
failure up to a maximum and starts again from the first step after a connection that lasted at
least a minute (`BackoffPolicy.reset_after_seconds`), so the daily disconnect by Binance does not
accumulate delay.

`url` is only the host, `wss://fstream.binance.com` by default; a URL with a path is rejected.
Connections use combined `/stream` mode because the stream name is the only thing that tells a
partial-depth frame from a diff-depth frame.

## Causal and fail-closed behavior

- Missing numeric values are invalid; they are never converted to zero.
- Malformed, unknown, duplicate, or causally late frames are rejected and counted in
  `malformed_count`. A rejected frame does not drop the connection, whatever is wrong with it:
  values of the wrong type, numbers too large to convert, unpaired surrogates, and excessive
  nesting are all payload errors.
- In an all-market array, only the invalid items (COIN-M and delivery contracts, symbols outside
  `A-Z0-9`, implausible times) are rejected. They are counted in the adapter's `rejected_items`.
- A rejected event does not make later valid events late or duplicate.
- A depth delta without a valid snapshot produces an unavailable/reset event. If a depth frame is
  rejected, the next delta of that stream still produces it.
- A depth sequence gap invalidates the stream; later deltas are suppressed until a new complete
  snapshot.
- Snapshot/delta state is bound to exchange, market, symbol, source, revision, and logical path;
  one stream cannot recover another stream's invalid book.
- Stale markers retain the original stream identity, carry `payload=None`, and cannot become
  ready. Stateless channels recover on the next valid event; depth and OI history require a new
  valid snapshot/point.
- Ticker traffic cannot make liquidation or OI channels available.
- Cancellation propagates, and active sockets are closed during shutdown.

## Failures and shutdown

`BinanceWebSocketClient.run` ends only after `stop()` or with an error that it cannot handle, in
stale detection as well as in a reader. `stop()` also interrupts a pending reconnect delay.
Everything the client recovers from is counted:

| Failure | Handling | Counter |
|---|---|---|
| Connection lost or refused | reconnect with backoff | `reconnect_count` |
| Binance refuses the `SUBSCRIBE` request | none of its streams is live, so the connection is closed and retried with backoff | `subscription_error_count`, with the reply in `last_subscription_error` |
| The sink raises for a market event | the event is lost; the connection is closed and retried | `sink_error_count` |
| The sink raises for a stale marker | the marker stays due and is tried again at the next scan | `sink_error_count` |
| A frame is malformed | the frame is skipped | `malformed_count` |

A stream name that Binance never accepts is retried forever, with a delay that grows to
`BackoffPolicy.maximum_seconds`, so watch `subscription_error_count`.

## Order books

Partial-depth streams (`<symbol>@depth5`, `@depth10`, `@depth20`, with an optional speed) work
without any bootstrap. Binance sends these frames as `depthUpdate` events, but each one carries the
complete top N levels, so each becomes a `book_snapshot` whose sequence is `u`. A missed frame needs
no recovery. Levels beyond the top N are unknown, not empty.

Diff-depth streams (`<symbol>@depth`) remain unavailable until the caller supplies a REST snapshot
from `/fapi/v1/depth`. Pass it to the adapter under the name of the diff stream, with the symbol
added, because the REST response does not contain one:

```python
frame = {"stream": "btcusdt@depth@500ms", "data": {**rest_response, "s": "BTCUSDT"}}
events = client.adapter.parse(json.dumps(frame), received_ns=time.time_ns())
```

The caller forwards these events to the sink. The adapter follows the
[documented procedure](https://developers.binance.com/docs/derivatives/usds-margined-futures/websocket-market-streams/How-to-manage-a-local-order-book-correctly):
the first delta applied to a snapshot must satisfy `U <= lastUpdateId <= u`, and after that each
`pu` must equal the previous `u`; update IDs are not contiguous. A delta that ends at or before
`lastUpdateId` is already in the snapshot and produces no event, and the one after it is accepted
because its `pu` is `lastUpdateId`. Any other first delta is a sequence gap: the adapter emits a new
reset event, and the caller fetches another snapshot.

A REST response has two times: `E`, when it was produced, and `T`, the last transaction in it. The
snapshot event is stamped with `E`, because nobody can have known the response earlier. A delta that
continues the snapshot may be stamped between the two; its sequence link proves its place, so the
order book does not treat it as late.

The adapter never declares that the update IDs started over. If they did, or if a snapshot carried a
corrupt `lastUpdateId`, the caller has to publish a
[restart marker](causal_reconstruction.md#restarted-numbering) or start a new book.

## Clocks

Receive time comes from the local clock and event time from the exchange, so the two can disagree.
Knowledge time is the later of them and never precedes the receive time. With a local clock that is
behind, knowledge time can equal the exchange event time and ages are understated, down to zero but
never negative. With a clock that is ahead, ages are overstated. Neither interrupts ingestion until
the local clock is more than 60 seconds behind: such events are rejected and counted in
`malformed_count` (`rejected_items` inside an all-market array), and an OI poll counts as failed.
`BinanceEventAdapter(max_clock_skew_ns=...)` sets a tighter bound.

`BinanceEventAdapter` publishes the events and markers of one stream in the order of their arrival,
and an event cannot have been known before the one that arrived earlier. If the local clock says
otherwise, for example because it is behind and a reset marker and the next snapshot fall into one
exchange millisecond, `receive_time_ns` of the later event is raised to one nanosecond after the
knowledge time of the earlier one. In every other case it is the unchanged clock reading.

## Public surface

```python
from neot.ingestion import (
    BinanceRestClient,
    BinanceWebSocketClient,
    EventSink,
    OpenInterestPoller,
)
```

The example `examples/collect_public_binance.py` prints canonical public events. Install the live
extra first:

```powershell
python -m pip install -e ".[live]"
python examples/collect_public_binance.py
```

## Deliberate limitations

- Binance USD-M only; no authenticated/user-data endpoints.
- No order placement or account state.
- No exchange-specific persistent resume cursor.
- No integrated REST snapshot bootstrap for diff-depth subscriptions; partial depth needs none.
- If the local clock is set back while running, OI events, and WebSocket events after a step larger
  than the accepted skew, can get an earlier knowledge time than their predecessors. Strict
  consumers reject them, so keep the clock synchronized. A stale marker that would precede the
  receive time of the last event is counted in `rejected_marker_count` and tried again later.
- No rate-limit telemetry or adaptive request scheduler.
- No real-network test in the deterministic suite; transport tests use fake I/O with synthetic
  frames and a few recorded public ones.
- `markPriceUpdate.r` is the currently announced funding rate, not a claim that funding has
  already settled.
- Sparse `forceOrder` silence is not treated as channel staleness because no liquidation is a
  valid market state; availability is based only on actual liquidation events.

Technical correctness and causal compatibility do not establish market-data completeness or a
trading edge.
