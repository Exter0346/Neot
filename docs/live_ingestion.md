# Binance public live ingestion

The ingestion package provides dependency-light Binance USD-M public market-data adapters. It does not place
orders, authenticate, read private account data, or write directly to a feature store.

## Boundaries

- `BinanceWebSocketClient` owns public WebSocket subscription, reconnect, malformed-frame
  isolation, staleness checks, and graceful shutdown.
- `BinanceRestClient` owns an explicit allowlist of public REST routes.
- `OpenInterestPoller` converts `/fapi/v1/openInterest` responses into canonical events.
- `EventSink` is the only downstream dependency.
- Every emitted item is a canonical `CausalEvent`.
- Observed events publish on knowledge time and retain exchange timestamps for diagnostics.
- Mark-price payloads expose executable `mark_price`; index price remains a separate channel.

The optional `websockets` package is imported lazily. Importing `neot` or using REST does not
require the live extra.

## Causal and fail-closed behavior

- Missing numeric values are invalid; they are never converted to zero.
- Malformed, unknown, duplicate, or causally late frames are rejected.
- A depth delta without a valid snapshot produces an unavailable/reset event.
- A depth sequence gap invalidates the stream; later deltas are suppressed until a new complete
  snapshot.
- Snapshot/delta state is bound to exchange, market, symbol, source, revision, and logical path;
  one stream cannot recover another stream's invalid book.
- Stale markers retain the original stream identity, carry `payload=None`, and cannot become
  ready. Stateless channels recover on the next valid event; depth and OI history require a new
  valid snapshot/point.
- Ticker traffic cannot make liquidation or OI channels available.
- Cancellation propagates, and an active socket is closed during shutdown.

Partial depth snapshots (`lastUpdateId` plus full sides) are supported. Diff-depth streams remain
unavailable until an external valid snapshot is supplied. The adapter intentionally does not hide
this requirement behind an inferred or partial book.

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
- No integrated REST snapshot bootstrap for diff-depth subscriptions.
- No rate-limit telemetry or adaptive request scheduler.
- No real-network test in the deterministic suite; all transport tests use synthetic/fake I/O.
- `markPriceUpdate.r` is the currently announced funding rate, not a claim that funding has
  already settled.
- Sparse `forceOrder` silence is not treated as channel staleness because no liquidation is a
  valid market state; availability is based only on actual liquidation events.

Technical correctness and causal compatibility do not establish market-data completeness or a
trading edge.
