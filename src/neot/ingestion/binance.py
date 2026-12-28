"""Canonical public Binance USD-M WebSocket ingestion."""

from __future__ import annotations

import asyncio
import json
import math
import re
import time
import urllib.parse
from collections.abc import AsyncIterator, Callable, Mapping
from dataclasses import dataclass, field
from functools import partial
from typing import Protocol, TypeAlias, cast

from neot.data.cache_identity import canonical_digest
from neot.data.canonical_events import (
    build_event,
    causal_order_key,
    require_clock_skew,
    state_key,
)
from neot.data.contracts import (
    MAX_CLOCK_SKEW_NS,
    CausalEvent,
    Channel,
    ContractError,
    JsonValue,
    MarketType,
    Provenance,
    QualityFlags,
    ReplayQuality,
    TimeBasis,
)
from neot.ingestion.reconnect import AsyncSleep, BackoffPolicy, run_with_reconnect
from neot.ingestion.rest import EventSink, is_public_endpoint, stale_event_from

BINANCE_USDM_WS = "wss://fstream.binance.com"
# Binance serves order-book streams under /public and every other public stream under /market.
_PUBLIC_ROUTE_KINDS = ("bookTicker", "depth", "rpiDepth")
_PARTIAL_DEPTH_STREAM = re.compile(r"@depth(?:5|10|20)(?:@\d+ms)?$")
# One USD-M contract is one unit of its base asset, so every quantity is a base-asset amount.
# COIN-M contracts have a quote value instead; their frames and symbols are rejected.
_USDM_CONTRACT_MULTIPLIER = 1.0
ClockNs = Callable[[], int]
JsonObject: TypeAlias = dict[str, JsonValue]


class BinancePayloadError(ValueError):
    """Raised when a known Binance event violates its wire contract."""


class BinanceSubscriptionError(BinancePayloadError):
    """Raised when Binance refuses a request, so its streams will not deliver anything."""


class WebSocketConnection(Protocol):
    def __aiter__(self) -> AsyncIterator[str | bytes]: ...

    async def send(self, payload: str) -> None: ...

    async def close(self) -> None: ...


class WebSocketConnector(Protocol):
    async def __call__(self, url: str) -> WebSocketConnection: ...


@dataclass(slots=True)
class WebsocketsConnector:
    """Optional runtime adapter; importing NEOT does not require websockets."""

    open_timeout: float = 20.0
    close_timeout: float = 5.0
    max_size: int = 32 * 1024 * 1024
    max_queue: int = 8192

    async def __call__(self, url: str) -> WebSocketConnection:
        try:
            import websockets  # type: ignore[import-not-found, unused-ignore]
        except ImportError as error:
            raise RuntimeError("install neot[live] to use Binance WebSocket ingestion") from error
        return cast(
            WebSocketConnection,
            await websockets.connect(
                url,
                ping_interval=60,
                ping_timeout=60,
                open_timeout=self.open_timeout,
                close_timeout=self.close_timeout,
                max_size=self.max_size,
                max_queue=self.max_queue,
            ),
        )


def _symbol(value: object) -> str:
    if not isinstance(value, str):
        raise BinancePayloadError("event symbol must be text")
    # Checked before the case mapping, which turns some other letters into ASCII ones.
    if not value.isascii() or not value.isalnum():
        raise BinancePayloadError("event symbol must be ASCII alphanumeric")
    return value.upper()


def _finite(value: object, name: str, *, positive: bool = False) -> float:
    if isinstance(value, bool) or not isinstance(value, (str, int, float)):
        raise BinancePayloadError(f"{name} must be numeric")
    try:
        result = float(value)
    except (OverflowError, ValueError) as error:
        raise BinancePayloadError(f"{name} must be numeric") from error
    if not math.isfinite(result) or (positive and result <= 0):
        qualifier = "positive" if positive else "finite"
        raise BinancePayloadError(f"{name} must be {qualifier}")
    return result


def _non_negative(value: object, name: str) -> float:
    result = _finite(value, name)
    if result < 0:
        raise BinancePayloadError(f"{name} must be non-negative")
    return result


def _integer(value: object, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, (str, int)):
        raise BinancePayloadError(f"{name} must be an integer")
    try:
        result = int(value)
    except ValueError as error:
        raise BinancePayloadError(f"{name} must be an integer") from error
    if result < 0:
        raise BinancePayloadError(f"{name} cannot be negative")
    return result


def _refusal(payload: Mapping[object, object]) -> str | None:
    """Return the error of a refused request, in the documented form or wrapped in ``error``."""

    error = payload.get("error")
    if error is None and "code" in payload and "msg" in payload:
        error = {"code": payload["code"], "msg": payload["msg"]}
    return None if error is None else str(error)[:200]


def _event_time_ns(payload: Mapping[str, object], *, fallback_ns: int) -> int:
    for key in ("E", "T"):
        if key in payload:
            return _integer(payload[key], key) * 1_000_000
    return fallback_ns


def _levels(value: object, side: str, *, allow_empty: bool = False) -> list[list[JsonValue]]:
    if not isinstance(value, list) or (not value and not allow_empty):
        qualifier = "an array" if allow_empty else "a non-empty array"
        raise BinancePayloadError(f"{side} levels must be {qualifier}")
    result: list[list[JsonValue]] = []
    for level in value:
        if not isinstance(level, list) or len(level) < 2:
            raise BinancePayloadError(f"{side} level must contain price and quantity")
        price = _finite(level[0], f"{side} price", positive=True)
        quantity = _non_negative(level[1], f"{side} quantity")
        result.append([price, quantity])
    return result


@dataclass(slots=True)
class BinanceEventAdapter:
    """Stateful adapter from documented public wire frames to canonical causal events.

    ``max_clock_skew_ns`` is how far the local clock may be behind the exchange clock before an
    event is rejected.

    The events and markers of one stream are published in causal order. A later one cannot have
    been known earlier, but a local clock that is behind or set back can say so, or can leave two
    of them at one instant. Such an event counts as received one nanosecond after the previous one
    became known. A clock that is wrong by more than ``max_clock_skew_ns`` is not corrected.
    """

    max_clock_skew_ns: int = MAX_CLOCK_SKEW_NS
    _source_order: int = field(default=0, init=False)
    _depth_sequence: dict[tuple[str, str], int] = field(default_factory=dict, init=False)
    _depth_bootstrap: set[tuple[str, str]] = field(default_factory=set, init=False)
    _depth_unavailable: set[tuple[str, str]] = field(default_factory=set, init=False)
    _last_event: dict[tuple[str, Channel, str], tuple[int, int | None, str]] = field(
        default_factory=dict, init=False
    )
    _last_published: dict[tuple[str, ...], CausalEvent] = field(default_factory=dict, init=False)
    rejected_items: int = field(default=0, init=False)

    def __post_init__(self) -> None:
        require_clock_skew(self.max_clock_skew_ns)

    def _next_order(self) -> int:
        self._source_order += 1
        return self._source_order

    def _publish(self, create: Callable[[int], CausalEvent], received_ns: int) -> CausalEvent:
        """Create an event and move its receive time if it would precede the previous one."""

        event = create(received_ns)
        key = state_key(event)
        last = self._last_published.get(key)
        if (
            last is not None
            and causal_order_key(event) <= causal_order_key(last)
            and last.knowledge_time_ns - received_ns <= self.max_clock_skew_ns
        ):
            event = create(last.knowledge_time_ns + 1)
        self._last_published[key] = event
        return event

    def stale_marker(
        self,
        template: CausalEvent,
        *,
        observed_at_ns: int,
        reason: str,
        requires_snapshot: bool = False,
    ) -> CausalEvent:
        """Publish an unavailable marker for the stream of *template*."""

        order = self._next_order()

        def create(observed_ns: int) -> CausalEvent:
            return stale_event_from(
                template,
                observed_at_ns=observed_ns,
                source_order=order,
                reason=reason,
                requires_snapshot=requires_snapshot,
            )

        return self._publish(create, observed_at_ns)

    def _build(
        self,
        *,
        channel: Channel,
        symbol: str,
        event_time_ns: int,
        received_ns: int,
        stream_name: str,
        payload: JsonObject,
        source_sequence: int | None = None,
        previous_source_sequence: int | None = None,
        snapshot_complete: bool | None = None,
        track_identity: bool = True,
    ) -> CausalEvent:
        identity = (event_time_ns, source_sequence, canonical_digest(payload))
        key = (symbol, channel, stream_name or channel.value)
        if track_identity:
            previous = self._last_event.get(key)
            if previous is not None:
                if event_time_ns < previous[0]:
                    raise BinancePayloadError("late event violates causal channel ordering")
                if identity == previous:
                    raise BinancePayloadError("duplicate event violates canonical ingestion")
        order = self._next_order()
        create = partial(
            build_event,
            exchange="binance",
            market_type=MarketType.PERPETUAL,
            canonical_symbol=symbol,
            exchange_symbol=symbol,
            exchange_event_time_ns=event_time_ns,
            source_time_ns=event_time_ns,
            source_order=order,
            source_sequence=source_sequence,
            previous_source_sequence=previous_source_sequence,
            channel=channel,
            provenance=Provenance(
                source_id="binance_usdm_ws",
                revision="binance_usdm_live_v1",
                remote_path=stream_name or channel.value,
                sha256=canonical_digest(payload),
                raw_row_index=order,
                contract_multiplier=_USDM_CONTRACT_MULTIPLIER,
                time_basis=TimeBasis.OBSERVED_TIME,
            ),
            payload=payload,
            quality=QualityFlags(
                snapshot_complete=snapshot_complete,
                replay_quality=ReplayQuality.PASS,
            ),
            max_clock_skew_ns=self.max_clock_skew_ns,
        )
        if not track_identity:
            return create(receive_time_ns=received_ns)
        event = self._publish(lambda known_ns: create(receive_time_ns=known_ns), received_ns)
        # Only an accepted event may make later ones late or duplicate.
        self._last_event[key] = identity
        return event

    def _market_state(
        self, payload: Mapping[str, object], received_ns: int, stream_name: str
    ) -> tuple[CausalEvent, ...]:
        symbol = _symbol(payload.get("s"))
        data: JsonObject = {
            "last_price": _finite(payload.get("c"), "last price", positive=True),
            "price_change_percent": _finite(payload.get("P"), "price change percent"),
            "quote_volume": _non_negative(payload.get("q"), "quote volume"),
        }
        return (
            self._build(
                channel=Channel.MARKET_STATE,
                symbol=symbol,
                event_time_ns=_event_time_ns(payload, fallback_ns=received_ns),
                received_ns=received_ns,
                stream_name=stream_name,
                payload=data,
            ),
        )

    def _mark_bundle(
        self, payload: Mapping[str, object], received_ns: int, stream_name: str
    ) -> tuple[CausalEvent, ...]:
        symbol = _symbol(payload.get("s"))
        event_time = _event_time_ns(payload, fallback_ns=received_ns)
        values: tuple[tuple[Channel, JsonObject], ...] = (
            (
                Channel.MARK_PRICE,
                {"mark_price": _finite(payload.get("p"), "mark price", positive=True)},
            ),
            (
                Channel.INDEX_PRICE,
                {"index_price": _finite(payload.get("i"), "index price", positive=True)},
            ),
            (
                Channel.FUNDING,
                {
                    "rate": _finite(payload.get("r"), "funding rate"),
                    "next_funding_time_ms": _integer(payload.get("T"), "next funding time"),
                },
            ),
        )
        return tuple(
            self._build(
                channel=channel,
                symbol=symbol,
                event_time_ns=event_time,
                received_ns=received_ns,
                stream_name=stream_name,
                payload=data,
            )
            for channel, data in values
        )

    def _book_ticker(
        self, payload: Mapping[str, object], received_ns: int, stream_name: str
    ) -> tuple[CausalEvent, ...]:
        symbol = _symbol(payload.get("s"))
        data: JsonObject = {
            "bid_price": _finite(payload.get("b"), "bid price", positive=True),
            "bid_quantity": _non_negative(payload.get("B"), "bid quantity"),
            "ask_price": _finite(payload.get("a"), "ask price", positive=True),
            "ask_quantity": _non_negative(payload.get("A"), "ask quantity"),
        }
        bid = data["bid_price"]
        ask = data["ask_price"]
        assert isinstance(bid, float) and isinstance(ask, float)
        if bid >= ask:
            raise BinancePayloadError("bookTicker must have bid below ask")
        sequence = _integer(payload["u"], "update id") if "u" in payload else None
        return (
            self._build(
                channel=Channel.BOOK_TICKER,
                symbol=symbol,
                event_time_ns=_event_time_ns(payload, fallback_ns=received_ns),
                received_ns=received_ns,
                stream_name=stream_name,
                payload=data,
                source_sequence=sequence,
            ),
        )

    def _trade(
        self, payload: Mapping[str, object], received_ns: int, stream_name: str
    ) -> tuple[CausalEvent, ...]:
        symbol = _symbol(payload.get("s"))
        buyer_is_maker = payload.get("m")
        if not isinstance(buyer_is_maker, bool):
            raise BinancePayloadError("aggTrade m must be boolean")
        trade_id = _integer(payload.get("a"), "aggregate trade id")
        data: JsonObject = {
            "trade_id": str(trade_id),
            "side": "sell" if buyer_is_maker else "buy",
            "price": _finite(payload.get("p"), "trade price", positive=True),
            "quantity": _finite(payload.get("q"), "trade quantity", positive=True),
        }
        return (
            self._build(
                channel=Channel.TRADE,
                symbol=symbol,
                event_time_ns=_event_time_ns(payload, fallback_ns=received_ns),
                received_ns=received_ns,
                stream_name=stream_name,
                payload=data,
                source_sequence=trade_id,
            ),
        )

    def _depth(
        self, payload: Mapping[str, object], received_ns: int, stream_name: str
    ) -> tuple[CausalEvent, ...]:
        symbol = _symbol(payload.get("s"))
        event_time = _event_time_ns(payload, fallback_ns=received_ns)
        # One explicit wire stream owns both snapshot and delta channels.
        stream_name = stream_name or f"{symbol.lower()}@depth"
        depth_key = (symbol, stream_name)
        # A partial-depth frame has the fields of a delta but carries every level of its top N.
        partial_depth = _PARTIAL_DEPTH_STREAM.search(stream_name) is not None
        if partial_depth or ("lastUpdateId" in payload and "u" not in payload):
            bids = _levels(payload.get("b", payload.get("bids")), "bid")
            asks = _levels(payload.get("a", payload.get("asks")), "ask")
            if partial_depth:
                sequence = _integer(payload.get("u"), "final update id")
            else:
                sequence = _integer(payload["lastUpdateId"], "lastUpdateId")
            snapshot = self._build(
                channel=Channel.BOOK_SNAPSHOT,
                symbol=symbol,
                event_time_ns=event_time,
                received_ns=received_ns,
                stream_name=stream_name,
                payload={
                    "bids": cast(JsonValue, bids),
                    "asks": cast(JsonValue, asks),
                },
                source_sequence=sequence,
                snapshot_complete=True,
            )
            if not partial_depth:
                self._depth_sequence[depth_key] = sequence
                self._depth_bootstrap.add(depth_key)
                self._depth_unavailable.discard(depth_key)
            return (snapshot,)
        bids = _levels(payload.get("b", payload.get("bids")), "bid", allow_empty=True)
        asks = _levels(payload.get("a", payload.get("asks")), "ask", allow_empty=True)
        if not bids and not asks:
            raise BinancePayloadError("depth delta must contain at least one update")
        first = _integer(payload.get("U"), "first update id")
        final = _integer(payload.get("u"), "final update id")
        if "pu" not in payload:
            raise BinancePayloadError("USD-M depth delta requires previous final update id")
        previous = _integer(payload["pu"], "previous final update id")
        if first > final:
            raise BinancePayloadError("depth first update id cannot exceed final update id")
        updates: list[JsonValue] = []
        updates.extend([["bid", level[0], level[1]] for level in bids])
        updates.extend([["ask", level[0], level[1]] for level in asks])
        known = self._depth_sequence.get(depth_key)
        bootstrap = depth_key in self._depth_bootstrap
        if known is not None and bootstrap and final <= known:
            return ()  # already contained in the snapshot
        # USD-M update ids are not contiguous: each delta names its predecessor in pu. By the
        # documented rule the first delta applied to a snapshot has U <= lastUpdateId <= u. One
        # that ends exactly there was skipped above, and its successor names lastUpdateId in pu.
        linked = previous == known
        if known is None or not (linked or (bootstrap and previous < first <= known)):
            if depth_key in self._depth_unavailable:
                return ()
            template = self._build(
                channel=Channel.BOOK_DELTA,
                symbol=symbol,
                event_time_ns=event_time,
                received_ns=received_ns,
                stream_name=stream_name,
                payload={"updates": updates},
                source_sequence=final,
                previous_source_sequence=previous,
                track_identity=False,
            )
            marker = self.stale_marker(
                template,
                observed_at_ns=received_ns,
                reason=(
                    "binance_depth_missing_snapshot"
                    if known is None
                    else "binance_depth_sequence_gap"
                ),
                requires_snapshot=True,
            )
            # Later deltas are suppressed only once the marker exists.
            self._depth_sequence.pop(depth_key, None)
            self._depth_bootstrap.discard(depth_key)
            self._depth_unavailable.add(depth_key)
            return (marker,)
        event = self._build(
            channel=Channel.BOOK_DELTA,
            symbol=symbol,
            event_time_ns=event_time,
            received_ns=received_ns,
            stream_name=stream_name,
            payload={"updates": updates},
            source_sequence=final,
            previous_source_sequence=known,
        )
        self._depth_sequence[depth_key] = final
        self._depth_bootstrap.discard(depth_key)
        return (event,)

    def _liquidation(
        self, payload: Mapping[str, object], received_ns: int, stream_name: str
    ) -> tuple[CausalEvent, ...]:
        order = payload.get("o")
        if not isinstance(order, Mapping):
            raise BinancePayloadError("forceOrder requires nested order object")
        symbol = _symbol(order.get("s"))
        side = order.get("S")
        if not isinstance(side, str) or side not in {"BUY", "SELL"}:
            raise BinancePayloadError("liquidation side must be BUY or SELL")
        data: JsonObject = {
            "side": side.lower(),
            "price": _finite(order.get("ap") or order.get("p"), "liquidation price", positive=True),
            "quantity": _finite(order.get("q"), "liquidation quantity", positive=True),
            "order_type": str(order.get("o") or "unknown"),
            "status": str(order.get("X") or "unknown"),
        }
        if "T" in order:
            data["trade_time_ms"] = _integer(order["T"], "liquidation trade time")
        return (
            self._build(
                channel=Channel.LIQUIDATION,
                symbol=symbol,
                event_time_ns=_event_time_ns(payload, fallback_ns=received_ns),
                received_ns=received_ns,
                stream_name=stream_name,
                payload=data,
            ),
        )

    def _parse_item(
        self, item: object, received_ns: int, stream_name: str
    ) -> tuple[CausalEvent, ...]:
        try:
            return self._convert(item, received_ns, stream_name)
        except (BinancePayloadError, ContractError):
            raise
        except (OverflowError, RecursionError, TypeError, ValueError) as error:
            # Values of the wrong type or size are a defect of the frame, not of the connection.
            raise BinancePayloadError(
                f"frame holds an unusable value ({type(error).__name__})"
            ) from error

    def _convert(self, item: object, received_ns: int, stream_name: str) -> tuple[CausalEvent, ...]:
        if not isinstance(item, Mapping):
            raise BinancePayloadError("WebSocket payload must be an object or object array")
        if item.get("st") not in (None, 1):
            raise BinancePayloadError("non USD-M merged-stream payload rejected")
        event_type = item.get("e")
        if event_type == "24hrTicker":
            return self._market_state(item, received_ns, stream_name)
        if event_type == "markPriceUpdate":
            return self._mark_bundle(item, received_ns, stream_name)
        if event_type == "bookTicker":
            return self._book_ticker(item, received_ns, stream_name)
        if event_type == "aggTrade":
            return self._trade(item, received_ns, stream_name)
        if event_type == "depthUpdate" or "lastUpdateId" in item:
            return self._depth(item, received_ns, stream_name)
        if event_type == "forceOrder":
            return self._liquidation(item, received_ns, stream_name)
        raise BinancePayloadError(f"unsupported or missing Binance event type: {event_type}")

    def parse(self, raw: str | bytes, *, received_ns: int) -> tuple[CausalEvent, ...]:
        try:
            text = raw.decode("utf-8") if isinstance(raw, bytes) else raw
            decoded = json.loads(text)
        except (RecursionError, ValueError) as error:  # encoding, syntax, nesting, or huge number
            raise BinancePayloadError("WebSocket frame is not valid UTF-8 JSON") from error
        stream_name = ""
        payload: object = decoded
        if isinstance(decoded, Mapping) and "data" in decoded:
            stream_name = str(decoded.get("stream") or "")
            payload = decoded["data"]
        if isinstance(payload, Mapping):
            refusal = _refusal(payload)
            if refusal is not None:
                raise BinanceSubscriptionError(f"Binance refused a request: {refusal}")
            if payload.get("result") is None and "id" in payload:
                return ()
        if not isinstance(payload, list):
            return self._parse_item(payload, received_ns, stream_name)
        # All-market arrays mix in COIN-M, delivery, and non-ASCII symbols. Those items are rejected
        # one by one, so they cannot take the valid symbols of the same frame down with them.
        events: list[CausalEvent] = []
        rejection: ValueError | None = None
        for item in payload:
            try:
                events.extend(self._parse_item(item, received_ns, stream_name))
            except (BinancePayloadError, ContractError) as error:
                self.rejected_items += 1
                rejection = error
        if rejection is not None and not events:
            raise rejection
        return tuple(events)


@dataclass(slots=True)
class ChannelStaleness:
    thresholds_ns: Mapping[Channel, int]
    _seen: dict[tuple[str, ...], tuple[int, CausalEvent]] = field(default_factory=dict, init=False)
    _emitted: set[tuple[str, ...]] = field(default_factory=set, init=False)

    def observe(self, event: CausalEvent, *, monotonic_ns: int) -> None:
        key = state_key(event)
        if event.channel in self.thresholds_ns and event.channel_available:
            self._seen[key] = (monotonic_ns, event)
            self._emitted.discard(key)

    def due(self, *, monotonic_ns: int) -> tuple[CausalEvent, ...]:
        result: list[CausalEvent] = []
        for key in sorted(self._seen):
            last_seen, event = self._seen[key]
            if (
                key not in self._emitted
                and monotonic_ns - last_seen > self.thresholds_ns[event.channel]
            ):
                self._emitted.add(key)
                result.append(event)
        return tuple(result)

    def retry(self, event: CausalEvent) -> None:
        """Report the stream of *event* as due again, because no marker was emitted for it."""

        self._emitted.discard(state_key(event))


@dataclass(slots=True)
class BinanceWebSocketClient:
    """Stream client that opens one connection per Binance route the streams need.

    :meth:`run` ends only after :meth:`stop` or with an error; recoverable failures are counted. A
    refused subscription and a failing sink close the connection and are retried with backoff.
    """

    streams: tuple[str, ...]
    sink: EventSink
    connector: WebSocketConnector = field(default_factory=WebsocketsConnector)
    adapter: BinanceEventAdapter = field(default_factory=BinanceEventAdapter)
    url: str = BINANCE_USDM_WS
    clock_ns: ClockNs = time.time_ns
    monotonic_ns: ClockNs = time.monotonic_ns
    sleep: AsyncSleep = asyncio.sleep
    backoff: BackoffPolicy = field(default_factory=BackoffPolicy)
    stale_scan_seconds: float = 1.0
    stale_after_seconds: Mapping[Channel, float] = field(
        default_factory=lambda: {
            Channel.MARKET_STATE: 10.0,
            Channel.MARK_PRICE: 10.0,
            Channel.INDEX_PRICE: 10.0,
            Channel.FUNDING: 10.0,
            Channel.BOOK_TICKER: 10.0,
            Channel.TRADE: 30.0,
            Channel.BOOK_SNAPSHOT: 10.0,
            Channel.BOOK_DELTA: 10.0,
        }
    )
    _stop: asyncio.Event = field(default_factory=asyncio.Event, init=False)
    _routes: dict[str, list[str]] = field(default_factory=dict, init=False)
    _active: dict[str, WebSocketConnection] = field(default_factory=dict, init=False)
    _staleness: ChannelStaleness = field(init=False)
    reconnect_count: int = field(default=0, init=False)
    malformed_count: int = field(default=0, init=False)
    subscription_error_count: int = field(default=0, init=False)
    last_subscription_error: str = field(default="", init=False)
    sink_error_count: int = field(default=0, init=False)
    rejected_marker_count: int = field(default=0, init=False)
    event_count: int = field(default=0, init=False)

    def __post_init__(self) -> None:
        if not is_public_endpoint(self.url, "wss"):
            raise ValueError("WebSocket url must be an unauthenticated WSS endpoint")
        if "?" in self.url or "#" in self.url:
            raise ValueError("WebSocket url cannot contain query or fragment")
        parsed = urllib.parse.urlsplit(self.url)
        if parsed.path.strip("/"):
            raise ValueError("WebSocket url cannot contain a path; each stream selects its route")
        if not self.streams or len(self.streams) != len(set(self.streams)):
            raise ValueError("streams must be non-empty and unique")
        if any(not stream or "@" not in stream or "/" in stream for stream in self.streams):
            raise ValueError("only named public Binance streams are allowed")
        prefixes = (stream.split("@", 1)[0] for stream in self.streams)
        if any(not prefix.startswith("!") and prefix != prefix.lower() for prefix in prefixes):
            raise ValueError("Binance stream symbol prefixes must be lowercase")
        for stream in self.streams:
            kind = stream.split("@", 1)[1]
            route = "public" if kind.startswith(_PUBLIC_ROUTE_KINDS) else "market"
            # Combined-stream frames name their stream; raw partial and diff depth look the same.
            endpoint = f"wss://{parsed.netloc}/{route}/stream"
            self._routes.setdefault(endpoint, []).append(stream)
        if self.stale_scan_seconds <= 0:
            raise ValueError("stale_scan_seconds must be positive")
        thresholds: dict[Channel, int] = {}
        for channel, seconds in self.stale_after_seconds.items():
            if seconds <= 0:
                raise ValueError("stale thresholds must be positive")
            thresholds[channel] = int(seconds * 1_000_000_000)
        self._staleness = ChannelStaleness(thresholds)

    async def _pause(self, seconds: float) -> None:
        """Sleep, but wake up as soon as :meth:`stop` is called."""

        sleeping = asyncio.ensure_future(self.sleep(seconds))
        stopping = asyncio.ensure_future(self._stop.wait())
        try:
            await asyncio.wait({sleeping, stopping}, return_when=asyncio.FIRST_COMPLETED)
            if sleeping.done():
                sleeping.result()
        finally:
            sleeping.cancel()
            stopping.cancel()
            await asyncio.gather(sleeping, stopping, return_exceptions=True)

    async def _emit(self, event: CausalEvent) -> None:
        try:
            await self.sink.emit(event)
        except Exception:
            self.sink_error_count += 1
            raise

    async def _consume_once(self, endpoint: str) -> None:
        connection = await self.connector(endpoint)
        self._active[endpoint] = connection
        try:
            if self._stop.is_set():
                return
            request = {"method": "SUBSCRIBE", "params": self._routes[endpoint], "id": 1}
            await connection.send(json.dumps(request, separators=(",", ":"), sort_keys=True))
            async for raw in connection:
                if self._stop.is_set():
                    return
                try:
                    events = self.adapter.parse(raw, received_ns=self.clock_ns())
                except BinanceSubscriptionError as error:
                    # The request named every stream of this connection, so none of them is live.
                    self.subscription_error_count += 1
                    self.last_subscription_error = str(error)
                    raise
                except (BinancePayloadError, ContractError):
                    self.malformed_count += 1
                    continue
                now_mono = self.monotonic_ns()
                for event in events:
                    await self._emit(event)
                    self._staleness.observe(event, monotonic_ns=now_mono)
                    self.event_count += 1
            if not self._stop.is_set():
                raise ConnectionError("Binance WebSocket closed unexpectedly")
        finally:
            self._active.pop(endpoint, None)
            await connection.close()

    def _on_reconnect(self, _error: Exception, _attempt: int, _delay: float) -> None:
        self.reconnect_count += 1

    async def check_stale_once(self) -> tuple[CausalEvent, ...]:
        """Emit a marker for every silent stream; one that fails is due again at the next scan."""

        emitted: list[CausalEvent] = []
        for template in self._staleness.due(monotonic_ns=self.monotonic_ns()):
            try:
                event = self.adapter.stale_marker(
                    template,
                    observed_at_ns=self.clock_ns(),
                    reason=f"{template.channel.value}_stale",
                )
            except ContractError:
                # The local clock was set back behind the last event; the next scan tries again.
                self.rejected_marker_count += 1
                self._staleness.retry(template)
                continue
            try:
                await self._emit(event)
            except Exception:  # counted by _emit
                self._staleness.retry(template)
                continue
            emitted.append(event)
        return tuple(emitted)

    async def _stale_loop(self) -> None:
        while not self._stop.is_set():
            await self._pause(self.stale_scan_seconds)
            if not self._stop.is_set():
                await self.check_stale_once()

    async def run(self) -> None:
        stale_task = asyncio.create_task(self._stale_loop())
        readers = [
            asyncio.create_task(
                run_with_reconnect(
                    partial(self._consume_once, endpoint),
                    stop_requested=self._stop.is_set,
                    policy=self.backoff,
                    sleep=self._pause,
                    on_failure=self._on_reconnect,
                    monotonic_ns=self.monotonic_ns,
                )
            )
            for endpoint in self._routes
        ]
        try:
            # None of them ends before stop(), so an unexpected error in any of them ends run().
            await asyncio.gather(stale_task, *readers)
        finally:
            for task in (stale_task, *readers):
                task.cancel()
            await asyncio.gather(stale_task, *readers, return_exceptions=True)

    async def stop(self) -> None:
        self._stop.set()
        for connection in tuple(self._active.values()):
            await connection.close()


__all__ = [
    "BINANCE_USDM_WS",
    "BinanceEventAdapter",
    "BinancePayloadError",
    "BinanceSubscriptionError",
    "BinanceWebSocketClient",
    "ChannelStaleness",
    "EventSink",
    "WebSocketConnection",
    "WebSocketConnector",
    "WebsocketsConnector",
]
