"""Public Binance USD-M REST ingestion with canonical event output."""

from __future__ import annotations

import asyncio
import json
import math
import time
import urllib.parse
import urllib.request
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Protocol, TypeAlias

from neot.data.cache_identity import canonical_digest
from neot.data.canonical_events import build_event
from neot.data.contracts import (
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
from neot.ingestion.reconnect import AsyncSleep, BackoffPolicy

JsonObject: TypeAlias = dict[str, JsonValue]
ClockNs = Callable[[], int]

BINANCE_USDM_REST = "https://fapi.binance.com"
PUBLIC_USDM_PATHS = frozenset(
    {
        "/fapi/v1/exchangeInfo",
        "/fapi/v1/klines",
        "/fapi/v1/openInterest",
        "/fapi/v1/premiumIndex",
        "/fapi/v1/ticker/24hr",
        "/fapi/v1/time",
    }
)
_FORBIDDEN_PARAMETERS = frozenset(
    {"signature", "recvwindow", "timestamp", "listenkey", "apikey", "api_key"}
)


class BinanceRestError(RuntimeError):
    """Raised when public REST transport or payload validation fails."""


class EventSink(Protocol):
    """Minimal asynchronous destination for canonical live events."""

    async def emit(self, event: CausalEvent) -> None: ...


class RestTransport(Protocol):
    async def get_json(
        self,
        url: str,
        params: Mapping[str, str],
        *,
        timeout_seconds: float,
    ) -> object: ...


@dataclass(slots=True)
class UrllibRestTransport:
    """No-auth GET transport; network work is moved off the event loop."""

    user_agent: str = "neot-public-ingestion/0.2"

    async def get_json(
        self,
        url: str,
        params: Mapping[str, str],
        *,
        timeout_seconds: float,
    ) -> object:
        query = urllib.parse.urlencode(params)
        target = f"{url}?{query}" if query else url

        def fetch() -> object:
            request = urllib.request.Request(target, headers={"User-Agent": self.user_agent})
            with urllib.request.urlopen(request, timeout=timeout_seconds) as response:
                return json.loads(response.read())

        return await asyncio.to_thread(fetch)


def is_public_endpoint(url: str, scheme: str) -> bool:
    """Require a scheme, a host, and a valid port if any, without credentials or white space."""

    try:
        parsed = urllib.parse.urlsplit(url)
        port = parsed.port
    except ValueError:  # malformed IPv6 host, or a port that is not a number up to 65535
        return False
    return (
        parsed.scheme == scheme
        and bool(parsed.hostname)
        and port != 0
        and "@" not in parsed.netloc
        and not any(char.isspace() for char in url)
    )


@dataclass(slots=True)
class BinanceRestClient:
    transport: RestTransport = field(default_factory=UrllibRestTransport)
    base_url: str = BINANCE_USDM_REST
    timeout_seconds: float = 15.0
    attempts: int = 4
    backoff: BackoffPolicy = field(
        default_factory=lambda: BackoffPolicy(
            initial_seconds=0.5,
            maximum_seconds=5.0,
            jitter_fraction=0.0,
        )
    )
    sleep: AsyncSleep = asyncio.sleep

    def __post_init__(self) -> None:
        if not is_public_endpoint(self.base_url, "https"):
            raise BinanceRestError("REST base_url must be an unauthenticated HTTPS origin")
        if "?" in self.base_url or "#" in self.base_url:
            raise BinanceRestError("REST base_url cannot contain query or fragment")
        self.base_url = self.base_url.rstrip("/")
        if self.timeout_seconds <= 0 or self.attempts <= 0:
            raise BinanceRestError("timeout_seconds and attempts must be positive")

    @staticmethod
    def _validate_public_request(path: str, params: Mapping[str, object]) -> dict[str, str]:
        if path not in PUBLIC_USDM_PATHS:
            raise BinanceRestError(f"private or unsupported Binance endpoint: {path}")
        normalized: dict[str, str] = {}
        for key, value in params.items():
            if key.lower() in _FORBIDDEN_PARAMETERS:
                raise BinanceRestError(f"authentication parameter is forbidden: {key}")
            if isinstance(value, bool) or not isinstance(value, (str, int, float)):
                raise BinanceRestError("REST parameters must be scalar strings or numbers")
            if isinstance(value, float) and not math.isfinite(value):
                raise BinanceRestError("REST parameters cannot be non-finite")
            normalized[key] = str(value)
        return normalized

    async def get_json(
        self,
        path: str,
        params: Mapping[str, object] | None = None,
    ) -> object:
        clean = self._validate_public_request(path, params or {})
        last_error: Exception | None = None
        for attempt in range(self.attempts):
            try:
                return await self.transport.get_json(
                    self.base_url + path,
                    clean,
                    timeout_seconds=self.timeout_seconds,
                )
            except asyncio.CancelledError:
                raise
            except Exception as error:
                last_error = error
                if attempt + 1 < self.attempts:
                    await self.sleep(self.backoff.delay(attempt, random_unit=0.5))
        raise BinanceRestError(f"public REST request failed: {path}") from last_error


def _symbol(value: object) -> str:
    if not isinstance(value, str):
        raise BinanceRestError("symbol must be text")
    # Checked before the case mapping, which turns some other letters into ASCII ones.
    if not value.isascii() or not value.isalnum():
        raise BinanceRestError("symbol must be ASCII alphanumeric")
    return value.upper()


def _finite_non_negative(value: object, name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (str, int, float)):
        raise BinanceRestError(f"{name} must be numeric")
    try:
        result = float(value)
    except (OverflowError, ValueError) as error:
        raise BinanceRestError(f"{name} must be numeric") from error
    if not math.isfinite(result) or result < 0:
        raise BinanceRestError(f"{name} must be finite and non-negative")
    return result


def _timestamp_ms(value: object, fallback_ns: int) -> int:
    if value is None:
        return fallback_ns // 1_000_000
    if isinstance(value, bool) or not isinstance(value, (str, int)):
        raise BinanceRestError("Binance timestamp must be an integer")
    try:
        result = int(value)
    except ValueError as error:
        raise BinanceRestError("Binance timestamp must be an integer") from error
    if result < 0:
        raise BinanceRestError("Binance timestamp cannot be negative")
    return result


def _live_provenance(
    *, source_id: str, remote_path: str, source_order: int, material: object
) -> Provenance:
    return Provenance(
        source_id=source_id,
        revision="binance_usdm_live_v1",
        remote_path=remote_path,
        sha256=canonical_digest(material),
        raw_row_index=source_order,
        time_basis=TimeBasis.OBSERVED_TIME,
    )


def stale_event_from(
    template: CausalEvent,
    *,
    observed_at_ns: int,
    source_order: int,
    reason: str,
    requires_snapshot: bool = False,
) -> CausalEvent:
    """Create an explicit unavailable/reset marker for a stale live channel."""

    # observed_at_ns is a local clock reading, so compare it with the local receive time. Knowledge
    # time can be the exchange event time, which is ahead whenever the local clock is behind.
    received_at_ns = template.receive_time_ns
    if received_at_ns is None:
        received_at_ns = template.knowledge_time_ns
    if observed_at_ns < received_at_ns:
        raise ContractError("stale detection precedes template knowledge")
    marker = {
        "template_event_id": template.event_id,
        "observed_at_ns": observed_at_ns,
        "reason": reason,
    }
    return build_event(
        exchange=template.exchange,
        market_type=template.market_type,
        canonical_symbol=template.canonical_symbol,
        exchange_symbol=template.exchange_symbol,
        exchange_event_time_ns=template.exchange_event_time_ns,
        source_time_ns=template.source_time_ns,
        receive_time_ns=observed_at_ns,
        source_order=source_order,
        channel=template.channel,
        provenance=Provenance(
            source_id=template.provenance.source_id,
            revision=template.provenance.revision,
            remote_path=template.provenance.remote_path,
            sha256=canonical_digest(marker),
            raw_row_index=source_order,
            contract_multiplier=template.provenance.contract_multiplier,
            tick_size=template.provenance.tick_size,
            time_basis=TimeBasis.OBSERVED_TIME,
        ),
        payload=None,
        available=False,
        ready=False,
        age_ms=None,
        gap_before=requires_snapshot,
        reset_required=requires_snapshot,
        quality=QualityFlags(
            replay_quality=ReplayQuality.DEGRADED,
            notes=(reason,),
        ),
    )


@dataclass(slots=True)
class OpenInterestPoller:
    """Round-robin public OI polling with explicit stale transitions."""

    client: BinanceRestClient
    sink: EventSink
    clock_ns: ClockNs = time.time_ns
    monotonic_ns: ClockNs = time.monotonic_ns
    sleep: AsyncSleep = asyncio.sleep
    interval_seconds: float = 5.0
    stale_after_seconds: float = 30.0
    rejected_marker_count: int = field(default=0, init=False)
    _source_order: int = field(default=0, init=False)
    _last_success_ns: dict[str, int] = field(default_factory=dict, init=False)
    _last_event: dict[str, CausalEvent] = field(default_factory=dict, init=False)
    _stale_emitted: set[str] = field(default_factory=set, init=False)

    def __post_init__(self) -> None:
        if self.interval_seconds <= 0 or self.stale_after_seconds <= 0:
            raise BinanceRestError("poll and stale intervals must be positive")

    def _next_order(self) -> int:
        self._source_order += 1
        return self._source_order

    async def poll_once(self, symbol: str) -> CausalEvent:
        canonical_symbol = _symbol(symbol)
        response = await self.client.get_json("/fapi/v1/openInterest", {"symbol": canonical_symbol})
        if not isinstance(response, Mapping):
            raise BinanceRestError("openInterest response must be an object")
        response_symbol = _symbol(response.get("symbol", canonical_symbol))
        if response_symbol != canonical_symbol:
            raise BinanceRestError("openInterest response symbol mismatch")
        open_interest = _finite_non_negative(response.get("openInterest"), "openInterest")
        received_ns = self.clock_ns()
        event_time_ms = _timestamp_ms(response.get("time"), received_ns)
        event_time_ns = event_time_ms * 1_000_000
        order = self._next_order()
        payload: JsonObject = {"open_interest": open_interest}
        try:
            event = build_event(
                exchange="binance",
                market_type=MarketType.PERPETUAL,
                canonical_symbol=canonical_symbol,
                exchange_symbol=response_symbol,
                exchange_event_time_ns=event_time_ns,
                source_time_ns=event_time_ns,
                receive_time_ns=received_ns,
                source_order=order,
                channel=Channel.OPEN_INTEREST,
                provenance=_live_provenance(
                    source_id="binance_usdm_rest",
                    remote_path="/fapi/v1/openInterest",
                    source_order=order,
                    material=response,
                ),
                payload=payload,
                quality=QualityFlags(
                    snapshot_complete=True,
                    replay_quality=ReplayQuality.PASS,
                ),
            )
        except ValueError as error:  # a ContractError, or a response without a canonical digest
            raise BinanceRestError("openInterest response violates the event contract") from error
        await self.sink.emit(event)
        self._last_success_ns[canonical_symbol] = self.monotonic_ns()
        self._last_event[canonical_symbol] = event
        self._stale_emitted.discard(canonical_symbol)
        return event

    async def emit_stale_if_needed(self) -> tuple[CausalEvent, ...]:
        now_mono = self.monotonic_ns()
        emitted: list[CausalEvent] = []
        threshold_ns = int(self.stale_after_seconds * 1_000_000_000)
        for symbol in sorted(self._last_event):
            if symbol in self._stale_emitted:
                continue
            if now_mono - self._last_success_ns[symbol] <= threshold_ns:
                continue
            try:
                event = stale_event_from(
                    self._last_event[symbol],
                    observed_at_ns=self.clock_ns(),
                    source_order=self._next_order(),
                    reason="open_interest_stale",
                    requires_snapshot=True,
                )
            except ContractError:
                # The local clock was set back behind the last event; the next failure tries again.
                self.rejected_marker_count += 1
                continue
            await self.sink.emit(event)
            self._stale_emitted.add(symbol)
            emitted.append(event)
        return tuple(emitted)

    async def run(self, symbols: Sequence[str], stop_event: asyncio.Event) -> None:
        roster = tuple(_symbol(symbol) for symbol in symbols)
        if not roster:
            raise BinanceRestError("open-interest polling requires at least one symbol")
        delay = self.interval_seconds / len(roster)
        cursor = 0
        while not stop_event.is_set():
            try:
                await self.poll_once(roster[cursor % len(roster)])
            except asyncio.CancelledError:
                raise
            except BinanceRestError:
                await self.emit_stale_if_needed()
            cursor += 1
            if not stop_event.is_set():
                await self.sleep(delay)


__all__ = [
    "BINANCE_USDM_REST",
    "PUBLIC_USDM_PATHS",
    "BinanceRestClient",
    "BinanceRestError",
    "EventSink",
    "OpenInterestPoller",
    "RestTransport",
    "UrllibRestTransport",
    "stale_event_from",
]
