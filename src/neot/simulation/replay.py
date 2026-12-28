"""Deterministic event-driven execution replay.

The module consumes the canonical :class:`~neot.data.contracts.CausalEvent`
contract. It deliberately keeps signal generation, execution,
risk sizing, and accounting as separate concepts.  Missing market data is
never converted to a numeric zero or a mark-price fill.
"""

from __future__ import annotations

import heapq
import math
import sys
from collections.abc import Iterable
from dataclasses import dataclass
from enum import StrEnum
from typing import Protocol, TypeAlias

from neot.data.canonical_events import sort_causal, validate_consumed_streams
from neot.data.contracts import CausalEvent, Channel, JsonValue, MarketType

NANOSECONDS_PER_DAY = 86_400_000_000_000
NANOSECONDS_PER_12H = NANOSECONDS_PER_DAY // 2

_InstrumentKey: TypeAlias = tuple[str, MarketType, str]


class ReplayContractError(RuntimeError):
    """Raised when replay cannot produce complete causal accounting."""


class UnsupportedMarketError(ReplayContractError):
    """Raised when linear quote-currency accounting would misprice a market."""


class Side(StrEnum):
    LONG = "LONG"
    SHORT = "SHORT"

    @property
    def multiplier(self) -> int:
        return 1 if self is Side.LONG else -1


class SignalAction(StrEnum):
    ENTER = "ENTER"
    EXIT = "EXIT"


class SignalStatus(StrEnum):
    EXECUTED = "EXECUTED"
    LIQUIDATED = "LIQUIDATED"
    PORTFOLIO_BUSY = "PORTFOLIO_BUSY"
    SIMULTANEOUS_ARBITRATION_LOSS = "SIMULTANEOUS_ARBITRATION_LOSS"
    NO_POSITION = "NO_POSITION"
    POSITION_MISMATCH = "POSITION_MISMATCH"
    DATA_NOT_READY = "DATA_NOT_READY"
    RISK_REJECTED = "RISK_REJECTED"
    STOPPED = "STOPPED"


@dataclass(frozen=True, slots=True)
class Signal:
    """A causal intent without execution or sizing assumptions."""

    signal_id: str
    timestamp_ns: int
    exchange: str
    market_type: MarketType
    canonical_symbol: str
    action: SignalAction
    side: Side | None = None
    confidence: float = 1.0

    def __post_init__(self) -> None:
        if not self.signal_id or not self.exchange or not self.canonical_symbol:
            raise ReplayContractError("signal identity fields must be non-empty")
        _require_market_type(self.market_type)
        if not isinstance(self.action, SignalAction):
            raise ReplayContractError("action must use the SignalAction enum")
        if self.side is not None:
            _require_side(self.side)
        if self.timestamp_ns < 0:
            raise ReplayContractError("signal timestamp cannot be negative")
        if not math.isfinite(self.confidence) or not 0.0 <= self.confidence <= 1.0:
            raise ReplayContractError("signal confidence must be finite and within [0, 1]")
        if self.action is SignalAction.ENTER and self.side is None:
            raise ReplayContractError("ENTER signal requires side")


@dataclass(frozen=True, slots=True)
class ExecutableQuote:
    """Best executable two-sided quote at one causal timestamp."""

    exchange: str
    market_type: MarketType
    canonical_symbol: str
    timestamp_ns: int
    bid: float
    ask: float

    def __post_init__(self) -> None:
        _require_market_type(self.market_type)
        _require_finite_positive("bid", self.bid)
        _require_finite_positive("ask", self.ask)
        if self.ask <= self.bid:
            raise ReplayContractError("executable quote must satisfy ask > bid")
        if self.timestamp_ns < 0:
            raise ReplayContractError("quote timestamp cannot be negative")


@dataclass(frozen=True, slots=True)
class ExecutionPolicy:
    """Market-order execution assumptions shared by replay and executable labels."""

    entry_fee_rate: float = 0.0005
    exit_fee_rate: float = 0.0005
    liquidation_fee_rate: float = 0.0005
    slippage_bps: float = 2.0
    max_quote_age_ns: int = 5_000_000_000
    max_mark_age_ns: int = 5_000_000_000

    def __post_init__(self) -> None:
        for name, value in (
            ("entry_fee_rate", self.entry_fee_rate),
            ("exit_fee_rate", self.exit_fee_rate),
            ("liquidation_fee_rate", self.liquidation_fee_rate),
        ):
            if not math.isfinite(value) or not 0.0 <= value < 1.0:
                raise ReplayContractError(f"{name} must be finite and within [0, 1)")
        if (
            not math.isfinite(self.slippage_bps)
            or self.slippage_bps < 0.0
            or self.slippage_bps >= 10_000.0
        ):
            raise ReplayContractError("slippage_bps must be finite and within [0, 10000)")
        if self.max_quote_age_ns < 0 or self.max_mark_age_ns < 0:
            raise ReplayContractError("market-data age limits cannot be negative")


@dataclass(frozen=True, slots=True)
class RiskDecision:
    margin_usd: float
    leverage: float
    notional_usd: float
    maintenance_margin_rate: float

    def __post_init__(self) -> None:
        for name, value in (
            ("margin_usd", self.margin_usd),
            ("leverage", self.leverage),
            ("notional_usd", self.notional_usd),
        ):
            _require_finite_positive(name, value)
        if not math.isfinite(self.maintenance_margin_rate) or not (
            0.0 <= self.maintenance_margin_rate < 1.0
        ):
            raise ReplayContractError("maintenance_margin_rate must be finite and within [0, 1)")
        if self.notional_usd > self.margin_usd * self.leverage + 1e-9:
            raise ReplayContractError("notional exceeds margin times leverage")


class RiskModel(Protocol):
    """Sizing interface; implementations cannot inspect future market events."""

    def size(self, signal: Signal, equity_usd: float) -> RiskDecision | None:
        """Return a causal risk decision or reject the signal with ``None``."""


@dataclass(frozen=True, slots=True)
class FixedFractionRisk:
    margin_fraction: float = 0.10
    leverage: float = 1.0
    max_notional_usd: float = 10_000.0
    maintenance_margin_rate: float = 0.005

    def __post_init__(self) -> None:
        _validate_risk_parameters(
            self.margin_fraction,
            self.margin_fraction,
            self.leverage,
            self.max_notional_usd,
            self.maintenance_margin_rate,
        )

    def size(self, signal: Signal, equity_usd: float) -> RiskDecision | None:
        del signal
        return _risk_decision(
            equity_usd,
            self.margin_fraction,
            self.leverage,
            self.max_notional_usd,
            self.maintenance_margin_rate,
        )


@dataclass(frozen=True, slots=True)
class AdaptiveConfidenceRisk:
    """Generic deterministic sizing from normalized signal confidence."""

    minimum_margin_fraction: float = 0.05
    maximum_margin_fraction: float = 0.20
    leverage: float = 1.0
    max_notional_usd: float = 10_000.0
    maintenance_margin_rate: float = 0.005

    def __post_init__(self) -> None:
        _validate_risk_parameters(
            self.minimum_margin_fraction,
            self.maximum_margin_fraction,
            self.leverage,
            self.max_notional_usd,
            self.maintenance_margin_rate,
        )

    def size(self, signal: Signal, equity_usd: float) -> RiskDecision | None:
        fraction = self.minimum_margin_fraction + signal.confidence * (
            self.maximum_margin_fraction - self.minimum_margin_fraction
        )
        return _risk_decision(
            equity_usd,
            fraction,
            self.leverage,
            self.max_notional_usd,
            self.maintenance_margin_rate,
        )


@dataclass(frozen=True, slots=True)
class ReplayPolicy:
    starting_equity_usd: float = 10_000.0
    max_holding_ns: int | None = None
    close_open_position_at_end: bool = True
    require_explicit_day_ids: bool = True

    def __post_init__(self) -> None:
        _require_finite_positive("starting_equity_usd", self.starting_equity_usd)
        if self.max_holding_ns is not None and self.max_holding_ns <= 0:
            raise ReplayContractError("max_holding_ns must be positive or None")


@dataclass(frozen=True, slots=True)
class SignalRecord:
    signal_id: str
    timestamp_ns: int
    status: SignalStatus
    detail: str


@dataclass(frozen=True, slots=True)
class EquityPoint:
    timestamp_ns: int
    sequence: int
    event: str
    equity_marked_usd: float
    canonical_symbol: str | None = None
    side: Side | None = None


@dataclass(frozen=True, slots=True)
class Trade:
    """One closed position.

    ``gross_pnl_usd - entry_fee_usd - exit_fee_usd + absorbed_loss_usd == net_pnl_usd``,
    where ``absorbed_loss_usd`` is the loss beyond the isolated margin.
    """

    signal_id: str
    exchange: str
    market_type: MarketType
    canonical_symbol: str
    side: Side
    entry_time_ns: int
    exit_time_ns: int
    entry_price: float
    exit_price: float
    quantity: float
    margin_usd: float
    leverage: float
    entry_notional_usd: float
    exit_notional_usd: float
    entry_fee_usd: float
    exit_fee_usd: float
    gross_pnl_usd: float
    absorbed_loss_usd: float
    net_pnl_usd: float
    equity_before_usd: float
    equity_after_usd: float
    exit_reason: str
    liquidated: bool
    intratrade_max_drawdown_fraction: float


@dataclass(frozen=True, slots=True)
class AccountingBlock:
    day_id: int
    half: int
    start_time_ns: int
    end_time_ns: int
    equity_start_usd: float
    equity_end_usd: float
    pnl_usd: float
    entries: int


@dataclass(frozen=True, slots=True)
class ReplayMetrics:
    """Summary of one run; the averages over trades are ``None`` when there was no trade.

    ``absorbed_loss_usd`` is the total loss beyond the isolated margins, which no account paid.
    """

    starting_equity_usd: float
    ending_equity_usd: float
    total_pnl_usd: float
    trades: int
    wins: int
    win_rate: float | None
    after_cost_expectancy_bps: float | None
    max_marked_equity_drawdown_fraction: float
    liquidations: int
    zero_trade_blocks: int
    absorbed_loss_usd: float


@dataclass(frozen=True, slots=True)
class ReplayResult:
    state: str
    metrics: ReplayMetrics
    trades: tuple[Trade, ...]
    signals: tuple[SignalRecord, ...]
    marked_equity: tuple[EquityPoint, ...]
    blocks_12h: tuple[AccountingBlock, ...]


@dataclass(frozen=True, slots=True)
class QuoteObservation:
    """An executable quote together with the age its event declared."""

    quote: ExecutableQuote
    declared_age_ns: int

    def is_fresh(self, now_ns: int, max_age_ns: int) -> bool:
        return self.declared_age_ns + now_ns - self.quote.timestamp_ns <= max_age_ns


@dataclass(frozen=True, slots=True)
class _MarkObservation:
    value: float
    timestamp_ns: int
    declared_age_ns: int

    def is_fresh(self, now_ns: int, max_age_ns: int) -> bool:
        return self.declared_age_ns + now_ns - self.timestamp_ns <= max_age_ns


@dataclass(frozen=True, slots=True)
class _Settlement:
    gross_pnl_usd: float
    entry_fee_usd: float
    exit_fee_usd: float
    net_pnl_usd: float


@dataclass(slots=True)
class _OpenPosition:
    signal_id: str
    exchange: str
    market_type: MarketType
    canonical_symbol: str
    side: Side
    entry_time_ns: int
    entry_price: float
    quantity: float
    risk: RiskDecision
    max_loss_usd: float
    deadline_ns: int | None
    equity_before_usd: float
    peak_marked_equity_usd: float
    max_drawdown_fraction: float = 0.0

    @property
    def key(self) -> _InstrumentKey:
        return self.exchange, self.market_type, self.canonical_symbol

    def capped_net(self, settlement: _Settlement) -> float:
        """Net PnL under isolated margin: the margin and the entry fee are all there is to lose."""

        return max(settlement.net_pnl_usd, -self.max_loss_usd)

    def record_equity(self, equity_usd: float) -> None:
        self.peak_marked_equity_usd = max(self.peak_marked_equity_usd, equity_usd)
        self.max_drawdown_fraction = max(
            self.max_drawdown_fraction,
            (self.peak_marked_equity_usd - equity_usd) / max(self.peak_marked_equity_usd, 1e-12),
        )


def entry_fill_price(side: Side, quote: ExecutableQuote, policy: ExecutionPolicy) -> float:
    """Return an adverse market-entry fill from executable best quotes."""

    _require_side(side)
    slip = policy.slippage_bps / 10_000.0
    price = quote.ask * (1.0 + slip) if side is Side.LONG else quote.bid * (1.0 - slip)
    _require_finite_positive("entry fill", price)
    return price


def exit_fill_price(side: Side, quote: ExecutableQuote, policy: ExecutionPolicy) -> float:
    """Return an adverse market-exit fill from executable best quotes."""

    _require_side(side)
    slip = policy.slippage_bps / 10_000.0
    price = quote.bid * (1.0 - slip) if side is Side.LONG else quote.ask * (1.0 + slip)
    _require_finite_positive("exit fill", price)
    return price


def linear_gross_pnl(side: Side, quantity: float, entry_price: float, exit_price: float) -> float:
    """Linear futures gross PnL in quote currency."""

    _require_side(side)
    for name, value in (
        ("quantity", quantity),
        ("entry_price", entry_price),
        ("exit_price", exit_price),
    ):
        _require_finite_positive(name, value)
    result = side.multiplier * quantity * (exit_price - entry_price)
    if not math.isfinite(result):
        raise ReplayContractError("gross PnL is non-finite")
    return result


def require_linear_market(market_type: MarketType, side: Side) -> None:
    """Accept linear futures in both directions and SPOT only as a long position."""

    _require_market_type(market_type)
    _require_side(side)
    if market_type in {MarketType.PERPETUAL, MarketType.DATED_FUTURE}:
        return
    if market_type is MarketType.SPOT and side is Side.LONG:
        return
    raise UnsupportedMarketError(
        f"{side.value} on market type {market_type.value} has no linear accounting model"
    )


def _fee_usd(quantity: float, fill_price: float, fee_rate: float) -> float:
    return quantity * fill_price * fee_rate


def _settle(
    side: Side,
    quantity: float,
    entry_price: float,
    exit_price: float,
    *,
    entry_fee_rate: float,
    exit_fee_rate: float,
) -> _Settlement:
    """The only cost model: entries, exits, marked equity, and label utility all use it."""

    gross = linear_gross_pnl(side, quantity, entry_price, exit_price)
    entry_fee = _fee_usd(quantity, entry_price, entry_fee_rate)
    exit_fee = _fee_usd(quantity, exit_price, exit_fee_rate)
    net = gross - entry_fee - exit_fee
    if not math.isfinite(net):
        raise ReplayContractError("after-cost PnL is non-finite")
    return _Settlement(gross, entry_fee, exit_fee, net)


def round_trip_utility(
    side: Side,
    entry_quote: ExecutableQuote,
    exit_quote: ExecutableQuote,
    notional_usd: float,
    policy: ExecutionPolicy,
) -> float:
    """After-cost PnL used by executable labels.

    It equals the net PnL of a replay trade with the same fills unless that trade
    was liquidated or lost more than its isolated margin.
    """

    _require_finite_positive("notional_usd", notional_usd)
    require_linear_market(entry_quote.market_type, side)
    if (
        entry_quote.exchange,
        entry_quote.market_type,
        entry_quote.canonical_symbol,
    ) != (
        exit_quote.exchange,
        exit_quote.market_type,
        exit_quote.canonical_symbol,
    ):
        raise ReplayContractError("entry and exit quote identities differ")
    if exit_quote.timestamp_ns < entry_quote.timestamp_ns:
        raise ReplayContractError("exit quote precedes entry quote")
    entry = entry_fill_price(side, entry_quote, policy)
    exit_ = exit_fill_price(side, exit_quote, policy)
    return _settle(
        side,
        notional_usd / entry,
        entry,
        exit_,
        entry_fee_rate=policy.entry_fee_rate,
        exit_fee_rate=policy.exit_fee_rate,
    ).net_pnl_usd


class ReplayEngine:
    """Deterministic one-position replay over canonical causal events.

    Orders at a timestamp execute after every market event of that timestamp, so they
    see its last quote.  Positions use isolated margin.  See ``docs/execution_replay.md``.
    """

    def __init__(
        self,
        *,
        execution: ExecutionPolicy | None = None,
        risk: RiskModel | None = None,
        replay: ReplayPolicy | None = None,
    ) -> None:
        self.execution = execution if execution is not None else ExecutionPolicy()
        self.risk = risk if risk is not None else FixedFractionRisk()
        self.replay = replay if replay is not None else ReplayPolicy()
        _require_fundable_entry_fee(
            self.risk, self.replay.starting_equity_usd, self.execution.entry_fee_rate
        )

    def run(
        self,
        events: Iterable[CausalEvent],
        signals: Iterable[Signal],
        *,
        utc_day_ids: Iterable[int] | None,
    ) -> ReplayResult:
        ordered_events = sort_causal(events)
        validate_consumed_streams(
            ordered_events, frozenset({Channel.BOOK_TICKER, Channel.MARK_PRICE})
        )
        ordered_signals = _sort_signals(signals)
        _require_unique_signal_ids(ordered_signals)
        for signal in ordered_signals:
            if signal.action is SignalAction.ENTER:
                assert signal.side is not None
                require_linear_market(signal.market_type, signal.side)
        if self.replay.require_explicit_day_ids and utc_day_ids is None:
            raise ReplayContractError("official replay requires explicit UTC day ids")

        days = _resolve_days(ordered_events, ordered_signals, utc_day_ids)
        # A sorted list is a valid heap; an opened position pushes its own max-hold deadline.
        timeline = sorted(
            {event.knowledge_time_ns for event in ordered_events}
            | {signal.timestamp_ns for signal in ordered_signals}
        )
        _validate_timeline_days(timeline, days)
        run_end_ns = timeline[-1] if timeline else 0

        books_by_time: dict[int, list[CausalEvent]] = {}
        marks_by_time: dict[int, list[CausalEvent]] = {}
        for event in ordered_events:
            if event.channel is Channel.BOOK_TICKER:
                books_by_time.setdefault(event.knowledge_time_ns, []).append(event)
            elif event.channel is Channel.MARK_PRICE:
                marks_by_time.setdefault(event.knowledge_time_ns, []).append(event)
        signals_by_time: dict[int, list[Signal]] = {}
        for signal in ordered_signals:
            signals_by_time.setdefault(signal.timestamp_ns, []).append(signal)

        quotes: dict[_InstrumentKey, QuoteObservation] = {}
        marks: dict[_InstrumentKey, _MarkObservation] = {}
        records: dict[str, SignalRecord] = {}
        trades: list[Trade] = []
        points: list[EquityPoint] = []
        equity = self.replay.starting_equity_usd
        position: _OpenPosition | None = None
        sequence = 0

        if timeline:
            points.append(EquityPoint(timeline[0], sequence, "START", equity))

        def record(signal: Signal, status: SignalStatus, detail: str) -> None:
            records[signal.signal_id] = SignalRecord(
                signal.signal_id, signal.timestamp_ns, status, detail
            )

        def current_quote(key: _InstrumentKey, now_ns: int) -> ExecutableQuote | None:
            item = quotes.get(key)
            if item is None or not item.is_fresh(now_ns, self.execution.max_quote_age_ns):
                return None
            return item.quote

        def current_mark(key: _InstrumentKey, now_ns: int) -> float | None:
            item = marks.get(key)
            if item is None or not item.is_fresh(now_ns, self.execution.max_mark_age_ns):
                return None
            return item.value

        def append_mark(now_ns: int, event_name: str) -> ExecutableQuote:
            nonlocal sequence
            assert position is not None
            quote = current_quote(position.key, now_ns)
            if quote is None or current_mark(position.key, now_ns) is None:
                raise _accounting_gap("fresh quote and mark are required")
            marked = _marked_equity(position, quote, self.execution)
            position.record_equity(marked)
            sequence += 1
            points.append(
                EquityPoint(
                    now_ns,
                    sequence,
                    event_name,
                    marked,
                    position.canonical_symbol,
                    position.side,
                )
            )
            return quote

        def close_position(now_ns: int, reason: str, liquidation_mark: float | None = None) -> None:
            nonlocal equity, position, sequence
            assert position is not None
            liquidated = liquidation_mark is not None
            quote = append_mark(now_ns, "PRE_CLOSE_MARK")
            exit_price = exit_fill_price(position.side, quote, self.execution)
            if liquidation_mark is not None:
                exit_price = _liquidation_fill_price(position, exit_price, liquidation_mark)
            settlement = _settle(
                position.side,
                position.quantity,
                position.entry_price,
                exit_price,
                entry_fee_rate=self.execution.entry_fee_rate,
                exit_fee_rate=(
                    self.execution.liquidation_fee_rate
                    if liquidated
                    else self.execution.exit_fee_rate
                ),
            )
            net = position.capped_net(settlement)
            equity_after = position.equity_before_usd + net
            if not math.isfinite(equity_after):
                raise ReplayContractError("non-finite equity after close")
            position.record_equity(equity_after)
            trade = Trade(
                signal_id=position.signal_id,
                exchange=position.exchange,
                market_type=position.market_type,
                canonical_symbol=position.canonical_symbol,
                side=position.side,
                entry_time_ns=position.entry_time_ns,
                exit_time_ns=now_ns,
                entry_price=position.entry_price,
                exit_price=exit_price,
                quantity=position.quantity,
                margin_usd=position.risk.margin_usd,
                leverage=position.risk.leverage,
                entry_notional_usd=position.quantity * position.entry_price,
                exit_notional_usd=position.quantity * exit_price,
                entry_fee_usd=settlement.entry_fee_usd,
                exit_fee_usd=settlement.exit_fee_usd,
                gross_pnl_usd=settlement.gross_pnl_usd,
                absorbed_loss_usd=net - settlement.net_pnl_usd,
                net_pnl_usd=net,
                equity_before_usd=position.equity_before_usd,
                equity_after_usd=equity_after,
                exit_reason=reason,
                liquidated=liquidated,
                intratrade_max_drawdown_fraction=position.max_drawdown_fraction,
            )
            trades.append(trade)
            equity = equity_after
            if liquidated:
                records[position.signal_id] = SignalRecord(
                    position.signal_id,
                    position.entry_time_ns,
                    SignalStatus.LIQUIDATED,
                    "position liquidated",
                )
            sequence += 1
            points.append(
                EquityPoint(
                    now_ns,
                    sequence,
                    "LIQUIDATION" if liquidated else "CLOSE",
                    equity,
                    position.canonical_symbol,
                    position.side,
                )
            )
            position = None

        previous_timestamp: int | None = None
        while timeline:
            timestamp = heapq.heappop(timeline)
            if timestamp == previous_timestamp:
                continue
            previous_timestamp = timestamp
            held = position.key if position is not None else None

            settled_books: dict[_InstrumentKey, CausalEvent] = {}
            for event in books_by_time.get(timestamp, []):
                key = _instrument_key(event)
                if key == held and is_stream_lost(event):
                    raise _accounting_gap("canonical stream reset or unusable")
                settled_books[key] = event
            for key, event in settled_books.items():
                quote_observation = observe_quote(event)
                if key == held:
                    if quote_observation is None:
                        raise _accounting_gap("locked or crossed book")
                    if current_quote(key, timestamp) is None:
                        raise _accounting_gap("quotes are further apart than max_quote_age_ns")
                if quote_observation is None:
                    quotes.pop(key, None)
                else:
                    quotes[key] = quote_observation

            held_marks: list[float] = []
            for event in marks_by_time.get(timestamp, []):
                key = _instrument_key(event)
                if is_stream_lost(event):
                    if key == held:
                        raise _accounting_gap("canonical stream reset or unusable")
                    marks.pop(key, None)
                    continue
                mark_observation = _mark_from_event(event)
                if key == held:
                    if current_mark(key, timestamp) is None:
                        raise _accounting_gap("marks are further apart than max_mark_age_ns")
                    held_marks.append(mark_observation.value)
                marks[key] = mark_observation

            if position is not None and (held in settled_books or held_marks):
                append_mark(timestamp, "OPEN_MARK")
                for mark in held_marks:
                    if _is_liquidated(position, mark, self.execution):
                        close_position(timestamp, "LIQUIDATION", mark)
                        break
            if position is not None and position.deadline_ns == timestamp:
                close_position(timestamp, "MAX_HOLD")

            timestamp_signals = signals_by_time.get(timestamp, [])
            exit_signals = [
                signal for signal in timestamp_signals if signal.action is SignalAction.EXIT
            ]
            enter_signals = [
                signal for signal in timestamp_signals if signal.action is SignalAction.ENTER
            ]

            for signal in exit_signals:
                if position is None:
                    record(signal, SignalStatus.NO_POSITION, "no open position")
                elif _instrument_key(signal) != position.key:
                    record(signal, SignalStatus.POSITION_MISMATCH, "exit identity mismatch")
                elif signal.side is not None and signal.side is not position.side:
                    record(signal, SignalStatus.POSITION_MISMATCH, "exit side mismatch")
                else:
                    close_position(timestamp, "SIGNAL_EXIT")
                    record(signal, SignalStatus.EXECUTED, "position closed")

            if equity <= 0.0:
                for signal in enter_signals:
                    record(signal, SignalStatus.STOPPED, "equity is non-positive")
                continue
            if position is not None:
                for signal in enter_signals:
                    record(signal, SignalStatus.PORTFOLIO_BUSY, "one-position policy")
                continue

            tradable: list[tuple[Signal, ExecutableQuote, float]] = []
            for signal in enter_signals:
                key = _instrument_key(signal)
                candidate_quote = current_quote(key, timestamp)
                candidate_mark = current_mark(key, timestamp)
                if candidate_quote is None or candidate_mark is None:
                    record(
                        signal,
                        SignalStatus.DATA_NOT_READY,
                        "fresh executable quote and mark are required",
                    )
                else:
                    tradable.append((signal, candidate_quote, candidate_mark))
            if not tradable:
                continue
            tradable.sort(
                key=lambda row: (
                    -row[0].confidence,
                    row[0].canonical_symbol,
                    row[0].signal_id,
                )
            )
            winner, quote, winner_mark = tradable[0]
            for loser, _, _ in tradable[1:]:
                record(
                    loser,
                    SignalStatus.SIMULTANEOUS_ARBITRATION_LOSS,
                    "lower deterministic arbitration rank",
                )
            decision = self.risk.size(winner, equity)
            if decision is None:
                record(winner, SignalStatus.RISK_REJECTED, "risk model rejected signal")
                continue
            if (
                winner.market_type is MarketType.SPOT
                and decision.notional_usd > decision.margin_usd
            ):
                raise UnsupportedMarketError("leveraged SPOT position has no accounting model")
            assert winner.side is not None
            entry_price = entry_fill_price(winner.side, quote, self.execution)
            quantity = decision.notional_usd / entry_price
            entry_cost = decision.margin_usd + _fee_usd(
                quantity, entry_price, self.execution.entry_fee_rate
            )
            if not _is_fundable(entry_cost, equity):
                record(
                    winner,
                    SignalStatus.RISK_REJECTED,
                    "margin plus entry fee exceeds equity",
                )
                continue
            deadline: int | None = None
            if self.replay.max_holding_ns is not None:
                deadline = timestamp + self.replay.max_holding_ns
                if deadline <= run_end_ns:
                    _validate_timeline_days([deadline], days)
                    heapq.heappush(timeline, deadline)
            position = _OpenPosition(
                signal_id=winner.signal_id,
                exchange=winner.exchange,
                market_type=winner.market_type,
                canonical_symbol=winner.canonical_symbol,
                side=winner.side,
                entry_time_ns=timestamp,
                entry_price=entry_price,
                quantity=quantity,
                risk=decision,
                max_loss_usd=min(entry_cost, equity),
                deadline_ns=deadline,
                equity_before_usd=equity,
                peak_marked_equity_usd=equity,
            )
            append_mark(timestamp, "OPEN")
            record(winner, SignalStatus.EXECUTED, "position opened")
            if _is_liquidated(position, winner_mark, self.execution):
                close_position(timestamp, "LIQUIDATION", winner_mark)

        if position is not None:
            # Only the end of the run is a normal end: data that stops earlier leaves the
            # outcome unknown.
            if (
                current_quote(position.key, run_end_ns) is None
                or current_mark(position.key, run_end_ns) is None
            ):
                raise _accounting_gap(
                    f"{position.canonical_symbol} quotes or marks stop before the run ends"
                )
            if not self.replay.close_open_position_at_end:
                raise ReplayContractError("replay ended with an open position")
            close_position(run_end_ns, "END_OF_REPLAY")

        signal_records = tuple(records[signal.signal_id] for signal in ordered_signals)
        blocks = _accounting_blocks(days, points, trades, self.replay.starting_equity_usd)
        _validate_accounting(equity, self.replay.starting_equity_usd, trades, blocks, points)
        metrics = _metrics(self.replay.starting_equity_usd, equity, trades, blocks, points)
        return ReplayResult(
            state="PASS_ACCOUNTED",
            metrics=metrics,
            trades=tuple(trades),
            signals=signal_records,
            marked_equity=tuple(points),
            blocks_12h=blocks,
        )


def _validate_risk_parameters(
    minimum_fraction: float,
    maximum_fraction: float,
    leverage: float,
    max_notional_usd: float,
    maintenance_margin_rate: float,
) -> None:
    for name, value in (
        ("minimum_margin_fraction", minimum_fraction),
        ("maximum_margin_fraction", maximum_fraction),
    ):
        if not math.isfinite(value) or not 0.0 < value <= 1.0:
            raise ReplayContractError(f"{name} must be finite and within (0, 1]")
    if minimum_fraction > maximum_fraction:
        raise ReplayContractError("minimum margin fraction exceeds maximum")
    _require_finite_positive("leverage", leverage)
    _require_finite_positive("max_notional_usd", max_notional_usd)
    if not math.isfinite(maintenance_margin_rate) or not 0.0 <= maintenance_margin_rate < 1.0:
        raise ReplayContractError("maintenance margin rate must be within [0, 1)")


def _require_fundable_entry_fee(
    risk: RiskModel, starting_equity_usd: float, entry_fee_rate: float
) -> None:
    """Reject built-in sizing whose largest first position could not pay its entry fee.

    Later entries are checked one by one: because of the notional cap, the answer depends on
    the equity at that time.
    """

    if isinstance(risk, FixedFractionRisk):
        fraction = risk.margin_fraction
    elif isinstance(risk, AdaptiveConfidenceRisk):
        fraction = risk.maximum_margin_fraction
    else:
        return
    margin = starting_equity_usd * fraction
    notional = min(margin * risk.leverage, risk.max_notional_usd)
    if not _is_fundable(margin + notional * entry_fee_rate, starting_equity_usd):
        raise ReplayContractError(
            "margin fraction leaves no equity for the entry fee: "
            "margin + notional * entry_fee_rate must not exceed the starting equity"
        )


def _is_fundable(entry_cost_usd: float, equity_usd: float) -> bool:
    return entry_cost_usd <= equity_usd * (1.0 + 1e-12)


def _risk_decision(
    equity_usd: float,
    margin_fraction: float,
    leverage: float,
    max_notional_usd: float,
    maintenance_margin_rate: float,
) -> RiskDecision | None:
    if not math.isfinite(equity_usd):
        raise ReplayContractError("equity passed to risk model is non-finite")
    if equity_usd <= 0.0:
        return None
    margin = equity_usd * margin_fraction
    notional = min(margin * leverage, max_notional_usd)
    if margin <= 0.0 or notional <= 0.0:
        return None
    return RiskDecision(margin, leverage, notional, maintenance_margin_rate)


def is_stream_lost(event: CausalEvent) -> bool:
    """Return whether an event leaves its channel without continuous, usable state."""

    return (
        not event.channel_available
        or not event.channel_ready
        or event.reset_required
        or event.gap_before
        or event.rejected_by_quality
    )


def observe_quote(event: CausalEvent) -> QuoteObservation | None:
    """Return the quote a BOOK_TICKER event leaves behind, or ``None`` if none is executable.

    This is the shared adapter for Replay and executable labels.  A lost stream and
    a locked or crossed book have no executable quote; a malformed ready event raises.
    """

    if is_stream_lost(event):
        return None
    if event.quality.crossed is True or event.quality.locked is True:
        return None
    bid, ask = _book_prices(event)
    if ask <= bid:
        return None
    return QuoteObservation(executable_quote_from_event(event), _age_ns(event))


def executable_quote_from_event(event: CausalEvent) -> ExecutableQuote:
    """Convert one ready canonical book-ticker event into an executable quote or raise."""

    if event.channel is not Channel.BOOK_TICKER:
        raise ReplayContractError("executable quote requires a BOOK_TICKER event")
    if is_stream_lost(event):
        raise ReplayContractError("executable quote requires a ready, continuous, usable stream")
    if event.quality.crossed is True or event.quality.locked is True:
        raise ReplayContractError("locked or crossed BOOK_TICKER cannot be executed")
    bid, ask = _book_prices(event)
    return ExecutableQuote(
        event.exchange,
        event.market_type,
        event.canonical_symbol,
        event.knowledge_time_ns,
        bid,
        ask,
    )


def _book_prices(event: CausalEvent) -> tuple[float, float]:
    if event.payload is None:
        raise ReplayContractError("ready BOOK_TICKER event requires payload")
    bid = _payload_number(event.payload, "bid_price")
    ask = _payload_number(event.payload, "ask_price")
    _require_finite_positive("bid", bid)
    _require_finite_positive("ask", ask)
    return bid, ask


def _mark_from_event(event: CausalEvent) -> _MarkObservation:
    if event.payload is None:
        raise ReplayContractError("ready MARK_PRICE event requires payload")
    value = _payload_number(event.payload, "mark_price")
    _require_finite_positive("mark_price", value)
    return _MarkObservation(value, event.knowledge_time_ns, _age_ns(event))


def _payload_number(payload: dict[str, JsonValue], name: str) -> float:
    value = payload.get(name)
    if not isinstance(value, (int, float)) or isinstance(value, bool):
        raise ReplayContractError(f"payload.{name} must be a number")
    result = float(value)
    if not math.isfinite(result):
        raise ReplayContractError(f"payload.{name} must be finite")
    return result


def _age_ns(event: CausalEvent) -> int:
    if event.channel_age_ms is None:
        raise ReplayContractError("available market event requires channel_age_ms")
    value = event.channel_age_ms * 1_000_000.0
    if not math.isfinite(value) or value < 0.0:
        raise ReplayContractError("event age must be finite and non-negative")
    return int(value)


def _marked_equity(
    position: _OpenPosition,
    quote: ExecutableQuote,
    execution: ExecutionPolicy,
) -> float:
    """Equity if the position were closed now at the book, after costs and the loss limit."""

    settlement = _settle(
        position.side,
        position.quantity,
        position.entry_price,
        exit_fill_price(position.side, quote, execution),
        entry_fee_rate=execution.entry_fee_rate,
        exit_fee_rate=execution.exit_fee_rate,
    )
    value = position.equity_before_usd + position.capped_net(settlement)
    if not math.isfinite(value):
        raise ReplayContractError("marked equity is non-finite")
    return value


def _is_liquidated(position: _OpenPosition, mark_price: float, execution: ExecutionPolicy) -> bool:
    gross = linear_gross_pnl(position.side, position.quantity, position.entry_price, mark_price)
    liquidation_fee = _fee_usd(position.quantity, mark_price, execution.liquidation_fee_rate)
    collateral = position.risk.margin_usd + gross - liquidation_fee
    maintenance = position.quantity * mark_price * position.risk.maintenance_margin_rate
    return collateral <= maintenance


def _liquidation_fill_price(
    position: _OpenPosition, book_fill_price: float, mark_price: float
) -> float:
    """Worst of the book fill, the triggering mark, and the entry price.

    A lagging book therefore cannot improve a liquidation, and because the gross PnL
    is never positive a liquidation cannot book a profit.
    """

    worst = min if position.side is Side.LONG else max
    return worst(book_fill_price, mark_price, position.entry_price)


def _instrument_key(item: CausalEvent | Signal) -> _InstrumentKey:
    return item.exchange, item.market_type, item.canonical_symbol


def _accounting_gap(detail: str) -> ReplayContractError:
    return ReplayContractError(f"INVALID_RUN_POST_ENTRY_ACCOUNTING_GAP: {detail}")


def _sort_signals(signals: Iterable[Signal]) -> list[Signal]:
    return sorted(
        signals,
        key=lambda signal: (
            signal.timestamp_ns,
            0 if signal.action is SignalAction.EXIT else 1,
            -signal.confidence,
            signal.exchange,
            signal.market_type.value,
            signal.canonical_symbol,
            signal.signal_id,
        ),
    )


def _require_unique_signal_ids(signals: list[Signal]) -> None:
    ids = [signal.signal_id for signal in signals]
    if len(ids) != len(set(ids)):
        raise ReplayContractError("duplicate signal_id")


def _resolve_days(
    events: list[CausalEvent],
    signals: list[Signal],
    utc_day_ids: Iterable[int] | None,
) -> tuple[int, ...]:
    if utc_day_ids is None:
        values = {event.knowledge_time_ns // NANOSECONDS_PER_DAY for event in events} | {
            signal.timestamp_ns // NANOSECONDS_PER_DAY for signal in signals
        }
    else:
        values = set(utc_day_ids)
    if any(not isinstance(day, int) or isinstance(day, bool) or day < 0 for day in values):
        raise ReplayContractError("UTC day ids must be non-negative integers")
    return tuple(sorted(values))


def _validate_timeline_days(timeline: list[int], days: tuple[int, ...]) -> None:
    allowed = set(days)
    for timestamp in timeline:
        if timestamp // NANOSECONDS_PER_DAY not in allowed:
            raise ReplayContractError("timeline timestamp is absent from explicit UTC day ids")


def _accounting_blocks(
    days: tuple[int, ...],
    points: list[EquityPoint],
    trades: list[Trade],
    starting_equity: float,
) -> tuple[AccountingBlock, ...]:
    ordered = sorted(points, key=lambda point: (point.timestamp_ns, point.sequence))

    def equity_before(boundary_ns: int) -> float:
        result = starting_equity
        for point in ordered:
            if point.timestamp_ns >= boundary_ns:
                break
            result = point.equity_marked_usd
        return result

    blocks: list[AccountingBlock] = []
    previous_end = starting_equity
    for day in days:
        for half in (0, 1):
            start = day * NANOSECONDS_PER_DAY + half * NANOSECONDS_PER_12H
            end = start + NANOSECONDS_PER_12H
            equity_start = previous_end
            equity_end = equity_before(end)
            blocks.append(
                AccountingBlock(
                    day_id=day,
                    half=half,
                    start_time_ns=start,
                    end_time_ns=end,
                    equity_start_usd=equity_start,
                    equity_end_usd=equity_end,
                    pnl_usd=equity_end - equity_start,
                    entries=sum(start <= trade.entry_time_ns < end for trade in trades),
                )
            )
            previous_end = equity_end
    return tuple(blocks)


def _validate_accounting(
    ending_equity: float,
    starting_equity: float,
    trades: list[Trade],
    blocks: tuple[AccountingBlock, ...],
    points: list[EquityPoint],
) -> None:
    values = [ending_equity, starting_equity]
    values.extend(trade.net_pnl_usd for trade in trades)
    values.extend(point.equity_marked_usd for point in points)
    values.extend(block.pnl_usd for block in blocks)
    if not all(math.isfinite(value) for value in values):
        raise ReplayContractError("non-finite accounting output")
    for trade in trades:
        costs = [
            trade.gross_pnl_usd,
            -trade.entry_fee_usd,
            -trade.exit_fee_usd,
            trade.absorbed_loss_usd,
        ]
        if not _reconciles(costs, trade.net_pnl_usd, max(abs(value) for value in costs)):
            raise ReplayContractError("trade costs do not reconcile to net PnL")
    total = ending_equity - starting_equity
    scale = max([starting_equity, *(abs(point.equity_marked_usd) for point in points)])
    if not _reconciles([trade.net_pnl_usd for trade in trades], total, scale):
        raise ReplayContractError("trade ledger does not reconcile to ending equity")
    if blocks and not _reconciles([block.pnl_usd for block in blocks], total, scale):
        raise ReplayContractError("12-hour blocks do not reconcile to ending equity")


def _reconciles(terms: list[float], total: float, scale: float) -> bool:
    """Compare a ledger with its total, allowing one rounding error per term at ``scale``."""

    tolerance = 4.0 * sys.float_info.epsilon * (len(terms) + 1) * scale
    return abs(math.fsum(terms) - total) <= tolerance


def _metrics(
    starting_equity: float,
    ending_equity: float,
    trades: list[Trade],
    blocks: tuple[AccountingBlock, ...],
    points: list[EquityPoint],
) -> ReplayMetrics:
    pnl = [trade.net_pnl_usd for trade in trades]
    notional = sum(trade.entry_notional_usd for trade in trades)
    max_drawdown = _max_drawdown(points)
    return ReplayMetrics(
        starting_equity_usd=starting_equity,
        ending_equity_usd=ending_equity,
        total_pnl_usd=ending_equity - starting_equity,
        trades=len(trades),
        wins=sum(value > 0.0 for value in pnl),
        win_rate=sum(value > 0.0 for value in pnl) / len(pnl) if pnl else None,
        after_cost_expectancy_bps=10_000.0 * sum(pnl) / notional if pnl else None,
        max_marked_equity_drawdown_fraction=max_drawdown,
        liquidations=sum(trade.liquidated for trade in trades),
        zero_trade_blocks=sum(block.entries == 0 for block in blocks),
        absorbed_loss_usd=math.fsum(trade.absorbed_loss_usd for trade in trades),
    )


def _max_drawdown(points: list[EquityPoint]) -> float:
    peak: float | None = None
    worst = 0.0
    for point in sorted(points, key=lambda item: (item.timestamp_ns, item.sequence)):
        value = point.equity_marked_usd
        peak = value if peak is None else max(peak, value)
        worst = max(worst, (peak - value) / max(peak, 1e-12))
    return worst


def _require_side(side: Side) -> None:
    if not isinstance(side, Side):
        raise ReplayContractError("side must use the Side enum")


def _require_market_type(market_type: MarketType) -> None:
    if not isinstance(market_type, MarketType):
        raise ReplayContractError("market_type must use the canonical MarketType enum")


def _require_finite_positive(name: str, value: float) -> None:
    if not math.isfinite(value) or value <= 0.0:
        raise ReplayContractError(f"{name} must be finite and positive")


__all__ = [
    "AccountingBlock",
    "AdaptiveConfidenceRisk",
    "ExecutableQuote",
    "ExecutionPolicy",
    "FixedFractionRisk",
    "QuoteObservation",
    "ReplayContractError",
    "ReplayEngine",
    "ReplayMetrics",
    "ReplayPolicy",
    "ReplayResult",
    "RiskDecision",
    "RiskModel",
    "Side",
    "Signal",
    "SignalAction",
    "SignalRecord",
    "SignalStatus",
    "Trade",
    "UnsupportedMarketError",
    "entry_fill_price",
    "executable_quote_from_event",
    "exit_fill_price",
    "is_stream_lost",
    "linear_gross_pnl",
    "observe_quote",
    "require_linear_market",
    "round_trip_utility",
]
