"""Deterministic event-driven execution replay.

The module consumes the canonical :class:`~neot.data.contracts.CausalEvent`
contract. It deliberately keeps signal generation, execution,
risk sizing, and accounting as separate concepts.  Missing market data is
never converted to a numeric zero or a mark-price fill.
"""

from __future__ import annotations

import math
from collections.abc import Iterable
from dataclasses import dataclass
from enum import StrEnum
from typing import Protocol

from neot.data.canonical_events import sort_causal, validate_consumed_streams
from neot.data.contracts import CausalEvent, Channel, JsonValue, MarketType

NANOSECONDS_PER_DAY = 86_400_000_000_000
NANOSECONDS_PER_12H = NANOSECONDS_PER_DAY // 2


class ReplayContractError(RuntimeError):
    """Raised when replay cannot produce complete causal accounting."""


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
        _require_finite_positive("bid", self.bid)
        _require_finite_positive("ask", self.ask)
        if self.ask <= self.bid:
            raise ReplayContractError("executable quote must satisfy ask > bid")
        if self.timestamp_ns < 0:
            raise ReplayContractError("quote timestamp cannot be negative")


@dataclass(frozen=True, slots=True)
class ExecutionPolicy:
    """Market-order execution assumptions shared by replay and future labels."""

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
    starting_equity_usd: float
    ending_equity_usd: float
    total_pnl_usd: float
    trades: int
    wins: int
    win_rate: float
    after_cost_expectancy_bps: float
    max_marked_equity_drawdown_fraction: float
    liquidations: int
    zero_trade_blocks: int


@dataclass(frozen=True, slots=True)
class ReplayResult:
    state: str
    metrics: ReplayMetrics
    trades: tuple[Trade, ...]
    signals: tuple[SignalRecord, ...]
    marked_equity: tuple[EquityPoint, ...]
    blocks_12h: tuple[AccountingBlock, ...]


@dataclass(slots=True)
class _TimedQuote:
    quote: ExecutableQuote
    declared_age_ns: int


@dataclass(slots=True)
class _TimedMark:
    value: float
    timestamp_ns: int
    declared_age_ns: int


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
    entry_fee_usd: float
    equity_before_usd: float
    peak_marked_equity_usd: float
    max_drawdown_fraction: float = 0.0

    @property
    def key(self) -> tuple[str, MarketType, str]:
        return self.exchange, self.market_type, self.canonical_symbol


def entry_fill_price(side: Side, quote: ExecutableQuote, policy: ExecutionPolicy) -> float:
    """Return an adverse market-entry fill from executable best quotes."""

    slip = policy.slippage_bps / 10_000.0
    price = quote.ask * (1.0 + slip) if side is Side.LONG else quote.bid * (1.0 - slip)
    _require_finite_positive("entry fill", price)
    return price


def exit_fill_price(side: Side, quote: ExecutableQuote, policy: ExecutionPolicy) -> float:
    """Return an adverse market-exit fill from executable best quotes."""

    slip = policy.slippage_bps / 10_000.0
    price = quote.bid * (1.0 - slip) if side is Side.LONG else quote.ask * (1.0 + slip)
    _require_finite_positive("exit fill", price)
    return price


def linear_gross_pnl(side: Side, quantity: float, entry_price: float, exit_price: float) -> float:
    """Linear futures gross PnL in quote currency."""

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


def round_trip_utility(
    side: Side,
    entry_quote: ExecutableQuote,
    exit_quote: ExecutableQuote,
    notional_usd: float,
    policy: ExecutionPolicy,
) -> float:
    """Generic executable after-cost PnL used by replay and future Labels."""

    _require_finite_positive("notional_usd", notional_usd)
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
    quantity = notional_usd / entry
    gross = linear_gross_pnl(side, quantity, entry, exit_)
    entry_fee = quantity * entry * policy.entry_fee_rate
    exit_fee = quantity * exit_ * policy.exit_fee_rate
    result = gross - entry_fee - exit_fee
    if not math.isfinite(result):
        raise ReplayContractError("round-trip utility is non-finite")
    return result


class ReplayEngine:
    """Deterministic one-position replay over canonical causal events."""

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
        if self.replay.require_explicit_day_ids and utc_day_ids is None:
            raise ReplayContractError("official replay requires explicit UTC day ids")

        days = _resolve_days(ordered_events, ordered_signals, utc_day_ids)
        timeline_values = {event.knowledge_time_ns for event in ordered_events} | {
            signal.timestamp_ns for signal in ordered_signals
        }
        if self.replay.max_holding_ns is not None:
            timeline_values.update(
                signal.timestamp_ns + self.replay.max_holding_ns
                for signal in ordered_signals
                if signal.action is SignalAction.ENTER
            )
        timeline = sorted(timeline_values)
        _validate_timeline_days(timeline, days)

        events_by_time: dict[int, list[CausalEvent]] = {}
        for event in ordered_events:
            events_by_time.setdefault(event.knowledge_time_ns, []).append(event)
        signals_by_time: dict[int, list[Signal]] = {}
        for signal in ordered_signals:
            signals_by_time.setdefault(signal.timestamp_ns, []).append(signal)

        quotes: dict[tuple[str, MarketType, str], _TimedQuote] = {}
        marks: dict[tuple[str, MarketType, str], _TimedMark] = {}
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

        def current_quote(key: tuple[str, MarketType, str], now_ns: int) -> ExecutableQuote | None:
            item = quotes.get(key)
            if item is None:
                return None
            age = item.declared_age_ns + now_ns - item.quote.timestamp_ns
            return item.quote if 0 <= age <= self.execution.max_quote_age_ns else None

        def current_mark(key: tuple[str, MarketType, str], now_ns: int) -> float | None:
            item = marks.get(key)
            if item is None:
                return None
            age = item.declared_age_ns + now_ns - item.timestamp_ns
            return item.value if 0 <= age <= self.execution.max_mark_age_ns else None

        def append_mark(now_ns: int, event_name: str) -> tuple[ExecutableQuote, float]:
            nonlocal sequence
            assert position is not None
            quote = current_quote(position.key, now_ns)
            mark = current_mark(position.key, now_ns)
            if quote is None or mark is None:
                raise ReplayContractError(
                    "INVALID_RUN_POST_ENTRY_ACCOUNTING_GAP: fresh quote and mark are required"
                )
            marked = _marked_equity(position, quote, self.execution)
            position.peak_marked_equity_usd = max(position.peak_marked_equity_usd, marked)
            position.max_drawdown_fraction = max(
                position.max_drawdown_fraction,
                (position.peak_marked_equity_usd - marked)
                / max(position.peak_marked_equity_usd, 1e-12),
            )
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
            return quote, mark

        def close_position(now_ns: int, reason: str, liquidated: bool) -> None:
            nonlocal equity, position, sequence
            assert position is not None
            quote, _ = append_mark(now_ns, "PRE_CLOSE_MARK")
            exit_price = exit_fill_price(position.side, quote, self.execution)
            gross = linear_gross_pnl(
                position.side, position.quantity, position.entry_price, exit_price
            )
            exit_notional = position.quantity * exit_price
            fee_rate = (
                self.execution.liquidation_fee_rate if liquidated else self.execution.exit_fee_rate
            )
            exit_fee = exit_notional * fee_rate
            raw_net = gross - position.entry_fee_usd - exit_fee
            net = max(-position.risk.margin_usd, raw_net) if liquidated else raw_net
            equity_after = position.equity_before_usd + net
            if not math.isfinite(equity_after):
                raise ReplayContractError("non-finite equity after close")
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
                exit_notional_usd=exit_notional,
                entry_fee_usd=position.entry_fee_usd,
                exit_fee_usd=exit_fee,
                gross_pnl_usd=gross,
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

        for timestamp in timeline:
            for event in events_by_time.get(timestamp, []):
                key = (event.exchange, event.market_type, event.canonical_symbol)
                if event.channel in {Channel.BOOK_TICKER, Channel.MARK_PRICE} and (
                    not event.channel_available
                    or not event.channel_ready
                    or event.reset_required
                    or event.gap_before
                ):
                    if event.channel is Channel.BOOK_TICKER:
                        quotes.pop(key, None)
                    else:
                        marks.pop(key, None)
                    if position is not None and position.key == key:
                        raise ReplayContractError(
                            "INVALID_RUN_POST_ENTRY_ACCOUNTING_GAP: canonical stream reset"
                        )
                    continue
                if event.channel is Channel.BOOK_TICKER:
                    quotes[key] = _quote_from_event(event)
                elif event.channel is Channel.MARK_PRICE:
                    marks[key] = _mark_from_event(event)

            if position is not None:
                quote, mark = append_mark(timestamp, "OPEN_MARK")
                if _is_liquidated(position, mark, self.execution):
                    close_position(timestamp, "LIQUIDATION", True)
                elif (
                    self.replay.max_holding_ns is not None
                    and timestamp - position.entry_time_ns >= self.replay.max_holding_ns
                ):
                    del quote
                    close_position(timestamp, "MAX_HOLD", False)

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
                elif (
                    signal.exchange,
                    signal.market_type,
                    signal.canonical_symbol,
                ) != position.key:
                    record(signal, SignalStatus.POSITION_MISMATCH, "exit identity mismatch")
                else:
                    close_position(timestamp, "SIGNAL_EXIT", False)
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
                key = (signal.exchange, signal.market_type, signal.canonical_symbol)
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
            assert winner.side is not None
            entry_price = entry_fill_price(winner.side, quote, self.execution)
            quantity = decision.notional_usd / entry_price
            entry_fee = decision.notional_usd * self.execution.entry_fee_rate
            if decision.margin_usd + entry_fee > equity + 1e-9:
                record(
                    winner,
                    SignalStatus.RISK_REJECTED,
                    "margin plus entry fee exceeds equity",
                )
                continue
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
                entry_fee_usd=entry_fee,
                equity_before_usd=equity,
                peak_marked_equity_usd=equity,
            )
            append_mark(timestamp, "OPEN")
            record(winner, SignalStatus.EXECUTED, "position opened")
            if _is_liquidated(position, winner_mark, self.execution):
                close_position(timestamp, "LIQUIDATION", True)

        if position is not None:
            if not self.replay.close_open_position_at_end:
                raise ReplayContractError("replay ended with an open position")
            if not timeline:
                raise ReplayContractError("cannot close position without timeline")
            close_position(timeline[-1], "END_OF_REPLAY", False)

        signal_records = tuple(
            records.get(
                signal.signal_id,
                SignalRecord(
                    signal.signal_id,
                    signal.timestamp_ns,
                    SignalStatus.DATA_NOT_READY,
                    "signal was not processed",
                ),
            )
            for signal in ordered_signals
        )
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


def executable_quote_from_event(event: CausalEvent) -> ExecutableQuote:
    """Convert one ready canonical book-ticker event into an executable quote.

    This is the shared adapter for Replay and executable labels.  Availability,
    readiness, channel identity, and reset handling remain the caller's
    responsibility because they depend on the surrounding causal stream.
    """

    if event.channel is not Channel.BOOK_TICKER:
        raise ReplayContractError("executable quote requires a BOOK_TICKER event")
    if not event.channel_available or not event.channel_ready or event.reset_required:
        raise ReplayContractError("executable quote requires ready, available stream state")
    if event.payload is None:
        raise ReplayContractError("ready BOOK_TICKER event requires payload")
    if event.quality.crossed is True:
        raise ReplayContractError("crossed BOOK_TICKER cannot be executed")
    bid = _payload_number(event.payload, "bid_price")
    ask = _payload_number(event.payload, "ask_price")
    return ExecutableQuote(
        event.exchange,
        event.market_type,
        event.canonical_symbol,
        event.knowledge_time_ns,
        bid,
        ask,
    )


def _quote_from_event(event: CausalEvent) -> _TimedQuote:
    return _TimedQuote(executable_quote_from_event(event), _age_ns(event))


def _mark_from_event(event: CausalEvent) -> _TimedMark:
    if event.payload is None:
        raise ReplayContractError("ready MARK_PRICE event requires payload")
    value = _payload_number(event.payload, "mark_price")
    _require_finite_positive("mark_price", value)
    return _TimedMark(value, event.knowledge_time_ns, _age_ns(event))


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
    exit_price = exit_fill_price(position.side, quote, execution)
    gross = linear_gross_pnl(position.side, position.quantity, position.entry_price, exit_price)
    exit_fee = position.quantity * exit_price * execution.exit_fee_rate
    value = position.equity_before_usd + gross - position.entry_fee_usd - exit_fee
    if not math.isfinite(value):
        raise ReplayContractError("marked equity is non-finite")
    return value


def _is_liquidated(position: _OpenPosition, mark_price: float, execution: ExecutionPolicy) -> bool:
    _require_finite_positive("mark_price", mark_price)
    gross = linear_gross_pnl(position.side, position.quantity, position.entry_price, mark_price)
    mark_notional = position.quantity * mark_price
    liquidation_fee = mark_notional * execution.liquidation_fee_rate
    collateral = position.risk.margin_usd + gross - position.entry_fee_usd - liquidation_fee
    maintenance = mark_notional * position.risk.maintenance_margin_rate
    return collateral <= maintenance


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

    def equity_at(timestamp_ns: int) -> float:
        result = starting_equity
        for point in ordered:
            if point.timestamp_ns > timestamp_ns:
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
            equity_end = equity_at(end)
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
    trade_total = sum(trade.net_pnl_usd for trade in trades)
    total = ending_equity - starting_equity
    if not math.isclose(trade_total, total, rel_tol=0.0, abs_tol=1e-8):
        raise ReplayContractError("trade ledger does not reconcile to ending equity")
    if blocks:
        block_total = sum(block.pnl_usd for block in blocks)
        if not math.isclose(block_total, total, rel_tol=0.0, abs_tol=1e-8):
            raise ReplayContractError("12-hour blocks do not reconcile to ending equity")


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
        win_rate=sum(value > 0.0 for value in pnl) / len(pnl) if pnl else 0.0,
        after_cost_expectancy_bps=(10_000.0 * sum(pnl) / notional) if notional else 0.0,
        max_marked_equity_drawdown_fraction=max_drawdown,
        liquidations=sum(trade.liquidated for trade in trades),
        zero_trade_blocks=sum(block.entries == 0 for block in blocks),
    )


def _max_drawdown(points: list[EquityPoint]) -> float:
    peak: float | None = None
    worst = 0.0
    for point in sorted(points, key=lambda item: (item.timestamp_ns, item.sequence)):
        value = point.equity_marked_usd
        peak = value if peak is None else max(peak, value)
        worst = max(worst, (peak - value) / max(peak, 1e-12))
    return worst


def _require_finite_positive(name: str, value: float) -> None:
    if not math.isfinite(value) or value <= 0.0:
        raise ReplayContractError(f"{name} must be finite and positive")


__all__ = [
    "AccountingBlock",
    "AdaptiveConfidenceRisk",
    "ExecutableQuote",
    "ExecutionPolicy",
    "FixedFractionRisk",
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
    "entry_fill_price",
    "executable_quote_from_event",
    "exit_fill_price",
    "linear_gross_pnl",
    "round_trip_utility",
]
