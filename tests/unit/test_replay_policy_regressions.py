from __future__ import annotations

import pytest

from neot.data.canonical_events import build_candle_event, build_event
from neot.data.contracts import Channel, MarketType, Provenance
from neot.simulation.replay import (
    AdaptiveConfidenceRisk,
    ExecutionPolicy,
    FixedFractionRisk,
    ReplayContractError,
    ReplayEngine,
    ReplayPolicy,
    RiskDecision,
    Side,
    Signal,
    SignalAction,
    SignalStatus,
)

SECOND = 1_000_000_000


def provenance(order: int, suffix: str) -> Provenance:
    return Provenance(
        source_id="synthetic",
        revision="v1",
        remote_path=f"fixture/{suffix}",
        sha256="b" * 64,
        raw_row_index=order,
    )


def event(
    timestamp_ns: int,
    channel: Channel,
    payload: dict[str, float] | None,
    order: int,
    *,
    symbol: str = "BTCUSDT",
    available: bool = True,
    ready: bool = True,
    gap: bool = False,
) -> object:
    return build_event(
        exchange="BINANCE",
        market_type=MarketType.PERPETUAL,
        canonical_symbol=symbol,
        exchange_symbol=symbol,
        exchange_event_time_ns=timestamp_ns,
        source_order=order,
        channel=channel,
        provenance=provenance(order, f"{symbol}/{channel.value}"),
        payload=payload,
        available=available,
        ready=ready,
        age_ms=0.0 if available else None,
        gap_before=gap,
        reset_required=gap,
    )


def signal(
    signal_id: str,
    timestamp_ns: int = 0,
    *,
    symbol: str = "BTCUSDT",
    confidence: float = 1.0,
    action: SignalAction = SignalAction.ENTER,
) -> Signal:
    return Signal(
        signal_id,
        timestamp_ns,
        "BINANCE",
        MarketType.PERPETUAL,
        symbol,
        action,
        Side.LONG if action is SignalAction.ENTER else None,
        confidence,
    )


def quote_and_mark(
    timestamp_ns: int,
    order: int,
    *,
    symbol: str = "BTCUSDT",
    bid: float = 99.8,
    ask: float = 100.0,
    mark: float = 99.9,
) -> list[object]:
    return [
        event(
            timestamp_ns,
            Channel.BOOK_TICKER,
            {"bid_price": bid, "ask_price": ask},
            order,
            symbol=symbol,
        ),
        event(
            timestamp_ns,
            Channel.MARK_PRICE,
            {"mark_price": mark},
            order,
            symbol=symbol,
        ),
    ]


def default_engine(*, quote_age: int = 5 * SECOND) -> ReplayEngine:
    return ReplayEngine(
        execution=ExecutionPolicy(
            entry_fee_rate=0.0005,
            exit_fee_rate=0.0005,
            liquidation_fee_rate=0.0005,
            slippage_bps=2.0,
            max_quote_age_ns=quote_age,
            max_mark_age_ns=quote_age,
        ),
        risk=FixedFractionRisk(),
        replay=ReplayPolicy(),
    )


def test_01_mark_never_substitutes_executable_quote() -> None:
    events = [event(0, Channel.MARK_PRICE, {"mark_price": 100.0}, 0)]
    result = default_engine().run(events, [signal("s")], utc_day_ids=[0])
    assert result.metrics.trades == 0
    assert result.signals[0].status is SignalStatus.DATA_NOT_READY


def test_02_zero_or_missing_quote_fails_closed() -> None:
    with pytest.raises(ReplayContractError, match="positive"):
        default_engine().run(
            [
                event(
                    0,
                    Channel.BOOK_TICKER,
                    {"bid_price": 0.0, "ask_price": 100.0},
                    0,
                ),
                event(0, Channel.MARK_PRICE, {"mark_price": 100.0}, 0),
            ],
            [signal("s")],
            utc_day_ids=[0],
        )
    with pytest.raises(ReplayContractError, match="ask_price"):
        default_engine().run(
            [
                event(0, Channel.BOOK_TICKER, {"bid_price": 99.0}, 0),
                event(0, Channel.MARK_PRICE, {"mark_price": 100.0}, 0),
            ],
            [signal("s")],
            utc_day_ids=[0],
        )


def test_03_candle_is_not_an_execution_quote() -> None:
    candle = build_candle_event(
        exchange="BINANCE",
        market_type=MarketType.PERPETUAL,
        canonical_symbol="BTCUSDT",
        exchange_symbol="BTCUSDT",
        window_start_ns=0,
        window_end_ns=SECOND,
        observed_at_ns=SECOND,
        source_order=0,
        provenance=provenance(0, "candle"),
        payload={"open": 100.0, "high": 101.0, "low": 99.0, "close": 100.5},
    )
    mark = event(SECOND, Channel.MARK_PRICE, {"mark_price": 100.5}, 0)
    result = default_engine().run([candle, mark], [signal("s", SECOND)], utc_day_ids=[0])
    assert result.signals[0].status is SignalStatus.DATA_NOT_READY


def test_04_unavailable_stream_cannot_enter() -> None:
    unavailable = event(
        0,
        Channel.BOOK_TICKER,
        None,
        0,
        available=False,
        ready=False,
        gap=True,
    )
    result = default_engine().run(
        [unavailable, event(0, Channel.MARK_PRICE, {"mark_price": 100.0}, 0)],
        [signal("s")],
        utc_day_ids=[0],
    )
    assert result.signals[0].status is SignalStatus.DATA_NOT_READY


def test_05_post_entry_mark_reset_invalidates_run() -> None:
    reset = event(
        SECOND,
        Channel.MARK_PRICE,
        None,
        1,
        available=False,
        ready=False,
        gap=True,
    )
    with pytest.raises(ReplayContractError, match="POST_ENTRY_ACCOUNTING_GAP"):
        default_engine().run([*quote_and_mark(0, 0), reset], [signal("s")], utc_day_ids=[0])


def test_06_stale_quote_prevents_entry() -> None:
    events = quote_and_mark(0, 0)
    result = default_engine(quote_age=SECOND).run(
        events, [signal("s", 2 * SECOND)], utc_day_ids=[0]
    )
    assert result.signals[0].status is SignalStatus.DATA_NOT_READY


def test_07_duplicate_signal_id_is_rejected() -> None:
    with pytest.raises(ReplayContractError, match="duplicate signal_id"):
        default_engine().run(
            quote_and_mark(0, 0), [signal("same"), signal("same")], utc_day_ids=[0]
        )


def test_08_duplicate_canonical_event_is_rejected() -> None:
    rows = quote_and_mark(0, 0)
    with pytest.raises(ValueError, match="duplicate event_id"):
        default_engine().run([rows[0], rows[0]], [], utc_day_ids=[0])


class AllInRisk:
    """Custom sizing that forgets the entry fee."""

    def size(self, signal: Signal, equity_usd: float) -> RiskDecision:
        return RiskDecision(equity_usd, 10.0, 10.0 * equity_usd, 0.005)


def test_09_risk_rejects_margin_plus_fee_above_equity() -> None:
    replay = ReplayEngine(
        execution=ExecutionPolicy(entry_fee_rate=0.10, exit_fee_rate=0.0),
        risk=AllInRisk(),
        replay=ReplayPolicy(starting_equity_usd=250.0),
    )
    result = replay.run(quote_and_mark(0, 0), [signal("s")], utc_day_ids=[0])
    assert result.metrics.trades == 0
    assert result.signals[0].status is SignalStatus.RISK_REJECTED


def test_10_adaptive_risk_is_monotonic_and_bounded() -> None:
    risk = AdaptiveConfidenceRisk(
        minimum_margin_fraction=0.10,
        maximum_margin_fraction=0.40,
        leverage=10.0,
        max_notional_usd=10_000.0,
    )
    low = risk.size(signal("low", confidence=0.0), 250.0)
    high = risk.size(signal("high", confidence=1.0), 250.0)
    assert low is not None and high is not None
    assert low.margin_usd == pytest.approx(25.0)
    assert high.margin_usd == pytest.approx(100.0)
    assert low.notional_usd < high.notional_usd


def test_11_missing_explicit_day_is_rejected() -> None:
    with pytest.raises(ReplayContractError, match="explicit UTC day ids"):
        default_engine().run(quote_and_mark(0, 0), [signal("s")], utc_day_ids=None)
    with pytest.raises(ReplayContractError, match="absent"):
        default_engine().run(quote_and_mark(0, 0), [signal("s")], utc_day_ids=[1])


def test_12_one_position_policy_logs_busy_signal() -> None:
    events = [*quote_and_mark(0, 0), *quote_and_mark(SECOND, 1, symbol="ETHUSDT")]
    signals = [signal("btc"), signal("eth", SECOND, symbol="ETHUSDT")]
    result = default_engine().run(events, signals, utc_day_ids=[0])
    statuses = {row.signal_id: row.status for row in result.signals}
    assert statuses["eth"] is SignalStatus.PORTFOLIO_BUSY
    assert len(result.trades) == 1


def test_13_trade_and_12h_ledgers_reconcile_exactly() -> None:
    events = [
        *quote_and_mark(0, 0),
        *quote_and_mark(SECOND, 1, bid=101.0, ask=101.2, mark=101.1),
    ]
    signals = [signal("open"), signal("exit", SECOND, action=SignalAction.EXIT)]
    result = default_engine().run(events, signals, utc_day_ids=[0])
    trade_total = sum(trade.net_pnl_usd for trade in result.trades)
    block_total = sum(block.pnl_usd for block in result.blocks_12h)
    assert trade_total == pytest.approx(result.metrics.total_pnl_usd)
    assert block_total == pytest.approx(result.metrics.total_pnl_usd)
