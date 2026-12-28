from __future__ import annotations

import random

import pytest

from neot.data.canonical_events import build_event
from neot.data.contracts import (
    CausalEvent,
    Channel,
    MarketType,
    Provenance,
    QualityFlags,
    ReplayQuality,
)
from neot.labels.executable_utility import (
    ExecutableLabelSpec,
    Instrument,
    LabelContractError,
    ObservationPrefix,
    build_executable_labels,
)
from neot.simulation.replay import (
    ExecutionPolicy,
    FixedFractionRisk,
    ReplayContractError,
    ReplayEngine,
    ReplayPolicy,
    Side,
    Signal,
    SignalAction,
)

SECOND = 1_000_000_000
NOTIONAL = 1_000.0


def market_event(
    timestamp_ns: int,
    channel: Channel,
    payload: dict[str, float],
    order: int,
    symbol: str = "BTCUSDT",
) -> CausalEvent:
    return build_event(
        exchange="BINANCE",
        market_type=MarketType.PERPETUAL,
        canonical_symbol=symbol,
        exchange_symbol=symbol,
        exchange_event_time_ns=timestamp_ns,
        source_order=order,
        channel=channel,
        provenance=Provenance("synthetic", "v1", f"{symbol}/{channel.value}", "d" * 64, order),
        payload=payload,
        age_ms=0.0,
        quality=QualityFlags(replay_quality=ReplayQuality.PASS, crossed=False),
    )


def quote(timestamp_ns: int, bid: float, ask: float, order: int) -> CausalEvent:
    return market_event(
        timestamp_ns, Channel.BOOK_TICKER, {"bid_price": bid, "ask_price": ask}, order
    )


def mark(timestamp_ns: int, value: float, order: int) -> CausalEvent:
    return market_event(timestamp_ns, Channel.MARK_PRICE, {"mark_price": value}, order)


def execution() -> ExecutionPolicy:
    return ExecutionPolicy(
        entry_fee_rate=0.0007,
        exit_fee_rate=0.0009,
        liquidation_fee_rate=0.0005,
        slippage_bps=3.0,
        max_quote_age_ns=10 * SECOND,
        max_mark_age_ns=10 * SECOND,
    )


def label_events() -> list[CausalEvent]:
    return [quote(0, 99.9, 100.1, 0), quote(10 * SECOND, 102.0, 102.2, 1)]


def replay_events() -> list[CausalEvent]:
    return [
        quote(0, 99.9, 100.1, 0),
        mark(0, 100.0, 0),
        quote(10 * SECOND, 102.0, 102.2, 1),
        mark(10 * SECOND, 102.1, 1),
    ]


def replay(side: Side):
    engine = ReplayEngine(
        execution=execution(),
        risk=FixedFractionRisk(
            margin_fraction=0.5,
            leverage=1.0,
            max_notional_usd=NOTIONAL,
            maintenance_margin_rate=0.0,
        ),
        replay=ReplayPolicy(starting_equity_usd=2 * NOTIONAL),
    )
    signals = [
        Signal(
            "open",
            0,
            "BINANCE",
            MarketType.PERPETUAL,
            "BTCUSDT",
            SignalAction.ENTER,
            side,
        ),
        Signal(
            "close",
            10 * SECOND,
            "BINANCE",
            MarketType.PERPETUAL,
            "BTCUSDT",
            SignalAction.EXIT,
        ),
    ]
    return engine.run(replay_events(), signals, utc_day_ids=[0]).trades[0]


def labels():
    return build_executable_labels(
        label_events(),
        observation=ObservationPrefix(0, feature_event_times_ns=(0,)),
        instrument=Instrument("BINANCE", MarketType.PERPETUAL, "BTCUSDT"),
        spec=ExecutableLabelSpec(
            horizon_ns=10 * SECOND,
            notional_usd=NOTIONAL,
            barrier_bps=25.0,
        ),
        execution=execution(),
    )


def test_long_label_utility_equals_replay_trade_pnl() -> None:
    assert labels().terminal.long_utility_usd == pytest.approx(replay(Side.LONG).net_pnl_usd)


def test_short_label_utility_equals_replay_trade_pnl() -> None:
    assert labels().terminal.short_utility_usd == pytest.approx(replay(Side.SHORT).net_pnl_usd)


def test_labels_and_replay_share_actual_fill_prices() -> None:
    outcome = labels()
    trade = replay(Side.LONG)
    assert outcome.entry_quote.ask < trade.entry_price
    assert outcome.terminal_quote.bid > trade.exit_price


def test_canonical_event_input_is_order_invariant_for_labels_and_replay() -> None:
    outcome = build_executable_labels(
        reversed(label_events()),
        observation=ObservationPrefix(0),
        instrument=Instrument("BINANCE", MarketType.PERPETUAL, "BTCUSDT"),
        spec=ExecutableLabelSpec(10 * SECOND, notional_usd=NOTIONAL, barrier_bps=25.0),
        execution=execution(),
    )
    assert outcome == labels()


def test_future_suffix_changes_label_without_mutating_observation_prefix() -> None:
    prefix = ObservationPrefix(0, feature_event_times_ns=(0,))
    common = [quote(0, 99.9, 100.1, 0)]
    up = build_executable_labels(
        [*common, quote(10 * SECOND, 102.0, 102.2, 1)],
        observation=prefix,
        instrument=Instrument("BINANCE", MarketType.PERPETUAL, "BTCUSDT"),
        spec=ExecutableLabelSpec(10 * SECOND, notional_usd=NOTIONAL, barrier_bps=25.0),
        execution=execution(),
    )
    down = build_executable_labels(
        [*common, quote(10 * SECOND, 97.8, 98.0, 1)],
        observation=prefix,
        instrument=Instrument("BINANCE", MarketType.PERPETUAL, "BTCUSDT"),
        spec=ExecutableLabelSpec(10 * SECOND, notional_usd=NOTIONAL, barrier_bps=25.0),
        execution=execution(),
    )
    assert prefix.feature_event_times_ns == (0,)
    assert up.terminal.side != down.terminal.side


def random_path(
    generator: random.Random, steps: int
) -> tuple[list[CausalEvent], list[CausalEvent]]:
    """One to three quotes and one mark per second."""

    price = 100.0
    quotes, marks = [], []
    for step in range(steps):
        for _ in range(generator.randint(1, 3)):
            price *= 1.0 + generator.uniform(-0.004, 0.004)
            half_spread = generator.uniform(0.005, 0.1)
            quotes.append(
                quote(step * SECOND, price - half_spread, price + half_spread, len(quotes))
            )
        marks.append(mark(step * SECOND, price, step))
    return quotes, marks


def replay_utility_bps(
    events: list[CausalEvent], side: Side, exit_ns: int, policy: ExecutionPolicy
) -> float:
    engine = ReplayEngine(
        execution=policy,
        risk=FixedFractionRisk(
            margin_fraction=0.5, max_notional_usd=NOTIONAL, maintenance_margin_rate=0.0
        ),
    )
    identity = ("BINANCE", MarketType.PERPETUAL, "BTCUSDT")
    signals = [
        Signal("open", 0, *identity, SignalAction.ENTER, side),
        Signal("close", exit_ns, *identity, SignalAction.EXIT),
    ]
    trade = engine.run(events, signals, utc_day_ids=[0]).trades[0]
    assert (trade.exit_reason, trade.exit_time_ns) == ("SIGNAL_EXIT", exit_ns)
    return 10_000.0 * trade.net_pnl_usd / NOTIONAL


def test_labels_match_replay_exits_on_random_paths_with_several_quotes_per_timestamp() -> None:
    generator = random.Random(3)
    steps, barrier_bps = 8, 20.0
    hits = 0
    for _ in range(300):
        quotes, marks = random_path(generator, steps)
        policy = ExecutionPolicy(
            entry_fee_rate=generator.uniform(0.0, 0.001),
            exit_fee_rate=generator.uniform(0.0, 0.001),
            slippage_bps=generator.uniform(0.0, 5.0),
        )
        label = build_executable_labels(
            quotes,
            observation=ObservationPrefix(0),
            instrument=Instrument("BINANCE", MarketType.PERPETUAL, "BTCUSDT"),
            spec=ExecutableLabelSpec(
                (steps - 1) * SECOND, notional_usd=NOTIONAL, barrier_bps=barrier_bps
            ),
            execution=policy,
        )
        passage = label.first_passage
        first_hits = {}
        for side, terminal, hit_time, peak in (
            (
                Side.LONG,
                label.terminal.long_utility_bps,
                passage.long_hit_time_ns,
                passage.long_peak_bps,
            ),
            (
                Side.SHORT,
                label.terminal.short_utility_bps,
                passage.short_hit_time_ns,
                passage.short_peak_bps,
            ),
        ):
            utilities = {
                step * SECOND: replay_utility_bps([*quotes, *marks], side, step * SECOND, policy)
                for step in range(1, steps)
            }
            hit = next((time for time, value in utilities.items() if value >= barrier_bps), None)
            assert hit_time == hit
            assert terminal == pytest.approx(utilities[(steps - 1) * SECOND], abs=1e-8)
            assert peak == pytest.approx(max(utilities.values()), abs=1e-8)
            if hit is not None:
                first_hits[f"{side.value}_FIRST"] = hit
        expected = min(first_hits, key=first_hits.__getitem__, default="NO_HIT")
        assert passage.outcome.value == expected
        hits += len(first_hits)
    assert hits > 100


def test_labels_and_replay_reject_the_same_quote_holes() -> None:
    generator = random.Random(5)
    policy = ExecutionPolicy(max_quote_age_ns=2 * SECOND, max_mark_age_ns=100 * SECOND)
    rejected = 0
    for _ in range(100):
        quotes, marks = random_path(generator, 10)
        dropped = set(generator.sample(range(1, 9), 4)) if generator.random() < 0.7 else set()
        kept = [row for row in quotes if row.knowledge_time_ns // SECOND not in dropped]
        hole = any({step, step + 1} <= dropped for step in range(1, 9))

        def label(rows: list[CausalEvent] = kept) -> object:
            return build_executable_labels(
                rows,
                observation=ObservationPrefix(0),
                instrument=Instrument("BINANCE", MarketType.PERPETUAL, "BTCUSDT"),
                spec=ExecutableLabelSpec(9 * SECOND, notional_usd=NOTIONAL),
                execution=policy,
            )

        if not hole:
            label()
            replay_utility_bps([*kept, *marks], Side.LONG, 9 * SECOND, policy)
            continue
        rejected += 1
        with pytest.raises(LabelContractError, match="stale"):
            label()
        with pytest.raises(ReplayContractError, match="POST_ENTRY_ACCOUNTING_GAP"):
            replay_utility_bps([*kept, *marks], Side.LONG, 9 * SECOND, policy)
    assert 20 < rejected < 80


@pytest.mark.parametrize("exit_by", ["signal", "max_hold"])
def test_labels_and_replay_agree_when_the_stream_of_a_trade_dies(exit_by: str) -> None:
    """Another instrument keeps the run alive, or the run ends together with the stream.

    A run that ends before the horizon closes the trade there; a label has no such exit.
    """

    generator = random.Random(9)
    age_ns = 3 * SECOND
    policy = ExecutionPolicy(max_quote_age_ns=age_ns, max_mark_age_ns=age_ns)
    identity = ("BINANCE", MarketType.PERPETUAL, "BTCUSDT")
    outcomes: dict[str, int] = {}
    for _ in range(200):
        quotes, marks = random_path(generator, generator.randint(2, 12))
        run_seconds = generator.choice([0, 40])
        others = [
            market_event(step * SECOND, Channel.MARK_PRICE, {"mark_price": 1.0}, step, "ETHUSDT")
            for step in range(run_seconds)
        ]
        horizon_ns = generator.randint(1, 15) * SECOND
        engine = ReplayEngine(
            execution=policy,
            risk=FixedFractionRisk(
                margin_fraction=0.5, max_notional_usd=NOTIONAL, maintenance_margin_rate=0.0
            ),
            replay=ReplayPolicy(max_holding_ns=horizon_ns if exit_by == "max_hold" else None),
        )
        signals = [Signal("open", 0, *identity, SignalAction.ENTER, Side.LONG)]
        if exit_by == "signal":
            signals.append(Signal("close", horizon_ns, *identity, SignalAction.EXIT))
        events = [*quotes, *marks, *others]
        run_end_ns = max(row.knowledge_time_ns for row in events)
        try:
            label = build_executable_labels(
                quotes,
                observation=ObservationPrefix(0),
                instrument=Instrument(*identity),
                spec=ExecutableLabelSpec(horizon_ns, notional_usd=NOTIONAL),
                execution=policy,
            )
        except LabelContractError as error:
            assert "stale" in str(error)
            if exit_by == "max_hold" and run_end_ns < horizon_ns:
                trade = engine.run(events, signals, utc_day_ids=[0]).trades[0]
                assert (trade.exit_reason, trade.exit_time_ns) == ("END_OF_REPLAY", run_end_ns)
                outcomes["run too short"] = outcomes.get("run too short", 0) + 1
                continue
            with pytest.raises(ReplayContractError, match="POST_ENTRY_ACCOUNTING_GAP"):
                engine.run(events, signals, utc_day_ids=[0])
            outcomes["rejected"] = outcomes.get("rejected", 0) + 1
            continue
        trade = engine.run(events, signals, utc_day_ids=[0]).trades[0]
        assert trade.net_pnl_usd == pytest.approx(label.terminal.long_utility_usd, abs=1e-9)
        outcomes[trade.exit_reason] = outcomes.get(trade.exit_reason, 0) + 1
    expected = {
        "signal": {"SIGNAL_EXIT"},
        "max_hold": {"MAX_HOLD", "END_OF_REPLAY", "run too short"},
    }[exit_by]
    assert set(outcomes) == {"rejected", *expected}
    assert min(outcomes.values()) > 10
