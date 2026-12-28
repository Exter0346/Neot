"""Seeded random streams against the independent oracle and against their own future."""

from __future__ import annotations

import random
from dataclasses import replace

import pytest
from tests.oracles.causal_panel_oracle import TradeRow, flow_window_oracle

from neot.data.canonical_events import build_event
from neot.data.causal_panel import (
    PanelBundle,
    PanelContract,
    PanelStream,
    SymbolStreams,
    build_causal_panel,
)
from neot.data.contracts import (
    CausalEvent,
    Channel,
    JsonValue,
    MarketType,
    Provenance,
    QualityFlags,
    ReplayQuality,
    TimeBasis,
)

INTERVAL_NS = 10
END_NS = 60
CONTRACT = PanelContract(
    dataset_role="random_streams",
    expected_symbols=("BTCUSDT",),
    start_ns=0,
    end_ns=END_NS,
    interval_ns=INTERVAL_NS,
    l2_stale_after_ns=25,
    time_basis=TimeBasis.OBSERVED_TIME,
)


def observed(
    channel: Channel,
    payload: dict[str, JsonValue] | None,
    *,
    known_ns: int,
    order: int,
    lag_ns: int = 0,
    sequence: int | None = None,
    previous: int | None = None,
    multiplier: str | None = None,
    market_type: MarketType = MarketType.PERPETUAL,
    gap: bool = False,
    quality: QualityFlags | None = None,
) -> CausalEvent:
    event_ns = max(0, known_ns - lag_ns)
    return build_event(
        exchange="test",
        market_type=market_type,
        canonical_symbol="BTCUSDT",
        exchange_symbol="BTCUSDT",
        exchange_event_time_ns=event_ns,
        receive_time_ns=known_ns,
        source_order=order,
        source_sequence=sequence,
        previous_source_sequence=previous,
        channel=channel,
        provenance=Provenance(
            "flow" if channel is Channel.TRADE else "book",
            "v1",
            "BTCUSDT",
            "c" * 64,
            order,
            contract_multiplier=None if multiplier is None else float(multiplier),
            time_basis=TimeBasis.OBSERVED_TIME,
        ),
        payload=payload,
        available=payload is not None,
        ready=payload is not None,
        age_ms=None if payload is None else (known_ns - event_ns) / 1_000_000,
        gap_before=gap,
        reset_required=gap,
        quality=quality,
    )


def flow_event(
    row: TradeRow, *, lag_ns: int, multiplier: str | None, market_type: MarketType
) -> CausalEvent:
    populated = row.kind in {"trade", "bad"}
    return observed(
        Channel.TRADE,
        {
            "trade_id": row.trade_id,
            "side": row.side,
            "price": float(row.price),
            "quantity": float(row.quantity),
        }
        if populated
        else None,
        known_ns=row.known_ns,
        order=row.order,
        lag_ns=lag_ns,
        sequence=row.sequence,
        previous=row.previous,
        multiplier=multiplier,
        market_type=market_type,
        gap=row.kind == "gap",
        quality=QualityFlags(row_excluded=True) if row.kind == "bad" else None,
    )


def random_rows(rng: random.Random, *, first_ns: int = 0, order: int = 1) -> list[TradeRow]:
    """Trades around window boundaries with holes, declared breaks, bad rows, and outages."""

    rows: list[TradeRow] = []
    known_ns, sequence = first_ns, order * 10
    while known_ns < END_NS:
        kind = rng.choices(["trade", "bad", "down", "gap"], [16, 1, 1, 1])[0]
        previous = rng.choice([None, sequence])
        sequence += rng.choices([1, 5], [12, 1])[0]
        if previous is not None and rng.random() < 0.05:
            previous += 1
        rows.append(
            TradeRow(
                known_ns=known_ns,
                order=order,
                kind=kind,
                trade_id=str(order),
                side=rng.choice(["buy", "sell"]),
                price=rng.choice(["99.9", "100", "100.1"]),
                quantity=rng.choice(["0.1", "0.2", "0.3", "7"]),
                sequence=None if kind == "down" else sequence,
                previous=None if kind == "down" else previous,
            )
        )
        order += 1
        # Many steps land exactly on a decision time, where an off-by-one would leak.
        known_ns += rng.choice([0, 1, 3, INTERVAL_NS - known_ns % INTERVAL_NS])
    return rows


def random_book(rng: random.Random, *, first_ns: int = 0, order: int = 1) -> list[CausalEvent]:
    """Snapshots, deltas, gaps, and events that arrive after a newer one."""

    events: list[CausalEvent] = []
    known_ns, sequence = first_ns, order * 10
    while known_ns < END_NS:
        sequence += 1
        common = {"known_ns": known_ns, "order": order, "sequence": sequence}
        lag_ns = rng.choice([0, 0, 0, 1, 6])
        action = rng.choices(["snapshot", "delta", "gap"], [3, 9, 1])[0]
        if not events or action == "snapshot":
            event = observed(
                Channel.BOOK_SNAPSHOT,
                {"bids": [[99, rng.randint(1, 9)], [98, 1]], "asks": [[101, rng.randint(1, 9)]]},
                lag_ns=lag_ns,
                quality=QualityFlags(snapshot_complete=True, replay_quality=ReplayQuality.PASS),
                **common,  # type: ignore[arg-type]
            )
        elif action == "delta":
            event = observed(
                Channel.BOOK_DELTA,
                {"side": "bid", "price": rng.choice([98, 99, 100]), "quantity": rng.randint(0, 9)},
                lag_ns=lag_ns,
                **common,  # type: ignore[arg-type]
            )
        else:
            event = observed(Channel.BOOK_DELTA, None, gap=True, **common)  # type: ignore[arg-type]
        events.append(event)
        order += 1
        known_ns += rng.choice([0, 1, 4, INTERVAL_NS - known_ns % INTERVAL_NS])
    return events


def panel(flow: list[CausalEvent], book: list[CausalEvent]) -> PanelBundle:
    streams = SymbolStreams(
        flow=PanelStream.seal(family="flow", symbol="BTCUSDT", events=flow),
        l2=PanelStream.seal(family="l2", symbol="BTCUSDT", events=book),
    )
    return build_causal_panel(CONTRACT, {"BTCUSDT": streams})


@pytest.mark.parametrize(
    ("market_type", "multiplier"),
    [
        (MarketType.PERPETUAL, None),
        (MarketType.PERPETUAL, "0.001"),
        (MarketType.INVERSE_PERPETUAL, "100"),
    ],
)
def test_flow_rows_match_an_oracle_that_recomputes_every_decision(
    market_type: MarketType, multiplier: str | None
) -> None:
    rng = random.Random(20260901)
    seen: set[tuple[object, object]] = set()
    for _ in range(100):
        rows = random_rows(rng)
        events = [
            flow_event(
                row,
                lag_ns=rng.choice([0, 0, 7]),
                multiplier=multiplier,
                market_type=market_type,
            )
            for row in rows
        ]
        rng.shuffle(events)
        for actual in panel(events, []).rows:
            expected = flow_window_oracle(
                rows,
                start_ns=actual.decision_time_ns - INTERVAL_NS,
                end_ns=actual.decision_time_ns,
                multiplier=multiplier,
                inverse=market_type is MarketType.INVERSE_PERPETUAL,
            )
            assert {name: actual.features[name] for name in expected} == expected
            seen.add((expected["flow_available"], expected["flow_ready"]))
    assert seen == {(False, False), (True, False), (True, True)}


def test_no_future_suffix_can_change_or_fail_an_earlier_row() -> None:
    rng = random.Random(20260902)
    changed = 0
    books: set[object] = set()
    for _ in range(25):
        rows = random_rows(rng)
        flow = [
            flow_event(
                row,
                lag_ns=rng.choice([0, 0, 7]),
                multiplier=None,
                market_type=MarketType.PERPETUAL,
            )
            for row in rows
        ]
        book = random_book(rng)
        original = panel(flow, book)
        books.update(row.features["l2_ready"] for row in original.rows)
        for cut_ns in CONTRACT.decision_times:
            prefix_flow = [event for event in flow if event.knowledge_time_ns < cut_ns]
            prefix_book = [event for event in book if event.knowledge_time_ns < cut_ns]
            # The new suffix starts exactly at the decision time.
            suffix_flow = [
                flow_event(row, lag_ns=9, multiplier=None, market_type=MarketType.PERPETUAL)
                for row in random_rows(rng, first_ns=cut_ns, order=1_000)
            ]
            suffix_book = random_book(rng, first_ns=cut_ns, order=1_000)
            far_future = [
                replace(
                    event,
                    event_id=f"conflict-{index}",
                    receive_time_ns=END_NS + index * 1_000,
                    channel_age_ms=1.0,
                    payload={**event.payload, "price": 1.0, "side": "sell"},
                )
                for index, event in enumerate(prefix_flow)
                if event.payload is not None
            ]
            malformed = observed(
                Channel.BOOK_SNAPSHOT,
                {"bids": "not a book", "asks": []},
                known_ns=END_NS,
                order=9_999,
                quality=QualityFlags(snapshot_complete=True),
            )
            variants = [
                panel(prefix_flow, prefix_book),
                panel(
                    [*prefix_flow, *suffix_flow, *far_future],
                    [*prefix_book, *suffix_book, malformed],
                ),
            ]
            closed = cut_ns // INTERVAL_NS
            for variant in variants:
                assert variant.rows[:closed] == original.rows[:closed]
                changed += variant.rows != original.rows
    assert changed > 0 and books == {True, False}
