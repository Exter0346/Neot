from __future__ import annotations

import json
from dataclasses import replace
from pathlib import Path

import pytest
from tests.oracles.causal_panel_oracle import flow_oracle, top_of_book_oracle

from neot.data.cache_identity import CacheIntegrityError
from neot.data.canonical_events import build_event
from neot.data.causal_panel import (
    FEATURE_WHITELIST,
    PANEL_SCHEMA_VERSION,
    CausalPanelError,
    PanelContract,
    PanelSourceHashes,
    PanelStream,
    SymbolStreams,
    build_causal_panel,
    read_panel,
    validate_panel,
    write_panel,
)
from neot.data.contracts import (
    CausalEvent,
    Channel,
    MarketType,
    Provenance,
    QualityFlags,
    ReplayQuality,
)


def provenance(index: int, family: str, symbol: str) -> Provenance:
    return Provenance(
        source_id=family,
        revision="v1",
        remote_path=f"{symbol}/{family}.jsonl",
        sha256=("a" if family == "flow" else "b") * 64,
        raw_row_index=index,
    )


def trade(
    symbol: str,
    *,
    index: int,
    timestamp_ns: int,
    side: str,
    price: float,
    quantity: float,
    extra: dict[str, object] | None = None,
) -> CausalEvent:
    payload: dict[str, object] = {
        "trade_id": f"{symbol}-{index}",
        "side": side,
        "price": price,
        "quantity": quantity,
    }
    payload.update(extra or {})
    return build_event(
        exchange="test",
        market_type=MarketType.PERPETUAL,
        canonical_symbol=symbol,
        exchange_symbol=symbol,
        exchange_event_time_ns=timestamp_ns,
        source_order=index,
        source_sequence=index,
        channel=Channel.TRADE,
        provenance=provenance(index, "flow", symbol),
        payload=payload,  # type: ignore[arg-type]
    )


def snapshot(
    symbol: str,
    *,
    index: int,
    timestamp_ns: int,
    bid: float = 100.0,
    ask: float = 101.0,
    bid_quantity: float = 2.0,
    ask_quantity: float = 3.0,
    extra: dict[str, object] | None = None,
) -> CausalEvent:
    payload: dict[str, object] = {
        "bids": [[bid, bid_quantity]],
        "asks": [[ask, ask_quantity]],
    }
    payload.update(extra or {})
    return build_event(
        exchange="test",
        market_type=MarketType.PERPETUAL,
        canonical_symbol=symbol,
        exchange_symbol=symbol,
        exchange_event_time_ns=timestamp_ns,
        source_order=index,
        source_sequence=index,
        channel=Channel.BOOK_SNAPSHOT,
        provenance=provenance(index, "l2", symbol),
        payload=payload,  # type: ignore[arg-type]
        quality=QualityFlags(snapshot_complete=True, replay_quality=ReplayQuality.PASS),
    )


def delta(
    symbol: str,
    *,
    index: int,
    timestamp_ns: int,
    previous: int,
    side: str,
    price: float,
    quantity: float,
) -> CausalEvent:
    return build_event(
        exchange="test",
        market_type=MarketType.PERPETUAL,
        canonical_symbol=symbol,
        exchange_symbol=symbol,
        exchange_event_time_ns=timestamp_ns,
        source_order=index,
        source_sequence=index,
        previous_source_sequence=previous,
        channel=Channel.BOOK_DELTA,
        provenance=provenance(index, "l2", symbol),
        payload={"side": side, "price": price, "quantity": quantity},
    )


def contract(*, symbols: tuple[str, ...] = ("BTCUSDT",)) -> PanelContract:
    return PanelContract(
        dataset_role="training_features",
        expected_symbols=symbols,
        start_ns=0,
        end_ns=30,
        interval_ns=10,
        l2_stale_after_ns=12,
    )


def streams(
    symbol: str = "BTCUSDT",
    *,
    flow_events: tuple[CausalEvent, ...] | None = None,
    l2_events: tuple[CausalEvent, ...] | None = None,
) -> SymbolStreams:
    if flow_events is None:
        flow_events = (
            trade(symbol, index=1, timestamp_ns=2, side="buy", price=100, quantity=2),
            trade(symbol, index=2, timestamp_ns=3, side="sell", price=102, quantity=1),
        )
    if l2_events is None:
        l2_events = (
            snapshot(symbol, index=10, timestamp_ns=1),
            delta(
                symbol,
                index=11,
                timestamp_ns=15,
                previous=10,
                side="bid",
                price=100,
                quantity=5,
            ),
        )
    return SymbolStreams(
        flow=PanelStream.seal(family="flow", symbol=symbol, events=flow_events),
        l2=PanelStream.seal(family="l2", symbol=symbol, events=l2_events),
    )


def test_panel_matches_independent_oracle_and_keeps_missing_as_null() -> None:
    panel = build_causal_panel(contract(), {"BTCUSDT": streams()})
    first, second, third = panel.rows
    expected_flow = flow_oracle([("buy", 100, 2), ("sell", 102, 1)])
    expected_book = top_of_book_oracle(
        decision_time_ns=10,
        event_time_ns=1,
        best_bid=100,
        best_ask=101,
        bid_quantity=2,
        ask_quantity=3,
    )
    assert {name: first.features[name] for name in expected_flow} == expected_flow
    assert {name: first.features[name] for name in expected_book} == pytest.approx(expected_book)
    assert tuple(first.features) == FEATURE_WHITELIST
    assert second.features["flow_available"] is False
    assert second.features["flow_trade_count"] is None
    assert second.features["l2_top_bid_quantity"] == 5
    assert third.features["l2_available"] is False
    assert third.features["l2_best_bid"] is None


def test_population_is_independent_of_labels_and_horizon() -> None:
    poisoned_flow = (
        trade(
            "BTCUSDT",
            index=1,
            timestamp_ns=2,
            side="buy",
            price=100,
            quantity=2,
            extra={"target": 999, "future_return": -123},
        ),
        trade("BTCUSDT", index=2, timestamp_ns=3, side="sell", price=102, quantity=1),
    )
    poisoned_l2 = (
        snapshot(
            "BTCUSDT",
            index=10,
            timestamp_ns=1,
            extra={"label": "LONG", "horizon": 900},
        ),
    )
    clean = build_causal_panel(contract(), {"BTCUSDT": streams(l2_events=poisoned_l2)})
    poisoned = build_causal_panel(
        contract(),
        {"BTCUSDT": streams(flow_events=poisoned_flow, l2_events=poisoned_l2)},
    )
    assert poisoned.rows == clean.rows
    assert len(poisoned.rows) == contract().expected_row_count
    assert all(
        "target" not in row.features and "horizon" not in row.features for row in poisoned.rows
    )


@pytest.mark.parametrize("family", ["flow", "l2", "both"])
def test_future_suffix_perturbation_does_not_change_prefix(family: str) -> None:
    base = streams()
    flow_events = list(base.flow.events)
    l2_events = list(base.l2.events)
    if family in {"flow", "both"}:
        flow_events.append(
            trade("BTCUSDT", index=3, timestamp_ns=25, side="buy", price=130, quantity=4)
        )
    if family in {"l2", "both"}:
        l2_events.append(
            delta(
                "BTCUSDT",
                index=12,
                timestamp_ns=25,
                previous=11,
                side="ask",
                price=101,
                quantity=9,
            )
        )
    changed = streams(flow_events=tuple(flow_events), l2_events=tuple(l2_events))
    before = build_causal_panel(contract(), {"BTCUSDT": base})
    after = build_causal_panel(contract(), {"BTCUSDT": changed})
    assert before.rows[:2] == after.rows[:2]
    assert before.rows[-1] != after.rows[-1]


def test_stream_content_hash_detects_same_row_count_mutation() -> None:
    original = streams().flow
    changed_event = trade("BTCUSDT", index=1, timestamp_ns=2, side="buy", price=999, quantity=2)
    corrupt = replace(original, events=(changed_event, original.events[1]))
    with pytest.raises(CausalPanelError, match="content hash mismatch"):
        corrupt.validate()


def test_incomplete_roster_and_duplicate_panel_key_fail_closed() -> None:
    two_symbol_contract = contract(symbols=("BTCUSDT", "ETHUSDT"))
    with pytest.raises(CausalPanelError, match="complete expected symbol roster"):
        build_causal_panel(two_symbol_contract, {"BTCUSDT": streams()})
    panel = build_causal_panel(contract(), {"BTCUSDT": streams()})
    corrupt = replace(panel, rows=(*panel.rows[:-1], panel.rows[0]))
    with pytest.raises(CausalPanelError, match="duplicate panel row key"):
        validate_panel(corrupt, contract())


def test_wrong_role_schema_contract_and_source_hash_fail_closed() -> None:
    frozen_contract = contract()
    panel = build_causal_panel(frozen_contract, {"BTCUSDT": streams()})
    with pytest.raises(CausalPanelError, match="wrong dataset_role"):
        validate_panel(replace(panel, dataset_role="labels"), frozen_contract)
    with pytest.raises(CausalPanelError, match="wrong schema_version"):
        validate_panel(replace(panel, schema_version="bad"), frozen_contract)
    with pytest.raises(CausalPanelError, match="contract hash mismatch"):
        validate_panel(replace(panel, contract_sha256="0" * 64), frozen_contract)
    expected = panel.source_hashes
    wrong = (PanelSourceHashes("BTCUSDT", "0" * 64, expected[0].l2_sha256),)
    with pytest.raises(CausalPanelError, match="source hash manifest mismatch"):
        validate_panel(panel, frozen_contract, expected_source_hashes=wrong)


def test_feature_whitelist_and_nan_fail_closed() -> None:
    frozen_contract = contract()
    panel = build_causal_panel(frozen_contract, {"BTCUSDT": streams()})
    missing = dict(panel.rows[0].features)
    missing.pop("flow_vwap")
    with pytest.raises(CausalPanelError, match="whitelist"):
        replace(panel.rows[0], features=missing).validate()
    non_finite = dict(panel.rows[0].features)
    non_finite["flow_vwap"] = float("nan")
    with pytest.raises(CausalPanelError, match="non-finite"):
        replace(panel.rows[0], features=non_finite).validate()


def test_persistence_detects_same_row_count_file_corruption(tmp_path: Path) -> None:
    frozen_contract = contract()
    panel = build_causal_panel(frozen_contract, {"BTCUSDT": streams()})
    path = tmp_path / "panel.json"
    artifact = write_panel(path, panel, frozen_contract)
    corrupted = json.loads(path.read_text(encoding="utf-8"))
    corrupted["rows"][0]["features"]["flow_vwap"] = 100.5
    with path.open("w", encoding="utf-8", newline="\n") as stream:
        stream.write(
            json.dumps(corrupted, ensure_ascii=False, allow_nan=False, indent=2, sort_keys=True)
        )
        stream.write("\n")
    with pytest.raises(CacheIntegrityError, match="fingerprint mismatch"):
        read_panel(
            path,
            contract=frozen_contract,
            expected_artifact=artifact,
            expected_source_hashes=panel.source_hashes,
        )


def test_serialized_round_trip_is_exact(tmp_path: Path) -> None:
    frozen_contract = contract()
    panel = build_causal_panel(frozen_contract, {"BTCUSDT": streams()})
    path = tmp_path / "panel.json"
    artifact = write_panel(path, panel, frozen_contract)
    loaded = read_panel(
        path,
        contract=frozen_contract,
        expected_artifact=artifact,
        expected_source_hashes=panel.source_hashes,
    )
    assert loaded == panel
    assert loaded.digest == panel.digest
    assert loaded.schema_version == PANEL_SCHEMA_VERSION


def test_empty_but_explicit_streams_preserve_population_without_zero_fill() -> None:
    symbol = "BTCUSDT"
    empty = SymbolStreams(
        flow=PanelStream.seal(family="flow", symbol=symbol, events=()),
        l2=PanelStream.seal(family="l2", symbol=symbol, events=()),
    )
    panel = build_causal_panel(contract(), {symbol: empty})
    assert len(panel.rows) == 3
    for row in panel.rows:
        assert row.features["flow_available"] is False
        assert row.features["l2_available"] is False
        assert row.features["flow_trade_count"] is None
        assert row.features["l2_mid_price"] is None
