from __future__ import annotations

import hashlib
import json
import math
from dataclasses import replace
from pathlib import Path

import pytest
from tests.oracles.causal_panel_oracle import TradeRow, flow_window_oracle, top_of_book_oracle

from neot.data.cache_identity import ArtifactFingerprint, CacheIntegrityError
from neot.data.canonical_events import build_event, gap_event
from neot.data.causal_panel import (
    FEATURE_WHITELIST,
    PANEL_SCHEMA_VERSION,
    CausalPanelError,
    PanelBundle,
    PanelContract,
    PanelRow,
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
    ContractError,
    MarketType,
    Provenance,
    QualityFlags,
    ReplayQuality,
    TimeBasis,
)


def provenance(index: int, family: str, symbol: str, multiplier: float | None = None) -> Provenance:
    return Provenance(
        source_id=family,
        revision="v1",
        remote_path=f"{symbol}/{family}.jsonl",
        sha256=("a" if family == "flow" else "b") * 64,
        raw_row_index=index,
        contract_multiplier=multiplier,
    )


def trade(
    symbol: str,
    *,
    index: int,
    timestamp_ns: int,
    side: str = "buy",
    price: float = 100,
    quantity: float = 1,
    extra: dict[str, object] | None = None,
    multiplier: float | None = None,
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
        provenance=provenance(index, "flow", symbol, multiplier),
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
    trades = (
        trade("BTCUSDT", index=1, timestamp_ns=2, quantity=2, multiplier=0.1),
        trade("BTCUSDT", index=2, timestamp_ns=3, side="sell", price=102, multiplier=0.1),
    )
    panel = build_causal_panel(contract(), {"BTCUSDT": streams(flow_events=trades)})
    first, second, third = panel.rows
    expected_flow = flow_window_oracle(
        [
            TradeRow(2, 1, trade_id="1", side="buy", price="100", quantity="2", sequence=1),
            TradeRow(3, 2, trade_id="2", side="sell", price="102", quantity="1", sequence=2),
        ],
        start_ns=0,
        end_ns=10,
        multiplier="0.1",
    )
    assert expected_flow["flow_total_notional"] == 30.2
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


def observed(event: CausalEvent, received_ns: int) -> CausalEvent:
    return replace(
        event,
        receive_time_ns=received_ns,
        channel_age_ms=(received_ns - event.exchange_event_time_ns) / 1_000_000,
        provenance=replace(event.provenance, time_basis=TimeBasis.OBSERVED_TIME),
    )


def build(
    *flow_events: CausalEvent, l2: tuple[CausalEvent, ...] = (), frozen: PanelContract | None = None
) -> PanelBundle:
    pair = streams(flow_events=flow_events, l2_events=l2)
    return build_causal_panel(frozen or contract(), {"BTCUSDT": pair})


def column(panel: PanelBundle, name: str) -> list[object]:
    return [row.features[name] for row in panel.rows]


def test_flow_masks_separate_coverage_and_contract_size_from_availability() -> None:
    rows = [trade("BTCUSDT", index=index, timestamp_ns=index * 5) for index in (0, 1, 2, 3, 5)]
    panel = build(*rows)
    assert column(panel, "flow_available") == [True, True, True]
    assert column(panel, "flow_ready") == [True, True, False]  # sequence 4 is not accounted for
    assert column(panel, "flow_notional_available") == [False] * 3
    assert column(panel, "flow_total_notional") == [None] * 3
    assert column(panel, "flow_vwap") == [100.0] * 3


def test_source_gap_masks_flow_instead_of_failing_the_panel() -> None:
    marker = gap_event(
        trade("BTCUSDT", index=3, timestamp_ns=12), source_order=3, reason="disconnect"
    )
    panel = build(
        trade("BTCUSDT", index=1, timestamp_ns=0),
        trade("BTCUSDT", index=2, timestamp_ns=11),
        marker,
        trade("BTCUSDT", index=4, timestamp_ns=22),
    )
    assert column(panel, "flow_available") == [True, False, True]
    assert column(panel, "flow_trade_count") == [1, None, 1]


def test_l2_sequence_verification_is_reported_not_assumed() -> None:
    unsequenced = replace(snapshot("BTCUSDT", index=1, timestamp_ns=1), source_sequence=None)
    panel = build(l2=(unsequenced,))
    assert panel.rows[0].features["l2_ready"] is True
    assert panel.rows[0].features["l2_sequence_verified"] is False
    verified = build(l2=(snapshot("BTCUSDT", index=1, timestamp_ns=1),))
    assert verified.rows[0].features["l2_sequence_verified"] is True


def test_event_exactly_at_a_decision_time_belongs_to_the_next_row() -> None:
    panel = build(
        trade("BTCUSDT", index=1, timestamp_ns=10),
        l2=(snapshot("BTCUSDT", index=1, timestamp_ns=10),),
    )
    assert column(panel, "flow_trade_count") == [None, 1, None]
    assert column(panel, "l2_ready") == [False, True, False]


def test_events_from_the_panel_end_onward_cannot_change_or_fail_a_row() -> None:
    known = trade("BTCUSDT", index=1, timestamp_ns=2)
    book = snapshot("BTCUSDT", index=1, timestamp_ns=1)
    baseline = build(known, l2=(book,))
    conflicting = trade("BTCUSDT", index=1, timestamp_ns=1_000, price=5)
    malformed = trade("BTCUSDT", index=7, timestamp_ns=30, side="unknown")
    broken_book = replace(
        snapshot("BTCUSDT", index=2, timestamp_ns=30), payload={"bids": "?", "asks": []}
    )
    assert build(known, conflicting, malformed, l2=(book, broken_book)).rows == baseline.rows
    # The same contradiction inside the range rejects the input and yields no panel at all.
    inside = replace(conflicting, exchange_event_time_ns=29)
    with pytest.raises(ContractError, match="conflicting duplicate"):
        build(known, inside, l2=(book,))


def test_the_market_and_clock_of_later_events_cannot_fail_the_panel() -> None:
    known = trade("BTCUSDT", index=1, timestamp_ns=2)
    book = snapshot("BTCUSDT", index=1, timestamp_ns=1)
    baseline = build(known, l2=(book,))
    later = trade("BTCUSDT", index=2, timestamp_ns=30)
    for other in (
        replace(later, exchange="other"),
        replace(later, market_type=MarketType.SPOT),
        observed(later, 31),
    ):
        assert build(known, other, l2=(book,)).rows == baseline.rows
    with pytest.raises(CausalPanelError, match="mix instruments"):
        build(known, replace(later, exchange="other", exchange_event_time_ns=29), l2=(book,))


def test_a_restarted_venue_sequence_does_not_fail_the_panel() -> None:
    reset = replace(
        trade("BTCUSDT", index=50, timestamp_ns=12),
        source_sequence=None,
        payload=None,
        channel_available=False,
        channel_ready=False,
        channel_age_ms=None,
        reset_required=True,
    )
    first = trade("BTCUSDT", index=1, timestamp_ns=2)
    again = replace(trade("BTCUSDT", index=51, timestamp_ns=20), source_sequence=1)
    panel = build(first, reset, again, l2=())
    assert column(panel, "flow_available") == [True, False, False]


def test_late_events_change_only_rows_after_they_became_known() -> None:
    frozen = replace(contract(), time_basis=TimeBasis.OBSERVED_TIME, l2_stale_after_ns=100)
    trades = [
        observed(trade("BTCUSDT", index=1, timestamp_ns=1), 2),
        observed(trade("BTCUSDT", index=2, timestamp_ns=8), 9),
    ]
    book = [
        observed(snapshot("BTCUSDT", index=1, timestamp_ns=1), 2),
        observed(
            delta(
                "BTCUSDT",
                index=2,
                timestamp_ns=8,
                previous=1,
                side="bid",
                price=99,
                quantity=4,
            ),
            9,
        ),
    ]
    late_trade = observed(trade("BTCUSDT", index=3, timestamp_ns=7), 28)
    late_book = observed(snapshot("BTCUSDT", index=3, timestamp_ns=7), 21)
    late_book = replace(late_book, source_sequence=None)
    before = build(*trades, l2=tuple(book), frozen=frozen)
    after = build(*trades, late_trade, l2=(*book, late_book), frozen=frozen)
    assert after.rows[:2] == before.rows[:2]
    assert column(before, "l2_ready") == [True, True, True]
    assert after.rows[2].features["flow_trade_count"] == 1
    assert after.rows[2].features["l2_ready"] is False


def test_streams_of_one_symbol_must_describe_one_instrument() -> None:
    flow = trade("BTCUSDT", index=1, timestamp_ns=2)
    book = snapshot("BTCUSDT", index=1, timestamp_ns=1)
    for other in (replace(book, exchange="other"), replace(book, market_type=MarketType.SPOT)):
        with pytest.raises(CausalPanelError, match="mix instruments"):
            build(flow, l2=(other,))


def test_stream_rejects_other_symbols_and_channels() -> None:
    other = trade("ETHUSDT", index=1, timestamp_ns=2)
    with pytest.raises(CausalPanelError, match="mixes symbols"):
        PanelStream.seal(family="flow", symbol="BTCUSDT", events=(other,))
    with pytest.raises(CausalPanelError, match="another modality"):
        PanelStream.seal(family="l2", symbol="ETHUSDT", events=(other,))


def test_time_basis_of_every_event_must_match_the_contract() -> None:
    late = observed(trade("BTCUSDT", index=1, timestamp_ns=2), 25)
    with pytest.raises(CausalPanelError, match="time basis"):
        build(late)
    with pytest.raises(CausalPanelError, match="time basis"):
        build(l2=(observed(snapshot("BTCUSDT", index=1, timestamp_ns=1), 25),))


def test_stream_hash_covers_events_but_not_their_input_order() -> None:
    rows = [trade("BTCUSDT", index=index, timestamp_ns=index) for index in range(1, 5)]
    forward = PanelStream.seal(family="flow", symbol="BTCUSDT", events=rows)
    reverse = PanelStream.seal(family="flow", symbol="BTCUSDT", events=rows[::-1])
    assert forward.sha256 == reverse.sha256
    assert build(*rows) == build(*rows[::-1])
    fewer = PanelStream.seal(family="flow", symbol="BTCUSDT", events=rows[:-1])
    assert forward.sha256 != fewer.sha256


@pytest.mark.parametrize("symbol", ["", "btcusdt", "BTC-USDT", "\u0411\u0422\u0426", "BTCUSDT\n"])
def test_contract_and_stream_use_the_event_symbol_rule(symbol: str) -> None:
    with pytest.raises(CausalPanelError, match="uppercase alphanumeric"):
        contract(symbols=(symbol,))
    with pytest.raises(CausalPanelError, match="uppercase alphanumeric"):
        PanelStream.seal(family="flow", symbol=symbol, events=())


@pytest.mark.parametrize("name", ["start_ns", "end_ns", "interval_ns", "l2_stale_after_ns"])
@pytest.mark.parametrize("value", [math.nan, 30.0, True])
def test_contract_times_must_be_integers(name: str, value: object) -> None:
    with pytest.raises(CausalPanelError, match=f"{name} must be an integer"):
        replace(contract(), **{name: value})


def test_unknown_or_missing_serialized_fields_fail_closed() -> None:
    panel = build_causal_panel(contract(), {"BTCUSDT": streams()})

    def serialized() -> dict[str, object]:
        return json.loads(json.dumps(panel.to_dict()))  # type: ignore[no-any-return]

    assert PanelBundle.from_mapping(serialized()) == panel
    parts = {
        "panel bundle": lambda value: value,
        "panel row": lambda value: value["rows"][0],
        "panel source hash": lambda value: value["source_hashes"][0],
    }
    for name, select in parts.items():
        for key in select(serialized()):
            value = serialized()
            del select(value)[key]
            with pytest.raises(CausalPanelError, match=f"{name} has missing or unknown fields"):
                PanelBundle.from_mapping(value)
        value = serialized()
        select(value)["future_return"] = 1
        with pytest.raises(CausalPanelError, match=f"{name} .*: future_return"):
            PanelBundle.from_mapping(value)


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        ({"flow_notional_available": True}, "exactly when its mask"),
        ({"flow_total_notional": 1.0}, "exactly when its mask"),
        ({"flow_vwap": None}, "complete whitelisted"),
        ({"flow_available": False, "flow_ready": True}, "ready while unavailable"),
        ({"flow_available": False, "flow_ready": False}, "must remain null"),
    ],
)
def test_row_masks_and_values_must_agree(changes: dict[str, object], message: str) -> None:
    row = build(trade("BTCUSDT", index=1, timestamp_ns=2)).rows[0]
    broken = PanelRow(
        schema_version=row.schema_version,
        dataset_role=row.dataset_role,
        symbol=row.symbol,
        decision_time_ns=row.decision_time_ns,
        features={**row.features, **changes},  # type: ignore[dict-item]
    )
    with pytest.raises(CausalPanelError, match=message):
        broken.validate()


def test_reading_parses_the_bytes_it_verified(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    panel = build_causal_panel(contract(), {"BTCUSDT": streams()})
    path = tmp_path / "panel.json"
    artifact = write_panel(path, panel, contract())
    opened: list[Path] = []
    original = Path.open

    def counting_open(self: Path, *args: object, **kwargs: object) -> object:
        opened.append(self)
        return original(self, *args, **kwargs)  # type: ignore[call-overload]

    monkeypatch.setattr(Path, "open", counting_open)
    read_panel(
        path,
        contract=contract(),
        expected_artifact=artifact,
        expected_source_hashes=panel.source_hashes,
    )
    assert opened == [path]


@pytest.mark.parametrize("content", [b"\xff\xfe", b"{", b"[]"])
def test_reading_rejects_missing_or_undecodable_panels(tmp_path: Path, content: bytes) -> None:
    path = tmp_path / "panel.json"
    path.write_bytes(content)
    expected = ArtifactFingerprint("panel.json", hashlib.sha256(content).hexdigest(), len(content))
    arguments = {"contract": contract(), "expected_source_hashes": ()}
    with pytest.raises(CausalPanelError, match=r"JSON|object"):
        read_panel(path, expected_artifact=expected, **arguments)  # type: ignore[arg-type]
    path.unlink()
    with pytest.raises(CacheIntegrityError, match="cannot read"):
        read_panel(path, expected_artifact=expected, **arguments)  # type: ignore[arg-type]
