from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

from neot.data.canonical_events import build_event
from neot.data.causal_panel import PanelContract, PanelStream, SymbolStreams, build_causal_panel
from neot.data.contracts import (
    Channel,
    MarketType,
    Provenance,
    QualityFlags,
    ReplayQuality,
)


def _streams(symbol: str, offset: int) -> SymbolStreams:
    trade = build_event(
        exchange="synthetic",
        market_type=MarketType.PERPETUAL,
        canonical_symbol=symbol,
        exchange_symbol=symbol,
        exchange_event_time_ns=offset + 1,
        source_order=1,
        source_sequence=1,
        channel=Channel.TRADE,
        provenance=Provenance("flow", "v1", f"{symbol}/flow", "a" * 64, 0),
        payload={"trade_id": "1", "side": "buy", "price": 100, "quantity": 1},
    )
    book = build_event(
        exchange="synthetic",
        market_type=MarketType.PERPETUAL,
        canonical_symbol=symbol,
        exchange_symbol=symbol,
        exchange_event_time_ns=offset + 1,
        source_order=1,
        source_sequence=1,
        channel=Channel.BOOK_SNAPSHOT,
        provenance=Provenance("l2", "v1", f"{symbol}/l2", "b" * 64, 0),
        payload={"bids": [[99, 2]], "asks": [[101, 2]]},
        quality=QualityFlags(snapshot_complete=True, replay_quality=ReplayQuality.PASS),
    )
    return SymbolStreams(
        flow=PanelStream.seal(family="flow", symbol=symbol, events=(trade,)),
        l2=PanelStream.seal(family="l2", symbol=symbol, events=(book,)),
    )


def test_miniature_one_day_panel_has_complete_fixed_population() -> None:
    hour = 3_600_000_000_000
    contract = PanelContract(
        dataset_role="synthetic_one_day",
        expected_symbols=("BTCUSDT", "ETHUSDT"),
        start_ns=0,
        end_ns=24 * hour,
        interval_ns=hour,
        l2_stale_after_ns=2 * hour,
    )
    panel = build_causal_panel(
        contract,
        {"BTCUSDT": _streams("BTCUSDT", 0), "ETHUSDT": _streams("ETHUSDT", 0)},
    )
    assert len(panel.rows) == 48
    assert len({row.key for row in panel.rows}) == 48
    assert {row.symbol for row in panel.rows} == {"BTCUSDT", "ETHUSDT"}


def test_fresh_process_reconstruction_is_deterministic() -> None:
    root = Path(__file__).resolve().parents[2]
    environment = os.environ.copy()
    environment["PYTHONPATH"] = str(root / "src")
    command = [sys.executable, str(root / "examples" / "build_synthetic_causal_panel.py")]
    first = subprocess.run(
        command,
        cwd=root,
        env=environment,
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    second = subprocess.run(
        command,
        cwd=root,
        env=environment,
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    assert first == second
