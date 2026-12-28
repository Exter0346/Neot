from __future__ import annotations

import datetime as dt
import json
from pathlib import Path

from neot.data.semantic_coverage import load_coverage_jsonl, score_manifest


def test_synthetic_fixture_to_filtered_manifest() -> None:
    fixture = Path(__file__).parents[1] / "fixtures" / "synthetic" / "semantic_coverage.jsonl"
    existing = load_coverage_jsonl(fixture)
    manifest = {
        "sources": {
            "binance_new": {
                "revision": "2026-10-01",
                "exchange": "binance",
                "market": "USDT perpetual futures",
                "files": [
                    {"path": "BTCUSDT/aggTrades-2026-09-01-copy.zip"},
                    {"path": "SOLUSDT/aggTrades-2026-09-02.zip"},
                    {"path": "SOLUSDT/aggTrades-2026-09-02-duplicate.zip"},
                    {"path": "SOLUSDT/aggTrades-2026-09-02-13.zip"},
                    {"path": "SOLUSDT/aggTrades-2026-09-02_001.zip"},
                ],
            },
            "okx_new": {
                "revision": "2026-10-01",
                "exchange": "okx",
                "market": "USDT perpetual futures",
                "files": [{"path": "BTCUSDT/aggTrades-2026-09-01.zip"}],
            },
        }
    }
    result = score_manifest(
        manifest,
        existing,
        created_at=dt.datetime(2026, 10, 1, tzinfo=dt.UTC),
    )
    encoded = json.dumps(result.manifest, sort_keys=True)
    assert result.report["accepted_files"] == 4
    assert result.report["rejected_exact_semantic_duplicates"] == 2
    assert "SOLUSDT/aggTrades-2026-09-02-duplicate.zip" in encoded
    assert "SOLUSDT/aggTrades-2026-09-02.zip" not in encoded
    assert "SOLUSDT/aggTrades-2026-09-02-13.zip" in encoded
    assert "SOLUSDT/aggTrades-2026-09-02_001.zip" in encoded
    assert '"okx_new"' in encoded
