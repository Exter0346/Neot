from __future__ import annotations

import datetime as dt
import json
from pathlib import Path

import pytest

from neot.data.semantic_coverage import (
    CoverageRecord,
    CoverageSnapshot,
    SemanticIdentity,
    canonical_symbol,
    infer_channel,
    infer_identity,
    infer_period,
    infer_symbol,
    load_coverage_jsonl,
    score_manifest,
    semantic_key,
    write_coverage_jsonl,
)

FIXED_TIME = dt.datetime(2026, 10, 1, 12, 0, tzinfo=dt.UTC)


def identity(**changes: str) -> SemanticIdentity:
    values = {
        "exchange": "binance",
        "market": "usdt_perpetual_futures",
        "symbol": "BTCUSDT",
        "period": "2026-09-01",
        "period_granularity": "day",
        "channel": "agg_trades",
        "depth": "na",
        "resolution": "event",
    }
    values.update(changes)
    return SemanticIdentity(**values)


def record(**changes: str) -> CoverageRecord:
    source_id = changes.pop("source_id", "binance_archive")
    revision = changes.pop("revision", "v1")
    path = changes.pop("remote_path", "BTCUSDT/aggTrades-2026-09-01.zip")
    return CoverageRecord(source_id, revision, path, identity(**changes))


def manifest(*files: dict[str, object], allow_overlap: bool = False) -> dict[str, object]:
    return {
        "sources": {
            "binance_archive": {
                "revision": "v2",
                "exchange": "binance",
                "market": "USDT perpetual futures",
                "allow_semantic_overlap": allow_overlap,
                "files": list(files),
            }
        }
    }


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (None, "*UNKNOWN*"),
        ("", "*UNKNOWN*"),
        ("btc-usdt", "BTCUSDT"),
        ("BTCUSDT-PERP", "BTCUSDT"),
        ("eth_usdt_perp", "ETHUSDT"),
        ("*MULTI*", "*MULTI*"),
    ],
)
def test_canonical_symbol(raw: str | None, expected: str) -> None:
    assert canonical_symbol(raw) == expected


def test_windows_and_posix_paths_infer_same_symbol() -> None:
    expected = ("BTCUSDT", "path")
    assert infer_symbol("binance_archive", "BTCUSDT/aggTrades-2026-09-01.zip") == expected
    assert infer_symbol("binance_archive", r"BTCUSDT\aggTrades-2026-09-01.zip") == expected


@pytest.mark.parametrize(
    ("path", "expected"),
    [
        ("trades-2026-09-01.zip", ("2026-09-01", "day")),
        ("trades-2026090112.zip", ("2026-09-01T12:00Z", "hour")),
        ("trades-20260901.zip", ("2026-09-01", "day")),
        ("trades-2026-09.zip", ("2026-09", "month")),
        ("trades-202609.zip", ("2026-09", "month")),
        ("trades-2026-99-99.zip", ("*RANGE*", "range")),
    ],
)
def test_infer_period_validates_calendar(path: str, expected: tuple[str, str]) -> None:
    assert infer_period(path) == expected


def test_infer_channel_distinguishes_depth_and_resolution() -> None:
    assert infer_channel("binance", "BTCUSDT/depth20-2026-09-01.zip", {}) == (
        "orderbook_snapshot",
        "20",
        "event",
    )
    assert infer_channel("candles", "BTCUSDT/BTCUSDT-1m-2026-09.csv", {}) == (
        "candles_ohlcv",
        "na",
        "1m",
    )


def test_identity_key_has_exact_seven_field_contract() -> None:
    expected = "binance|usdt_perpetual_futures|BTCUSDT|2026-09-01|agg_trades|na|event"
    assert identity().key == expected
    assert semantic_key(identity()) == expected
    assert semantic_key(identity().to_dict()) == expected


def test_identity_rejects_missing_required_field() -> None:
    payload = identity().to_dict()
    del payload["channel"]
    with pytest.raises(ValueError, match="channel"):
        semantic_key(payload)


def test_snapshot_tracks_independent_dimensions() -> None:
    snapshot = CoverageSnapshot.from_records([record()])
    assert identity().key in snapshot.semantic_keys
    assert ("binance", "BTCUSDT") in snapshot.exchange_symbols
    assert ("BTCUSDT", "agg_trades") in snapshot.symbol_channels
    assert ("BTCUSDT", "2026") in snapshot.symbol_years


def test_score_manifest_does_not_mutate_input() -> None:
    config = manifest({"path": "ETHUSDT/aggTrades-2026-09-02.zip"})
    before = json.dumps(config, sort_keys=True)
    score_manifest(config, [record()], created_at=FIXED_TIME)
    assert json.dumps(config, sort_keys=True) == before


def test_exact_existing_semantic_unit_is_rejected() -> None:
    config = manifest({"path": "BTCUSDT/aggTrades-2026-09-01-copy.zip"})
    result = score_manifest(config, [record()], created_at=FIXED_TIME)
    assert result.report["accepted_files"] == 0
    assert result.decisions[0].reasons == ("exact_semantic_coverage_already_present",)


def test_exact_existing_artifact_is_rejected_even_when_overlap_allowed() -> None:
    config = manifest({"path": "BTCUSDT/aggTrades-2026-09-01.zip"}, allow_overlap=True)
    result = score_manifest(config, [record(revision="v2")], created_at=FIXED_TIME)
    assert result.report["accepted_files"] == 0
    assert result.decisions[0].reasons == ("exact_source_revision_path_already_present",)


def test_batch_duplicate_resolution_is_deterministic() -> None:
    first = {"path": "ETHUSDT/aggTrades-2026-09-02-z.zip"}
    second = {"path": "ETHUSDT/aggTrades-2026-09-02-a.zip"}
    result_a = score_manifest(manifest(first, second), [record()], created_at=FIXED_TIME)
    result_b = score_manifest(manifest(second, first), [record()], created_at=FIXED_TIME)
    paths_a = [item["path"] for item in result_a.manifest["sources"]["binance_archive"]["files"]]
    paths_b = [item["path"] for item in result_b.manifest["sources"]["binance_archive"]["files"]]
    assert paths_a == paths_b == ["ETHUSDT/aggTrades-2026-09-02-a.zip"]


def test_explicit_semantic_overlap_is_retained() -> None:
    config = manifest(
        {"path": "ETHUSDT/aggTrades-2026-09-02-a.zip"},
        {"path": "ETHUSDT/aggTrades-2026-09-02-b.zip"},
        allow_overlap=True,
    )
    result = score_manifest(config, [record()], created_at=FIXED_TIME)
    assert result.report["accepted_files"] == 2


def test_cross_exchange_unit_is_not_a_semantic_duplicate() -> None:
    config = {
        "sources": {
            "okx_archive": {
                "revision": "v1",
                "exchange": "okx",
                "market": "USDT perpetual futures",
                "files": [{"path": "BTCUSDT/aggTrades-2026-09-01.zip"}],
            }
        }
    }
    result = score_manifest(config, [record()], created_at=FIXED_TIME)
    assert result.report["accepted_files"] == 1
    assert result.decisions[0].candidate.identity.exchange == "okx"


def test_depth_is_part_of_semantic_identity() -> None:
    existing = record(channel="orderbook_snapshot", depth="20")
    config = manifest(
        {
            "path": "BTCUSDT/orderbookLv50-2026-09-01.zip",
            "semantic": identity(channel="orderbook_snapshot", depth="50").to_dict(),
        }
    )
    result = score_manifest(config, [existing], created_at=FIXED_TIME)
    assert result.report["accepted_files"] == 1


def test_declared_non_key_semantic_fields_survive_selection() -> None:
    declared = identity(symbol="ETHUSDT", period="2026-09-02").to_dict()
    declared["dataset_role"] = "candidate"
    result = score_manifest(
        manifest({"path": "custom.bin", "semantic": declared}),
        [record()],
        created_at=FIXED_TIME,
    )
    selected = result.manifest["sources"]["binance_archive"]["files"][0]
    assert selected["semantic"]["dataset_role"] == "candidate"


def test_timezone_naive_created_at_is_rejected() -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        score_manifest(manifest(), [], created_at=dt.datetime(2026, 10, 1))


def test_jsonl_round_trip_is_deterministic(tmp_path: Path) -> None:
    rows = [record(symbol="ETHUSDT"), record()]
    path = tmp_path / "coverage.jsonl"
    write_coverage_jsonl(path, rows)
    first_bytes = path.read_bytes()
    loaded = load_coverage_jsonl(path)
    write_coverage_jsonl(path, reversed(loaded))
    assert path.read_bytes() == first_bytes
    assert [row.identity.symbol for row in loaded] == ["BTCUSDT", "ETHUSDT"]


def test_invalid_jsonl_row_has_line_number(tmp_path: Path) -> None:
    path = tmp_path / "coverage.jsonl"
    path.write_text('{"source_id":"x"}\n', encoding="utf-8")
    with pytest.raises(ValueError, match="row 1"):
        load_coverage_jsonl(path)


def test_infer_identity_is_metadata_only() -> None:
    result = infer_identity(
        "binance_archive",
        {"exchange": "binance", "market": "USDT perpetual futures"},
        "BTCUSDT/aggTrades-2026-09-01.zip",
    )
    assert result == identity()
