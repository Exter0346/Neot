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
        ("trades-2026-09-01.7z", ("2026-09-01", "day")),
        ("2026-09/trades-2026-09-01.zip", ("2026-09-01", "day")),
        ("2026/09/01.csv", ("2026-09-01", "day")),
        ("2026/trades-2026-09-01-1m.csv", ("2026-09-01", "day")),
        ("trades-20260901T1200.csv", ("2026-09-01T12:00Z", "minute")),
        ("trades-2026-09-01T0930Z.csv", ("2026-09-01T09:30Z", "minute")),
    ],
)
def test_infer_period_validates_calendar(path: str, expected: tuple[str, str]) -> None:
    assert infer_period(path) == expected


@pytest.mark.parametrize(
    "path",
    [
        "aggTrades-2026-09-01-13.zip",
        "aggTrades-2026-09-01_13.zip",
        "aggTrades-20260901T13.zip",
        "2026-09-01/13.csv.gz",
        "2026/09/01/13.csv",
        "date=2026-09-01/hour=13/data.parquet",
    ],
)
def test_infer_period_reads_an_hour_after_the_day(path: str) -> None:
    assert infer_period(path) == ("2026-09-01T13:00Z", "hour")


@pytest.mark.parametrize(
    ("path", "expected"),
    [
        ("aggTrades-2026-09-01_2026-09-30.zip", "2026-09-01/2026-09-30"),
        ("aggTrades-2026-09-01-2026-09-30.zip", "2026-09-01/2026-09-30"),
        ("aggTrades-20260901-20260930.zip", "2026-09-01/2026-09-30"),
        ("aggTrades-2026-01-2026-03.zip", "2026-01/2026-03"),
    ],
)
def test_infer_period_keeps_both_ends_of_a_range(path: str, expected: str) -> None:
    assert infer_period(path) == (expected, "range")


@pytest.mark.parametrize(
    "path",
    [
        "aggTrades.zip",
        "aggTrades-part1.zip",
        "aggTrades-2026-09-01-part2.zip",
        "aggTrades-2026-09-01-2of3.zip",
        "20260901_001.zip",
        "aggTrades-2026-09-01.zip.001",
        "aggTrades-2026-09-01-24.zip",
        "aggTrades-2026-09-01T13-30.zip",
        "aggTrades-2026-09-01T2460.zip",
        "aggTrades-2026-09-01T130000.zip",
        "aggTrades-20260901T0000_20260901T1200.zip",
        "aggTrades-2026-09_01.zip",
        "aggTrades-2026-09-30_2026-09-01.zip",
        "aggTrades-2026-09-01_2026-09-02_2026-09-03.zip",
        "2026-08/aggTrades-2026-09-01.zip",
        "1756684800000.csv",
    ],
)
def test_period_that_is_not_fully_understood_stays_unknown(path: str) -> None:
    assert infer_period(path) == ("*RANGE*", "range")


@pytest.mark.parametrize(
    ("path", "symbol", "market"),
    [
        (
            "futures/um/daily/aggTrades/BTCUSDT/BTCUSDT-aggTrades-{day}.zip",
            "BTCUSDT",
            "usdt_perpetual",
        ),
        (
            "data/futures/um/daily/aggTrades/BTCUSDT_260925/BTCUSDT_260925-aggTrades-{day}.zip",
            "BTCUSDT260925",
            "usdt_dated",
        ),
        (
            "data/futures/cm/daily/trades/BTCUSD_PERP/BTCUSD_PERP-trades-{day}.zip",
            "BTCUSD",
            "coin_perpetual",
        ),
        (
            "data/futures/cm/daily/trades/BTCUSD_260925/BTCUSD_260925-trades-{day}.zip",
            "BTCUSD260925",
            "coin_dated",
        ),
        ("futures/trades/BTCUSDT-25SEP26/{day}.csv.gz", "BTCUSDT260925", "usdt_dated"),
        ("futures/trades/BTC-USDT-5sep26/{day}.csv.gz", "BTCUSDT260905", "usdt_dated"),
        ("BTCUSD_PERP-aggTrades-{day}.zip", "BTCUSD", "coin_perpetual"),
    ],
)
def test_futures_layouts_name_symbol_margin_and_delivery(
    path: str, symbol: str, market: str
) -> None:
    result = infer_identity("archive", {"exchange": "binance"}, path.format(day="2026-09-01"))
    assert result.symbol == symbol
    assert result.market == f"{market}_futures"
    assert (result.period, result.period_granularity) == ("2026-09-01", "day")


def test_spot_layout_names_a_pair_without_a_dollar_quote() -> None:
    result = infer_identity(
        "archive",
        {"exchange": "binance"},
        "data/spot/monthly/klines/ETHBTC/1mo/ETHBTC-1mo-2026-09.zip",
    )
    assert result.key == "binance|spot|ETHBTC|2026-09|candles_ohlcv|na|1M"


@pytest.mark.parametrize(
    ("path", "expected"),
    [
        ("ETHBTC/trades-2026-09-01.zip", "ETHBTC"),
        ("aggTrades/BTC-USDT/2026-09-01.zip", "BTCUSDT"),
        ("BTC-USDT-260925/trades-2026-09-01.zip", "BTCUSDT260925"),
        ("trades/BTCUSDT-202609.zip", "BTCUSDT"),  # a month, not a delivery date
        ("BINANCE/trades-ETHBTC-2026-09-01.csv", "*UNKNOWN*"),
        ("BTCUSDT/ETHUSDT-2026-09-01.zip", "*UNKNOWN*"),
        ("BTCUSDT/BTCUSDT_260925-2026-09-01.zip", "*UNKNOWN*"),
        ("BTCUSDT-31SEP26/trades-2026-09-01.zip", "BTCUSDT"),  # no such day
        ("futures/trades-2026-09-01.zip", "*UNKNOWN*"),
    ],
)
def test_symbol_is_read_only_when_the_path_names_exactly_one(path: str, expected: str) -> None:
    assert infer_symbol("archive", path)[0] == expected


@pytest.mark.parametrize(
    ("declared", "expected"),
    [
        ("COIN-M perpetual futures", "coin_perpetual_futures"),
        ("inverse perpetual", "coin_perpetual_futures"),
        ("USDT perpetual futures", "usdt_perpetual_futures"),
        ("futures", "perpetual_futures"),
        ("Spot", "spot"),
    ],
)
def test_declared_market_is_normalized(declared: str, expected: str) -> None:
    assert infer_identity("archive", {"market": declared}, "x").market == expected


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


@pytest.mark.parametrize(
    ("path", "resolution"),
    [
        ("BTCUSDT/BTCUSDT-1M-2026-09.csv", "1M"),
        ("BTCUSDT/BTCUSDT-1mo-2026-09.csv", "1M"),
        ("BTCUSDT/BTCUSDT-1H-2026-09.csv", "1h"),
        ("BTCUSDT/1w/2026-09.csv", "1w"),
        ("BTCUSDT/markPriceKlines/1m/2026-09-01.csv", "1m"),
        ("BTCUSDT/markPriceKlines/2026-09-01.csv", "unknown"),
        ("BTCUSDT/1m/BTCUSDT-1h-2026-09-01.csv", "unknown"),
        ("BTCUSDT/trades-2026-09-01.csv", "event"),
    ],
)
def test_resolution_keeps_months_apart_from_minutes(path: str, resolution: str) -> None:
    assert infer_channel("archive", path, {})[2] == resolution


def test_interval_that_an_analytics_path_does_not_name_is_unknown() -> None:
    source = "kraken_futures_analytics"
    assert infer_channel(source, "PF_XBTUSD/funding/2026-09.json", {})[2] == "unknown"
    assert infer_channel(source, "PF_XBTUSD/funding/15m/2026-09.json", {})[2] == "15m"


@pytest.mark.parametrize("path", ["BTCUSDT/depth/x.csv", "snapshots/BTCUSDT/x.csv"])
def test_book_depth_that_is_not_named_is_unknown(path: str) -> None:
    assert infer_channel("archive", path, {})[1] == "unknown"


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
    first = {"path": "ETHUSDT/aggTrades-2026-09-02.zip"}
    second = {"path": "ETHUSDT/aggTrades-2026-09-02-copy.zip"}
    result_a = score_manifest(manifest(first, second), [record()], created_at=FIXED_TIME)
    result_b = score_manifest(manifest(second, first), [record()], created_at=FIXED_TIME)
    paths_a = [item["path"] for item in result_a.manifest["sources"]["binance_archive"]["files"]]
    paths_b = [item["path"] for item in result_b.manifest["sources"]["binance_archive"]["files"]]
    assert paths_a == paths_b == ["ETHUSDT/aggTrades-2026-09-02-copy.zip"]


@pytest.mark.parametrize(
    "paths",
    [
        ("BTCUSDT/aggTrades-2026-09-02-13.zip", "BTCUSDT/aggTrades-2026-09-02-14.zip"),
        ("BTCUSDT/trades/2026-09-02/13.csv.gz", "BTCUSDT/trades/2026-09-02/14.csv.gz"),
        ("BTCUSDT/aggTrades-2026-09-02.zip", "BTCUSDT/aggTrades-2026-09-02_2026-09-30.zip"),
        ("BTCUSDT/aggTrades-part1.zip", "BTCUSDT/aggTrades-part2.zip"),
        ("BTCUSDT/aggTrades-2026-09-02_001.zip", "BTCUSDT/aggTrades-2026-09-02_002.zip"),
        ("BTCUSDT/foo-2026-09-02.bin", "BTCUSDT/bar-2026-09-02.bin"),
        ("BTCUSDT/BTCUSDT-1m-2026-09.zip", "BTCUSDT/BTCUSDT-1M-2026-09.zip"),
        ("snapshots/top5/BTCUSDT-2026-09-02.csv", "snapshots/top20/BTCUSDT-2026-09-02.csv"),
        ("BTCUSDT/trades-20260901T0000.csv", "BTCUSDT/trades-20260901T1200.csv"),
        ("BTCUSDT-25SEP26/trades/2026-09-01.gz", "BTCUSDT/trades/2026-09-01.gz"),
        ("BTCUSDT-25SEP26/trades/2026-09-01.gz", "BTCUSDT-25DEC26/trades/2026-09-01.gz"),
        *(
            (
                f"futures/{margin}/daily/aggTrades/{first}/{first}-aggTrades-2026-09-02.zip",
                f"futures/{margin}/daily/aggTrades/{second}/{second}-aggTrades-2026-09-02.zip",
            )
            for margin, first, second in (
                ("um", "BTCUSDT", "ETHUSDT"),
                ("um", "BTCUSDT", "BTCUSDT_260925"),
                ("cm", "BTCUSD_PERP", "BTCUSD_260925"),
            )
        ),
    ],
)
def test_distinct_files_are_never_dropped_as_duplicates(paths: tuple[str, str]) -> None:
    config = manifest(*({"path": path} for path in paths))
    batch = score_manifest(config, [], created_at=FIXED_TIME)
    assert batch.report["accepted_files"] == 2
    assert batch.report["rejected_exact_semantic_duplicates"] == 0

    # The same holds when the first file is already covered.
    first, second = (decision.candidate for decision in batch.decisions)
    covered = CoverageRecord("older_archive", "v1", first.path, first.identity)
    result = score_manifest(config, [covered], created_at=FIXED_TIME)
    accepted = {item.candidate.path for item in result.decisions if item.accepted}
    assert second.path in accepted
    assert (first.path in accepted) is not first.identity.resolved


@pytest.mark.parametrize(
    "paths",
    [
        ("BTCUSDT/trades-2026-09-01-H1.csv", "BTCUSDT/trades-2026-09-01-H2.csv"),
        ("BTCUSDT/trades-20260901T00.csv", "BTCUSDT/trades-20260901T0000.csv"),
        ("BTCUSDT/blockTrades-2026-09-01.csv", "BTCUSDT/trades-2026-09-01.csv"),
        ("BTCUSDT/rpi_trades-2026-09-01.csv", "BTCUSDT/trades-2026-09-01.csv"),
        ("BTCUSDT/trades_2026-09-01_buy.csv", "BTCUSDT/trades_2026-09-01_sell.csv"),
        ("BTCUSDT/trades_2026-09-01_v1.csv", "BTCUSDT/trades_2026-09-01_v2.csv"),
        ("BTCUSDT/2026-09-01/am/trades.csv", "BTCUSDT/2026-09-01/pm/trades.csv"),
        ("BTCUSDT/trades/2026-09-01/0a1b.parquet", "BTCUSDT/trades/2026-09-01/9f2c.parquet"),
        ("BTCUSDT/trades/2026-09-01/a/b.parquet", "BTCUSDT/trades/2026-09-01/b/a.parquet"),
        ("BTCUSDT/trades/2026-09-01/aB.parquet", "BTCUSDT/trades/2026-09-01/Ab.parquet"),
        ("raw/BTCUSDT/trades-2026-09-01.csv", "filtered/BTCUSDT/trades-2026-09-01.csv"),
        ("spot/BTCUSDT/trades-2026-09-01.csv", "futures/BTCUSDT/trades-2026-09-01.csv"),
        ("bybit/BTCUSDT/trades-2026-09-01.csv", "binance/BTCUSDT/trades-2026-09-01.csv"),
        ("BTCUSDT/funding/2026-09.csv", "BTCUSDT/funding/predicted-2026-09.csv"),
        ("BTCUSDT/monthly/trades-2026-09-01.csv", "BTCUSDT/daily/trades-2026-09-01.csv"),
    ],
)
def test_words_that_the_key_does_not_record_require_an_audit(paths: tuple[str, str]) -> None:
    config = manifest(*({"path": path} for path in paths))
    batch = score_manifest(config, [], created_at=FIXED_TIME)
    first, second = batch.decisions
    assert first.candidate.identity.key == second.candidate.identity.key
    assert first.candidate.identity.resolved
    reason = "aggregate_partition_unresolved_requires_audit"
    assert all(item.accepted and item.reasons.count(reason) == 1 for item in batch.decisions)

    # Against existing coverage only the covered file itself is a duplicate.
    covered = CoverageRecord("older", "v1", first.candidate.path, first.candidate.identity)
    known, other = score_manifest(config, [covered], created_at=FIXED_TIME).decisions
    assert known.reasons == ("exact_semantic_coverage_already_present",) and not known.accepted
    assert other.reasons == (reason,) and other.accepted


def test_a_declared_identity_does_not_hide_what_the_path_says() -> None:
    month = identity(period="2026-09", period_granularity="month").to_dict()
    paths = [f"BTCUSDT/aggTrades-2026-09-{day:02}.zip" for day in (1, 2)]
    config = manifest(*({"path": path, "semantic": month} for path in paths))
    result = score_manifest(config, [], created_at=FIXED_TIME)
    assert result.report["accepted_files"] == 2


@pytest.mark.parametrize(
    ("original", "copy"),
    [
        (
            "data/futures/um/daily/aggTrades/BTCUSDT/BTCUSDT-aggTrades-2026-09-01.zip",
            "mirror/futures/um/daily/aggTrades/BTCUSDT/BTCUSDT-aggTrades-2026-09-01.csv.gz",
        ),
        (
            "data/futures/um/daily/aggTrades/BTCUSDT/BTCUSDT-aggTrades-2026-09-01.zip",
            "data/futures/um/daily/aggTrades/BTCUSDT/BTCUSDT-aggTrades-2026-09-01.zip.CHECKSUM",
        ),
        (
            "data/futures/um/daily/klines/BTCUSDT/1m/BTCUSDT-1m-2026-09-01.zip",
            "copy/BTCUSDT-1m-2026-09-01.csv",
        ),
        (
            "data/futures/um/monthly/klines/ETHBTC/1mo/ETHBTC-1mo-2026-09.zip",
            "ETHBTC/ETHBTC-1M-2026-09.parquet",
        ),
        (
            "data/futures/um/monthly/fundingRate/BTCUSDT/BTCUSDT-fundingRate-2026-09.zip",
            "BTCUSDT/funding/2026-09.csv",
        ),
        ("BTCUSDT/aggTrades-2026-09-01.zip", "BTC-USDT/aggTrades/2026/09/01.csv"),
        ("BTCUSDT/aggTrades-20260901T13.zip", "date=2026-09-01/hour=13/BTCUSDT/aggTrades.zip"),
        ("BTCUSDT_260925/trades-2026-09-01.zip", "BTCUSDT-25SEP26/trades-2026-09-01.zip"),
        ("binance/BTCUSDT_PERP/trades-2026-09-01.zip", "BTCUSDT/trades-2026-09-01.zip"),
        ("BTCUSDT/l2Orderbook-400/2026-09-01.zip", "BTCUSDT/2026/09/01/l2orderbook-400.zip"),
    ],
)
def test_the_same_data_in_another_layout_is_excluded(original: str, copy: str) -> None:
    config = manifest({"path": original}, {"path": copy})
    batch = score_manifest(config, [], created_at=FIXED_TIME)
    assert batch.report["accepted_files"] == batch.report["rejected_files"] == 1
    identity = batch.decisions[0].candidate.identity
    for covered, other in ((original, copy), (copy, original)):
        existing = [CoverageRecord("older", "v1", covered, identity)]
        result = score_manifest(manifest({"path": other}), existing, created_at=FIXED_TIME)
        assert result.decisions[0].reasons == ("exact_semantic_coverage_already_present",)


def binance_archive_paths() -> list[str]:
    """List different files of the public Binance archive, as its directories name them."""

    intervals = ["1s", "1m", "5m", "15m", "1h", "4h", "12h", "1d", "3d", "1w", "1mo"]
    trades = ["aggTrades", "trades"]
    futures = [*trades, "bookTicker", "bookDepth", "metrics", "liquidationSnapshot", "fundingRate"]
    markets = {
        "data/futures/um": (["BTCUSDT", "BTCUSDC", "BTCUSDT_260925", "1000SHIBUSDT"], futures),
        "data/futures/cm": (["BTCUSD_PERP", "BTCUSD_260925", "BTCUSD_261225"], futures),
        "data/spot": (["BTCUSDT", "ETHBTC", "USDCUSDT", "1INCHUSDT"], trades),
    }
    paths: list[str] = []
    for root, (symbols, kinds) in markets.items():
        candles = ["klines"]
        if "futures" in root:
            candles += ["indexPriceKlines", "markPriceKlines", "premiumIndexKlines"]
        layouts = [(f"{kind}/{{0}}/{{0}}-{kind}") for kind in kinds]
        layouts += [f"{kind}/{{0}}/{i}/{{0}}-{i}" for kind in candles for i in intervals]
        for layout in layouts:
            for symbol in symbols:
                name = layout.format(symbol)
                paths += [f"{root}/daily/{name}-2026-09-{day}.zip" for day in ("01", "02")]
                paths += [f"{root}/monthly/{name}-2026-{month}.zip" for month in ("08", "09")]
    return paths


@pytest.mark.parametrize("source_id", ["binance_vision", "archive"])
def test_no_file_of_the_binance_archive_is_a_false_duplicate(source_id: str) -> None:
    paths = binance_archive_paths()
    assert len(paths) == len(set(paths)) > 1_500
    config = {"sources": {source_id: {"revision": "v", "files": [{"path": p} for p in paths]}}}
    result = score_manifest(config, [], created_at=FIXED_TIME)
    assert [item.candidate.path for item in result.decisions if not item.accepted] == []


@pytest.mark.parametrize(
    "change",
    [
        {"exchange": "unknown"},
        {"market": "Unknown"},
        {"symbol": "*MULTI*"},
        {"period": "*RANGE*"},
        {"channel": "unknown"},
        {"depth": "unknown"},
        {"resolution": "unknown"},
    ],
    ids=lambda change: next(iter(change)),
)
def test_equal_keys_with_an_unknown_field_require_an_audit(change: dict[str, str]) -> None:
    declared = identity(**change)
    assert identity().resolved and not declared.resolved
    files = [{"path": f"file-{name}.bin", "semantic": declared.to_dict()} for name in "ab"]
    reason = "aggregate_partition_unresolved_requires_audit"

    covered = score_manifest(manifest(*files), [record(**change)], created_at=FIXED_TIME)
    assert covered.report["accepted_files"] == 2
    assert [item.reasons for item in covered.decisions] == [(reason,), (reason,)]

    batch = score_manifest(manifest(*files), [], created_at=FIXED_TIME)
    assert batch.report["accepted_files"] == 2
    assert all(item.reasons.count(reason) == 1 for item in batch.decisions)
    alone = score_manifest(manifest(files[0]), [], created_at=FIXED_TIME)
    assert reason not in alone.decisions[0].reasons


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
