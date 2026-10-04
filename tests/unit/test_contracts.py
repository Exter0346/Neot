from __future__ import annotations

import copy

import pytest

from neot.data.contracts import (
    CausalEvent,
    Channel,
    ContractError,
    MarketType,
    Provenance,
    QualityFlags,
    ReplayQuality,
)


def provenance(index: int = 0) -> Provenance:
    return Provenance(
        source_id="synthetic",
        revision="v1",
        remote_path="fixture.jsonl",
        sha256="a" * 64,
        raw_row_index=index,
    )


def event(**changes: object) -> CausalEvent:
    values: dict[str, object] = {
        "event_id": "event-1",
        "exchange": "synthetic",
        "market_type": MarketType.PERPETUAL,
        "canonical_symbol": "BTCUSDT",
        "exchange_symbol": "BTC-USDT-SWAP",
        "exchange_event_time_ns": 1_000_000_000,
        "source_order": 0,
        "channel": Channel.TRADE,
        "channel_available": True,
        "channel_ready": True,
        "channel_age_ms": 0.0,
        "gap_before": False,
        "reset_required": False,
        "quality": QualityFlags(replay_quality=ReplayQuality.PASS),
        "provenance": provenance(),
        "payload": {"price": 100.0, "quantity": 2.0},
    }
    values.update(changes)
    return CausalEvent(**values)  # type: ignore[arg-type]


def test_available_and_ready_are_distinct() -> None:
    row = event(channel_ready=False)
    assert row.channel_available
    assert not row.channel_ready
    assert row.payload == {"price": 100.0, "quantity": 2.0}


def test_unavailable_requires_null_not_numeric_zero() -> None:
    with pytest.raises(ContractError, match="payload=None"):
        event(channel_available=False, channel_ready=False, channel_age_ms=None, payload={"x": 0.0})
    row = event(
        channel_available=False,
        channel_ready=False,
        channel_age_ms=None,
        payload=None,
    )
    assert row.payload is None


def test_ready_requires_available() -> None:
    with pytest.raises(ContractError, match="cannot be ready"):
        event(channel_available=False, channel_ready=True, channel_age_ms=None, payload=None)


def test_gap_requires_reset_and_unavailable_payload() -> None:
    with pytest.raises(ContractError, match="gap_before requires"):
        event(gap_before=True)
    gap = event(
        channel_available=False,
        channel_ready=False,
        channel_age_ms=None,
        gap_before=True,
        reset_required=True,
        payload=None,
    )
    assert gap.reset_required


def test_available_requires_explicit_nonnegative_age() -> None:
    with pytest.raises(ContractError, match="explicit channel_age"):
        event(channel_age_ms=None)
    with pytest.raises(ContractError, match="non-negative"):
        event(channel_age_ms=-1.0)


def test_nonfinite_payload_is_rejected() -> None:
    with pytest.raises(ContractError, match="non-finite"):
        event(payload={"price": float("nan")})


def test_round_trip_preserves_contract() -> None:
    original = event(source_sequence=7, previous_source_sequence=6)
    restored = CausalEvent.from_mapping(copy.deepcopy(original.to_dict()))
    assert restored == original


def test_provenance_requires_real_sha256_shape() -> None:
    with pytest.raises(ContractError, match="SHA256"):
        Provenance("source", "v1", "x", "not-a-hash", 0)


def test_candle_payload_is_checked_at_runtime() -> None:
    with pytest.raises(ContractError, match="window_start"):
        event(channel=Channel.CANDLE, payload={"close": 1.0})
    with pytest.raises(ContractError, match="before window_end"):
        event(
            channel=Channel.CANDLE,
            exchange_event_time_ns=19,
            payload={"window_start_ns": 10, "window_end_ns": 20},
        )
