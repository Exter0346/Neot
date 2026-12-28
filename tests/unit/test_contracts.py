from __future__ import annotations

import copy
from dataclasses import replace

import pytest

from neot.data.contracts import (
    MAX_CLOCK_SKEW_NS,
    CausalEvent,
    Channel,
    ContractError,
    MarketType,
    Provenance,
    QualityFlags,
    ReplayQuality,
    TimeBasis,
)

UNIX_NS = 1_700_000_000_000_000_000


def provenance(index: int = 0, basis: TimeBasis = TimeBasis.HISTORICAL_EVENT_TIME) -> Provenance:
    return Provenance(
        source_id="synthetic",
        revision="v1",
        remote_path="fixture.jsonl",
        sha256="a" * 64,
        raw_row_index=index,
        time_basis=basis,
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


def observed(event_ns: int, receive_ns: object, **changes: object) -> CausalEvent:
    values: dict[str, object] = {
        "exchange_event_time_ns": event_ns,
        "receive_time_ns": receive_ns,
        "provenance": provenance(basis=TimeBasis.OBSERVED_TIME),
    }
    return event(**{**values, **changes})


class IndexLike:
    """Integer-like in the way a NumPy scalar is, without being a built-in int."""

    def __index__(self) -> int:
        return 7


@pytest.mark.parametrize("value", [float("nan"), 7.0, 7.5, True, "7", IndexLike()])
@pytest.mark.parametrize(
    "field", ["exchange_event_time_ns", "source_time_ns", "receive_time_ns", "source_order"]
)
def test_times_and_orders_must_be_real_integers(field: str, value: object) -> None:
    with pytest.raises(ContractError, match=field):
        event(**{field: value})


@pytest.mark.parametrize("value", [float("nan"), 0.0, True, None, IndexLike()])
def test_raw_row_index_must_be_a_real_integer(value: object) -> None:
    with pytest.raises(ContractError, match="raw_row_index"):
        provenance(value)  # type: ignore[arg-type]


@pytest.mark.parametrize("value", [float("nan"), 7.0, True, IndexLike(), ["7"]])
@pytest.mark.parametrize("field", ["source_sequence", "previous_source_sequence"])
def test_sequences_are_integers_strings_or_missing(field: str, value: object) -> None:
    with pytest.raises(ContractError, match=field):
        event(**{field: value})


def test_nan_receive_time_cannot_make_an_event_known_at_exchange_time() -> None:
    with pytest.raises(ContractError, match="receive_time_ns must be an integer"):
        observed(5, float("nan"))
    assert observed(5, 25, channel_age_ms=20 / 1_000_000).knowledge_time_ns == 25


def test_observed_knowledge_time_is_the_later_of_both_clocks() -> None:
    assert observed(10, 4).knowledge_time_ns == 10
    assert observed(10, 10).knowledge_time_ns == 10
    assert observed(10, 14, channel_age_ms=1.0).knowledge_time_ns == 14


@pytest.mark.parametrize("field", ["channel_available", "channel_ready", "gap_before"])
def test_state_flags_must_be_booleans(field: str) -> None:
    with pytest.raises(ContractError, match=field):
        event(**{field: 1})


def test_plain_strings_are_not_enum_members() -> None:
    with pytest.raises(ContractError, match="channel"):
        event(channel="candle", payload={"close": 1.0})
    with pytest.raises(ContractError, match="market_type"):
        event(market_type="perpetual")
    with pytest.raises(ContractError, match="replay_quality"):
        QualityFlags(replay_quality="fail")  # type: ignore[arg-type]
    for name in ("crossed", "locked", "snapshot_complete", "row_excluded"):
        with pytest.raises(ContractError, match=name):
            QualityFlags(**{name: 1})  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("section", "field"),
    [(None, "channel"), (None, "market_type"), ("quality", "replay_quality")],
)
@pytest.mark.parametrize("value", ["nope", None, 1])
def test_unknown_enum_values_raise_contract_errors(
    section: str | None, field: str, value: object
) -> None:
    row = event().to_dict()
    target = row if section is None else row[section]
    assert isinstance(target, dict)
    target[field] = value
    with pytest.raises(ContractError, match=field):
        CausalEvent.from_mapping(row)


def test_declared_age_cannot_hide_the_publication_delay() -> None:
    received = UNIX_NS + 3_000_000
    with pytest.raises(ContractError, match="below the delay"):
        observed(UNIX_NS, received, channel_age_ms=0.0)
    with pytest.raises(ContractError, match="below the delay"):
        observed(UNIX_NS, received, channel_age_ms=2.999999)
    assert observed(UNIX_NS, received, channel_age_ms=3).channel_age_ms == 3
    assert observed(UNIX_NS, received, channel_age_ms=50.0).channel_age_ms == 50.0
    # Behind the exchange clock there is no measurable delay; historical mode never has one.
    assert observed(UNIX_NS, UNIX_NS - 1_000, channel_age_ms=0.0).publication_delay_ms == 0
    assert event(receive_time_ns=9_000_000_000).publication_delay_ms == 0


def test_an_age_rounded_down_to_whole_milliseconds_is_accepted() -> None:
    received = UNIX_NS + 123_456_789
    for age_ms in (123, 123.4, 123.456789, 124):
        assert observed(UNIX_NS, received, channel_age_ms=age_ms).channel_age_ms == age_ms
    assert observed(UNIX_NS, UNIX_NS + 999_999, channel_age_ms=0).channel_age_ms == 0
    for age_ms in (122, 122.999999):
        with pytest.raises(ContractError, match="below the delay"):
            observed(UNIX_NS, received, channel_age_ms=age_ms)


def test_long_delay_accepts_an_age_with_float_rounding() -> None:
    delay_ns = 123_456_789_012_345_679
    row = observed(UNIX_NS, UNIX_NS + delay_ns, channel_age_ms=float(delay_ns) * 1e-6)
    assert row.channel_age_ms == pytest.approx(row.publication_delay_ms)


def test_receive_time_may_precede_the_event_only_by_clock_skew() -> None:
    assert observed(UNIX_NS, UNIX_NS - MAX_CLOCK_SKEW_NS).knowledge_time_ns == UNIX_NS
    with pytest.raises(ContractError, match="clock skew"):
        observed(UNIX_NS, UNIX_NS - MAX_CLOCK_SKEW_NS - 1)
    # Receive time is only diagnostic in historical-event-time mode.
    assert event(receive_time_ns=0, exchange_event_time_ns=10**12).knowledge_time_ns == 10**12


@pytest.mark.parametrize("digits", [20, 400, 5_000])
def test_absurdly_large_integers_are_contract_errors(digits: int) -> None:
    huge = 10**digits
    if digits > 20:
        with pytest.raises(ContractError):
            observed(5, huge)
    if digits > 4_300:
        for field in ("source_sequence", "previous_source_sequence", "source_order"):
            with pytest.raises(ContractError, match=field):
                event(**{field: huge})
        with pytest.raises(ContractError, match=r"payload\.quantity"):
            event(payload={"quantity": -huge})
        with pytest.raises(ContractError, match="source_sequence"):
            event(source_sequence="9" * digits)
    else:
        assert event(source_sequence=huge, payload={"quantity": huge}).source_sequence == huge


@pytest.mark.parametrize(
    "changes",
    [
        {"event_id": "\ud800"},
        {"exchange": "\ud800"},
        {"exchange_symbol": "\ud800"},
        {"source_sequence": "\ud800"},
        {"payload": {"note": "\ud800"}},
        {"payload": {"nested": [{"\ud800": 1}]}},
    ],
)
def test_text_without_a_utf8_form_is_a_contract_error(changes: dict[str, object]) -> None:
    with pytest.raises(ContractError, match="unpaired surrogate"):
        event(**changes)
    with pytest.raises(ContractError, match="unpaired surrogate"):
        replace(provenance(), remote_path="a\ud800")
    with pytest.raises(ContractError, match="unpaired surrogate"):
        QualityFlags(notes=("\ud800",))


@pytest.mark.parametrize("divisor", [1_000, 1_000_000, 1_000_000_000])
def test_coarser_time_units_next_to_nanoseconds_are_rejected(divisor: int) -> None:
    coarse = UNIX_NS // divisor
    with pytest.raises(ContractError, match="coarser unit"):
        observed(UNIX_NS, coarse)
    with pytest.raises(ContractError, match="coarser unit"):
        observed(coarse, UNIX_NS, channel_age_ms=1e15)
    with pytest.raises(ContractError, match="coarser unit"):
        event(exchange_event_time_ns=UNIX_NS, source_time_ns=coarse)
    window = {"window_start_ns": coarse, "window_end_ns": coarse + 60_000}
    with pytest.raises(ContractError, match="coarser unit"):
        event(channel=Channel.CANDLE, exchange_event_time_ns=UNIX_NS, payload=window)


def test_ready_event_requires_a_payload() -> None:
    with pytest.raises(ContractError, match="requires a payload"):
        event(payload=None)
    assert event(channel_ready=False, payload=None).payload is None


@pytest.mark.parametrize("section", [None, "quality", "provenance"])
def test_from_mapping_requires_exactly_the_contract_fields(section: str | None) -> None:
    def mutated() -> tuple[dict[str, object], dict[str, object]]:
        row = event().to_dict()
        target = row if section is None else row[section]
        assert isinstance(target, dict)
        return row, target

    _, fields = mutated()
    for name in tuple(fields):
        row, target = mutated()
        del target[name]
        with pytest.raises(ContractError, match="missing fields"):
            CausalEvent.from_mapping(row)
    row, target = mutated()
    target["contract_multiplyer"] = 100
    with pytest.raises(ContractError, match="contract_multiplyer"):
        CausalEvent.from_mapping(row)


def test_event_shares_no_payload_state_with_its_caller() -> None:
    levels = [[99, 2]]
    payload: dict[str, object] = {"bids": levels}
    row = event(payload=payload)
    copied = replace(row, event_id="copy")
    exported = row.to_dict()["payload"]
    levels[0][0] = 100
    payload["asks"] = []
    assert isinstance(exported, dict)
    exported["bids"] = None
    assert row.payload == copied.payload == {"bids": [[99, 2]]}
    assert row.payload is not copied.payload


def test_quality_rejection_depends_on_flags_and_channel() -> None:
    def rejected(channel: Channel, **flags: object) -> bool:
        return event(channel=channel, quality=QualityFlags(**flags)).rejected_by_quality  # type: ignore[arg-type]

    for channel in (Channel.TRADE, Channel.BOOK_SNAPSHOT, Channel.BOOK_DELTA):
        is_book = channel is not Channel.TRADE
        assert rejected(channel, row_excluded=True)
        assert rejected(channel, replay_quality=ReplayQuality.FAIL)
        assert rejected(channel, crossed=True) is is_book
        assert rejected(channel, locked=True) is is_book
        assert not rejected(channel, replay_quality=ReplayQuality.DEGRADED, crossed=False)
