from __future__ import annotations

import itertools

import pytest

from neot.data.canonical_events import (
    build_candle_event,
    build_event,
    build_funding_event,
    causal_order_key,
    deterministic_event_id,
    gap_event,
    normalize_sequence,
    sort_causal,
)
from neot.data.contracts import (
    Channel,
    ContractError,
    MarketType,
    Provenance,
    QualityFlags,
    ReplayQuality,
    TimeBasis,
)

UNIX_NS = 1_700_000_000_000_000_000


def provenance(index: int, basis: TimeBasis = TimeBasis.HISTORICAL_EVENT_TIME) -> Provenance:
    return Provenance("synthetic", "v1", "fixture", "b" * 64, index, time_basis=basis)


def trade(
    timestamp: int,
    order: int,
    sequence: int | str | None,
    *,
    receive_time_ns: int | None = None,
):
    return build_event(
        exchange="test",
        market_type=MarketType.PERPETUAL,
        canonical_symbol="ETHUSDT",
        exchange_symbol="ETH-USDT",
        exchange_event_time_ns=timestamp,
        source_order=order,
        source_sequence=sequence,
        receive_time_ns=receive_time_ns,
        channel=Channel.TRADE,
        provenance=provenance(order),
        payload={"price": 10.0 + order},
    )


def test_order_is_deterministic_for_every_input_permutation() -> None:
    rows = [trade(2, 2, 11), trade(1, 1, 10), trade(1, 0, 9)]
    expected = [row.event_id for row in sort_causal(rows)]
    for permutation in itertools.permutations(rows):
        assert [row.event_id for row in sort_causal(permutation)] == expected


def test_numeric_sequence_precedes_source_order_at_same_timestamp() -> None:
    first = trade(1, 9, 100)
    second = trade(1, 0, 101)
    assert sort_causal([second, first]) == [first, second]


def test_duplicate_event_id_is_rejected() -> None:
    row = trade(1, 0, 1)
    with pytest.raises(ContractError, match="duplicate event_id"):
        sort_causal([row, row])


def test_duplicate_source_sequence_is_rejected_within_stream() -> None:
    first = trade(1, 0, 5)
    second = trade(2, 1, 5)
    with pytest.raises(ContractError, match="duplicate source_sequence"):
        sort_causal([first, second])


def identity(**changes: object) -> str:
    values: dict[str, object] = {
        "exchange": "test",
        "market_type": MarketType.PERPETUAL,
        "canonical_symbol": "ETHUSDT",
        "exchange_symbol": "ETH-USDT",
        "provenance": provenance(3),
        "channel": Channel.TRADE,
        "exchange_event_time_ns": 50,
        "source_order": 1,
        "payload": {"quantity": 2.0, "price": 1.0},
    }
    return deterministic_event_id(**{**values, **changes})  # type: ignore[arg-type]


def test_event_id_is_reproducible() -> None:
    assert identity() == identity(payload={"price": 1.0, "quantity": 2.0})
    assert identity() == identity(source_order=2)


@pytest.mark.parametrize(
    "change",
    [
        {"exchange": "other"},
        {"market_type": MarketType.SPOT},
        {"canonical_symbol": "BTCUSDT"},
        {"exchange_symbol": "ETH-USDT-SWAP"},
        {"provenance": provenance(4)},
        {"channel": Channel.LIQUIDATION},
        {"exchange_event_time_ns": 51},
        {"payload": {"quantity": 2.0, "price": 1.5}},
    ],
)
def test_event_id_covers_instrument_source_time_and_content(change: dict[str, object]) -> None:
    assert identity(**change) != identity()


def test_candle_is_published_only_at_close() -> None:
    values = dict(
        exchange="test",
        market_type=MarketType.PERPETUAL,
        canonical_symbol="BTCUSDT",
        exchange_symbol="BTC-USDT",
        window_start_ns=0,
        window_end_ns=60,
        source_order=0,
        provenance=provenance(0),
        payload={"open": 1.0, "high": 2.0, "low": 0.5, "close": 1.5},
    )
    with pytest.raises(ContractError, match="factual close"):
        build_candle_event(observed_at_ns=59, **values)
    candle = build_candle_event(observed_at_ns=60, **values)
    assert candle.exchange_event_time_ns == 60
    assert candle.channel_ready


def test_gap_event_drops_payload_and_sets_reset() -> None:
    row = build_event(
        exchange="test",
        market_type=MarketType.PERPETUAL,
        canonical_symbol="BTCUSDT",
        exchange_symbol="BTC-USDT",
        exchange_event_time_ns=100,
        source_order=0,
        source_sequence=12,
        channel=Channel.BOOK_DELTA,
        provenance=provenance(0),
        payload={"side": "bid", "price": 10.0},
        quality=QualityFlags(replay_quality=ReplayQuality.PASS),
    )
    gap = gap_event(row, source_order=1, reason="missing_sequence")
    assert gap.gap_before and gap.reset_required
    assert not gap.channel_available and gap.payload is None
    # The marker names the message that revealed the gap without duplicating it.
    second = gap_event(row, source_order=2, reason="missing_sequence")
    assert len({row.event_id, gap.event_id, second.event_id}) == 3
    assert sort_causal([second, gap, row]) == [row, gap, second]


def test_funding_is_published_at_effective_time() -> None:
    values = dict(
        exchange="test",
        market_type=MarketType.PERPETUAL,
        canonical_symbol="BTCUSDT",
        exchange_symbol="BTC-USDT",
        effective_time_ns=100,
        source_order=0,
        provenance=provenance(0),
        funding_rate=0.0001,
    )
    with pytest.raises(ContractError, match="effective time"):
        build_funding_event(observed_at_ns=99, **values)
    funding = build_funding_event(observed_at_ns=101, **values)
    assert funding.exchange_event_time_ns == 100
    assert funding.receive_time_ns == 101


def test_receive_time_never_changes_causal_order() -> None:
    early_sequence = trade(10, 1, 1, receive_time_ns=1_000)
    late_sequence = trade(10, 2, 2, receive_time_ns=1)
    assert sort_causal([late_sequence, early_sequence]) == [early_sequence, late_sequence]


def book(channel: Channel, timestamp: int, order: int, sequence: int | str | None):
    return build_event(
        exchange="test",
        market_type=MarketType.PERPETUAL,
        canonical_symbol="ETHUSDT",
        exchange_symbol="ETH-USDT",
        exchange_event_time_ns=timestamp,
        source_order=order,
        source_sequence=sequence,
        channel=channel,
        provenance=provenance(order),
        payload={"order": order},
    )


@pytest.mark.parametrize(("first", "second"), [(5, "5"), ("5", "05"), ("-1", -1), ("a", "a")])
def test_equal_sequences_conflict_in_every_notation(first: object, second: object) -> None:
    rows = [trade(1, 0, first), trade(2, 1, second)]  # type: ignore[arg-type]
    with pytest.raises(ContractError, match="duplicate source_sequence"):
        sort_causal(rows)


@pytest.mark.parametrize("value", ["1_0", " 7 ", "7.0", "\u0667", "", "+7"])
def test_only_plain_decimal_text_is_a_numeric_sequence(value: str) -> None:
    assert normalize_sequence(value) == value


def test_numeric_text_is_ordered_as_a_number() -> None:
    rows = [trade(1, 0, "10"), trade(1, 1, 9), trade(1, 2, "opaque"), trade(1, 3, None)]
    assert [row.source_sequence for row in sort_causal(rows[::-1])] == [9, "10", "opaque", None]


def test_duplicate_source_order_is_rejected_within_stream() -> None:
    with pytest.raises(ContractError, match="duplicate source_order"):
        sort_causal([trade(1, 7, 1), trade(2, 7, 2)])


def test_snapshots_and_deltas_share_one_order_and_numbering() -> None:
    snapshot = book(Channel.BOOK_SNAPSHOT, 5, 1, 10)
    delta = book(Channel.BOOK_DELTA, 5, 2, 11)
    assert sort_causal([delta, snapshot]) == [snapshot, delta]
    assert causal_order_key(snapshot) < causal_order_key(delta)
    # A snapshot may describe the state after a delta of the same sequence.
    assert len(sort_causal([snapshot, book(Channel.BOOK_DELTA, 5, 2, 10)])) == 2
    with pytest.raises(ContractError, match="duplicate source_order"):
        sort_causal([snapshot, book(Channel.BOOK_DELTA, 6, 1, 11)])


def test_one_stream_cannot_mix_time_units() -> None:
    rows = [trade(UNIX_NS, 0, 1), trade(UNIX_NS // 1_000_000, 1, 2)]
    with pytest.raises(ContractError, match="coarser unit"):
        sort_causal(rows)


def observed_trade(event_ns: int, receive_ns: object, **changes: object):
    values: dict[str, object] = {
        "exchange": "test",
        "market_type": MarketType.PERPETUAL,
        "canonical_symbol": "ETHUSDT",
        "exchange_symbol": "ETH-USDT",
        "exchange_event_time_ns": event_ns,
        "receive_time_ns": receive_ns,
        "source_order": 1,
        "channel": Channel.TRADE,
        "provenance": provenance(1, TimeBasis.OBSERVED_TIME),
        "payload": {"price": 1.0},
    }
    return build_event(**{**values, **changes})  # type: ignore[arg-type]


def test_default_age_is_the_measured_delay() -> None:
    assert observed_trade(UNIX_NS, UNIX_NS + 2_500_000).channel_age_ms == 2.5
    assert observed_trade(UNIX_NS, UNIX_NS - 2_500_000).channel_age_ms == 0
    assert observed_trade(UNIX_NS, UNIX_NS, age_ms=7.0).channel_age_ms == 7.0
    assert trade(10, 0, 1, receive_time_ns=9_000_000).channel_age_ms == 0
    with pytest.raises(ContractError, match="below the delay"):
        observed_trade(UNIX_NS, UNIX_NS + 2_500_000, age_ms=0.0)
    marker = observed_trade(UNIX_NS, UNIX_NS + 1, payload=None, available=False, ready=False)
    assert marker.channel_age_ms is None


def test_candle_and_funding_events_carry_their_real_age() -> None:
    values = dict(
        exchange="test",
        market_type=MarketType.PERPETUAL,
        canonical_symbol="BTCUSDT",
        exchange_symbol="BTC-USDT",
        observed_at_ns=UNIX_NS + 4_000_000,
        source_order=0,
        provenance=provenance(0, TimeBasis.OBSERVED_TIME),
    )
    window = {"window_start_ns": UNIX_NS - 60, "window_end_ns": UNIX_NS}
    candle = build_candle_event(payload={"close": 1.5}, **window, **values)
    funding = build_funding_event(effective_time_ns=UNIX_NS, funding_rate=0.0001, **values)
    assert candle.channel_age_ms == funding.channel_age_ms == 4.0
    assert candle.knowledge_time_ns == funding.knowledge_time_ns == UNIX_NS + 4_000_000


def test_clock_skew_bound_can_be_tightened_but_not_widened() -> None:
    second = 1_000_000_000
    assert observed_trade(UNIX_NS, UNIX_NS - 5 * second).channel_ready
    with pytest.raises(ContractError, match="clock skew"):
        observed_trade(UNIX_NS, UNIX_NS - 5 * second, max_clock_skew_ns=second)
    # A bound that the contract would override is an error even when the event itself is fine.
    for bound in (3_600 * second, 60 * second + 1, -1, 1.0, True):
        with pytest.raises(ContractError, match="max_clock_skew_ns"):
            observed_trade(UNIX_NS, UNIX_NS, max_clock_skew_ns=bound)
    with pytest.raises(ContractError, match="clock skew"):
        observed_trade(UNIX_NS, UNIX_NS - 61 * second, max_clock_skew_ns=60 * second)


@pytest.mark.parametrize("value", [float("nan"), 5.0, True])
def test_builder_rejects_non_integer_times_as_contract_errors(value: object) -> None:
    with pytest.raises(ContractError, match="receive_time_ns must be an integer"):
        observed_trade(5, value)
    with pytest.raises(ContractError, match="exchange_event_time_ns must be an integer"):
        observed_trade(value, 5)  # type: ignore[arg-type]


def test_content_without_a_canonical_form_is_a_contract_error() -> None:
    with pytest.raises(ContractError, match="too many digits"):
        normalize_sequence("9" * 5_000)
    for payload in ({"note": "\ud800"}, {"size": 10**5_000}, {"price": float("nan")}):
        with pytest.raises(ContractError):
            observed_trade(5, 5, payload=payload)
        with pytest.raises(ContractError, match="canonical JSON"):
            identity(payload=payload)
    with pytest.raises(ContractError, match="too large"):
        observed_trade(5, 10**400)


def test_builder_owns_the_payload_behind_the_event_id() -> None:
    levels = [[99, 2]]
    row = observed_trade(5, 5, payload={"bids": levels})
    levels[0][0] = 100
    assert row.payload == {"bids": [[99, 2]]}
    assert row.event_id == observed_trade(5, 5, payload={"bids": [[99, 2]]}).event_id
    with pytest.raises(ContractError, match="non-finite"):
        observed_trade(5, 5, payload={"price": float("nan")})
