"""Cross-check of the declarative event schema against the Python contract."""

from __future__ import annotations

import copy
import json
import random
import re
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest

from neot.data.canonical_events import build_event, gap_event
from neot.data.contracts import (
    SCHEMA_VERSION,
    CausalEvent,
    Channel,
    ContractError,
    MarketType,
    Provenance,
    QualityFlags,
    ReplayQuality,
    TimeBasis,
)

SCHEMAS = Path(__file__).parents[2] / "src" / "neot" / "schemas"
SCHEMA = json.loads((SCHEMAS / "neot_causal_market_v2.schema.json").read_text(encoding="utf-8"))

# Rules between fields that JSON Schema cannot express. Every other rejection must be shared.
PYTHON_ONLY = re.compile(
    "below the delay|beyond clock skew|coarser unit|positive and ordered|before window_end_ns"
)
ANNOTATIONS = {"$schema", "$id", "$comment", "$defs", "title", "description"}
TYPES: dict[str, Callable[[object], bool]] = {
    "object": lambda value: isinstance(value, dict),
    "array": lambda value: isinstance(value, list),
    "string": lambda value: isinstance(value, str),
    "boolean": lambda value: isinstance(value, bool),
    "null": lambda value: value is None,
    "number": lambda value: isinstance(value, (int, float)) and not isinstance(value, bool),
    # The schema defines an integer by its notation, so 5.0 is not one.
    "integer": lambda value: isinstance(value, int) and not isinstance(value, bool),
}


def equal(left: object, right: object) -> bool:
    return isinstance(left, bool) is isinstance(right, bool) and left == right


def valid(schema: dict[str, object], value: object) -> bool:
    """Validate the JSON Schema subset of the contract; an unknown keyword is an error."""

    def check(keyword: str, rule: object) -> bool:
        match keyword:
            case "$ref":
                return valid(SCHEMA["$defs"][str(rule).removeprefix("#/$defs/")], value)
            case "type":
                names = rule if isinstance(rule, list) else [rule]
                return any(TYPES[name](value) for name in names)
            case "const":
                return equal(rule, value)
            case "enum":
                return any(equal(item, value) for item in rule)
            case "allOf":
                return all(valid(item, value) for item in rule)
            case "if":
                return not valid(rule, value) or valid(schema["then"], value)
            case "then":
                return "if" in schema
            case "minLength":
                return not isinstance(value, str) or len(value) >= rule
            case "pattern":
                assert rule.startswith("^") and rule.endswith("$")
                return not isinstance(value, str) or re.fullmatch(rule[1:-1], value) is not None
            case "minimum":
                return not TYPES["number"](value) or value >= rule
            case "maximum":
                return not TYPES["number"](value) or value <= rule
            case "exclusiveMinimum":
                return not TYPES["number"](value) or value > rule
            case "required":
                return not isinstance(value, dict) or set(rule) <= set(value)
            case "properties":
                shared = set(rule) & set(value) if isinstance(value, dict) else set()
                return all(valid(rule[name], value[name]) for name in shared)
            case "additionalProperties":
                assert rule is False
                return not isinstance(value, dict) or set(value) <= set(schema["properties"])
            case "items":
                return not isinstance(value, list) or all(valid(rule, item) for item in value)
            case _:
                raise AssertionError(f"unsupported schema keyword {keyword}")

    return all(
        check(keyword, rule) for keyword, rule in schema.items() if keyword not in ANNOTATIONS
    )


def rejection(row: dict[str, object]) -> str | None:
    """Return why the Python contract rejects a serialized event."""

    try:
        event = CausalEvent.from_mapping(row)
    except ContractError as error:
        return str(error)
    assert json.loads(json.dumps(event.to_dict())) == row
    return None


def assert_agreement(row: dict[str, object]) -> bool:
    reason = rejection(row)
    if valid(SCHEMA, row):
        assert reason is None or PYTHON_ONLY.search(reason), reason
    else:
        assert reason is not None, row
    return reason is None


def source_event(channel: Channel, payload: dict[str, object] | None, **changes: object):
    basis = changes.pop("basis", TimeBasis.HISTORICAL_EVENT_TIME)
    values: dict[str, object] = {
        "exchange": "test",
        "market_type": MarketType.PERPETUAL,
        "canonical_symbol": "BTCUSDT",
        "exchange_symbol": "BTC-USDT",
        "exchange_event_time_ns": 60,
        "source_order": 1,
        "channel": channel,
        "provenance": Provenance("s", "v1", "p", "a" * 64, 1, time_basis=basis),  # type: ignore[arg-type]
        "payload": payload,
    }
    return build_event(**{**values, **changes})  # type: ignore[arg-type]


def valid_events() -> dict[str, CausalEvent]:
    window = {"window_start_ns": 0, "window_end_ns": 60, "close": 1.5}
    quality = QualityFlags(
        True, ReplayQuality.CANONICALIZED, False, False, True, 0.0, 1, -2.5, ("note",)
    )
    candle = source_event(Channel.CANDLE, window)
    return {
        "trade": source_event(Channel.TRADE, {"price": 1.5, "nested": [{"a": None}]}),
        "sequenced": source_event(
            Channel.BOOK_DELTA,
            {"updates": []},
            source_sequence=7,
            previous_source_sequence="6",
            source_time_ns=0,
            quality=quality,
        ),
        "observed": source_event(
            Channel.TRADE, {"price": 1}, receive_time_ns=90, basis=TimeBasis.OBSERVED_TIME
        ),
        "not ready": source_event(Channel.OPEN_INTEREST, None, ready=False),
        "unavailable": source_event(Channel.FUNDING, None, ready=False, available=False),
        "gap": gap_event(source_event(Channel.TRADE, {}), source_order=2, reason="gap"),
        "candle": candle,
        "candle not ready": source_event(Channel.CANDLE, None, ready=False),
        "candle unavailable": source_event(Channel.CANDLE, None, ready=False, available=False),
        "candle gap": gap_event(candle, source_order=2, reason="gap"),
    }


SERIALIZED = {name: json.dumps(event.to_dict()) for name, event in valid_events().items()}
NAMES = tuple(SERIALIZED)


def serialized(name: str) -> dict[str, object]:
    return json.loads(SERIALIZED[name])


VALUES: tuple[object, ...] = (
    *(None, True, False, 0, 1, -1, 60, 90, 60.0, 0.5, -0.5, 10**19),
    *("", "x", "7", "BTCUSDT", "BTC\n", "btc", "a" * 64, "a" * 64 + "\n", "A" * 64),
    *("spot", "candle", "trade", "book_snapshot", "fail", "observed_time", SCHEMA_VERSION),
    *([], ["note"], [1], {}, {"window_start_ns": 0, "window_end_ns": 60}),
    *({"window_start_ns": 0, "window_end_ns": 60.0}, {"window_start_ns": 60, "window_end_ns": 0}),
    *({"window_start_ns": True, "window_end_ns": 60}, {"window_end_ns": 60}, {"a": 1.0}),
)
SECTIONS = (None, "quality", "provenance")


def changed(row: dict[str, object]) -> Iterator[dict[str, object]]:
    """Yield every single-field replacement, removal, and addition."""

    for section in SECTIONS:
        fields = row if section is None else row[section]
        assert isinstance(fields, dict)
        for name in (*fields, "unknown"):
            for value in (*VALUES, Ellipsis):
                result = copy.deepcopy(row)
                target = result if section is None else result[section]
                assert isinstance(target, dict)
                if value is Ellipsis:
                    target.pop(name, None)
                else:
                    target[name] = copy.deepcopy(value)
                yield result


def test_schema_identity_matches_runtime_contract() -> None:
    legacy = (SCHEMAS / "neot_causal_market_v1.schema.json").read_text(encoding="utf-8")
    assert SCHEMA["$id"] == "neot://contracts/causal-market/v2"
    assert SCHEMA["$id"] != json.loads(legacy)["$id"]
    assert SCHEMA["properties"]["schema_version"]["const"] == SCHEMA_VERSION
    assert set(SCHEMA["properties"]["channel"]["enum"]) == {channel.value for channel in Channel}
    assert set(SCHEMA["required"]) == set(SCHEMA["properties"]) == set(serialized("trade"))


@pytest.mark.parametrize("name", NAMES)
def test_schema_and_contract_accept_the_same_events(name: str) -> None:
    row = serialized(name)
    assert valid(SCHEMA, row)
    assert rejection(row) is None


@pytest.mark.parametrize("name", NAMES)
def test_schema_and_contract_agree_on_every_single_change(name: str) -> None:
    outcomes = [assert_agreement(row) for row in changed(serialized(name))]
    assert any(outcomes) and not all(outcomes)


def test_schema_and_contract_agree_on_combined_changes() -> None:
    rng = random.Random(7)
    rows = {name: list(changed(serialized(name))) for name in NAMES}
    accepted = 0
    for _ in range(3_000):
        merged = dict(rng.choice(rows[rng.choice(NAMES)]))
        other = rng.choice(rows[rng.choice(NAMES)])
        merged.update({field: other[field] for field in rng.sample(sorted(other), 3)})
        accepted += assert_agreement(merged)
    assert accepted > 50


@pytest.mark.parametrize(
    ("change", "reason"),
    [
        ({"payload": None}, "requires a payload"),
        ({"exchange_event_time_ns": 60.0}, "must be an integer"),
        ({"source_order": 1.0}, "must be an integer"),
        ({"receive_time_ns": 90.0}, "must be an integer"),
        ({"quality": {}}, "missing fields"),
        ({"future": 1}, "unknown fields"),
        ({"channel": "nope"}, "unsupported value"),
    ],
)
def test_invalid_fields_are_rejected_by_both(change: dict[str, object], reason: str) -> None:
    row = {**serialized("observed"), **change}
    assert not valid(SCHEMA, row)
    assert reason in str(rejection(row))


@pytest.mark.parametrize(
    ("name", "change", "reason"),
    [
        ("observed", {"receive_time_ns": 1_000_060}, "below the delay"),
        ("observed", {"exchange_event_time_ns": 10**12}, "beyond clock skew"),
        ("observed", {"receive_time_ns": 17 * 10**17, "channel_age_ms": 1e13}, "coarser unit"),
        ("candle", {"payload": {"window_start_ns": 60, "window_end_ns": 60}}, "ordered"),
        ("candle", {"payload": {"window_start_ns": 0, "window_end_ns": 61}}, "before window_end"),
    ],
)
def test_rules_the_schema_cannot_express_stay_in_the_contract(
    name: str, change: dict[str, object], reason: str
) -> None:
    row = {**serialized(name), **change}
    assert valid(SCHEMA, row)
    assert reason in str(rejection(row))
