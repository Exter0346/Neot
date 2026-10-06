from __future__ import annotations

import json
from pathlib import Path

from neot.data.contracts import SCHEMA_VERSION, Channel


def test_schema_matches_runtime_contract() -> None:
    path = (
        Path(__file__).parents[2] / "src" / "neot" / "schemas" / "neot_causal_market_v2.schema.json"
    )
    schema = json.loads(path.read_text(encoding="utf-8"))
    assert schema["properties"]["schema_version"]["const"] == SCHEMA_VERSION
    assert set(schema["properties"]["channel"]["enum"]) == {channel.value for channel in Channel}
    assert set(schema["required"]) >= {
        "channel_available",
        "channel_ready",
        "channel_age_ms",
        "gap_before",
        "reset_required",
        "payload",
    }
    encoded = json.dumps(schema, sort_keys=True)
    assert "channel_available" in encoded
    assert "reset_required" in encoded
    assert "window_end_ns" in encoded
