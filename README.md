# NEOT

NEOT is a Python toolkit for reproducible, causal market-data research on crypto futures. It
rebuilds trade flow and order books from exchange events, exposes only what was knowable at each
decision time, and scores outcomes with the same execution costs as its replay simulator.

Version 0.1.1, alpha. Python 3.11 or newer, no required runtime dependencies.

It is **not** a trading bot and makes **no claim of profitability**. This is the public portfolio
edition of a larger private research codebase: datasets, model weights, experiment results,
account data, and credentials are excluded, and the tests and offline examples run on small
synthetic fixtures.

## Why it exists

Two problems quietly ruin market-data research: features that contain information from after the
decision, and results that nobody can rebuild. An earlier research pipeline hit the first one.
Future-dependent candle preprocessing reached the observations, and the tensors, checkpoints, and
metrics built on them could no longer be used as evidence.

NEOT turns the rules that were broken into contracts that the code enforces and the tests check.
When it cannot establish that a value was available, it reports the value as missing or raises an
error.

## Example

```python
from neot.data.canonical_events import build_event
from neot.data.causal_flow import aggregate_flow, reconstruct_flow
from neot.data.contracts import Channel, MarketType, Provenance

HOUR = 3_600_000_000_000  # nanoseconds


def trade(n: int, time_ns: int, quantity: float):
    return build_event(
        exchange="demo",
        market_type=MarketType.PERPETUAL,
        canonical_symbol="BTCUSDT",
        exchange_symbol="BTCUSDT",
        exchange_event_time_ns=time_ns,
        source_order=n,
        source_sequence=n,
        channel=Channel.TRADE,
        provenance=Provenance("trades", "v1", "BTCUSDT.jsonl", "a" * 64, n),
        payload={"trade_id": str(n), "side": "buy", "price": 100.0, "quantity": quantity},
    )


# One trade just before 01:00, one stamped exactly 01:00, then nothing.
flow = reconstruct_flow([trade(1, HOUR - 1, 2.0), trade(2, HOUR, 50.0)])
for window in aggregate_flow(flow, start_ns=0, end_ns=3 * HOUR, interval_ns=HOUR):
    print(f"{window.end_ns // HOUR:02}:00", window.available, window.total_quantity)
```

```text
01:00 True 2.0
02:00 True 50.0
03:00 False None
```

A decision at 01:00 sees only the trade that came before it; the large one belongs to the next
window. The last hour had no trades, so its quantity is `None`, not a zero that a model could
mistake for a measurement.

## What is inside

- a versioned event contract, `neot_causal_market/v2`, that tracks availability, readiness, and
  age separately and never replaces missing data with zero;
- trade-flow reconstruction that drops exact duplicates and rejects conflicting ones;
- order-book reconstruction that stops at a sequence gap and resumes only from a complete snapshot
  of the same stream;
- causal panels with a fixed `symbol x decision time` population and explicit masks;
- execution replay at bid/ask with fees, slippage, margin, liquidation, marked equity, and
  intratrade drawdown;
- terminal and first-passage labels that call the replay's own fill and cost functions, and
  diagnostics that separate label instability from temporal/domain shift;
- historical downloads that pass through quarantine, checksums, and archive audit into a
  content-addressed store;
- a durable raw-archive writer, and caches bound to their source, code, and configuration;
- public Binance USD-M adapters with injectable transport and reconnect;
- immutable experiment locks that verify both the sealed files and the configuration in memory.

## Architecture

```text
public archives                         public live feeds
       |                                        |
       v                                        v
acquisition: quarantine,                ingestion: Binance USD-M
audit, promotion                        REST and WebSocket
       |                                        |
       v                                        |
source-specific parser                          |
(not included)                                  |
       |                                        |
       +-------------------+--------------------+
                           v
          CausalEvent, neot_causal_market/v2
                           |
       +-------------------+--------------------+
       v                   v                    v
availability and     FLOW/L2 state       deterministic replay
readiness state      reconstruction             |
                           |                    | quotes, fees, slippage
                           v                    v
                     causal panel        executable labels

used on their own: semantic coverage, durable storage, experiment locks
```

Signal generation, execution, risk sizing, and accounting are separate interfaces, and labels do
not have a second execution model. See [architecture](docs/architecture.md) and the
[data contract](docs/data_contract.md).

## Quick start

```bash
python -m venv .venv
source .venv/bin/activate  # Windows: .venv\Scripts\activate
python -m pip install --upgrade pip
python -m pip install -e ".[dev]"
python -m pytest
```

Offline examples on synthetic data:

```bash
python examples/semantic_coverage_demo.py
python examples/synthetic_replay.py
python examples/synthetic_labels.py
python examples/causal_reconstruction.py
python examples/build_synthetic_causal_panel.py
```

Two more examples use the network, and only when you run them:
`examples/historical_acquisition.py` downloads one artifact that you describe on the command line,
and `examples/collect_public_binance.py` prints live public events (it needs
`python -m pip install -e ".[live]"`). The tests use fake or local transports and need neither
network access nor credentials.

## Components and maturity

| Component | Maturity | Important boundary |
|---|---|---|
| Semantic coverage | Tested | Metadata inference is conservative and partly heuristic. |
| Durable storage | Tested | Process-local writer; distributed locking is out of scope. |
| [Causal event and readiness contract](docs/data_contract.md) | Tested | Exchange adapters remain responsible for source semantics. |
| Execution replay | Tested | Deterministic market-order simulator, not an exchange matching engine. |
| [Executable labels](docs/executable_labels.md) | Tested | Fixed-event targets, not portfolio optimization. |
| [Historical acquisition](docs/historical_acquisition.md) | Tested | Integrity checks do not grant data-usage rights. |
| [FLOW/L2 reconstruction](docs/causal_reconstruction.md) | Tested | Requires valid snapshots and an exchange sequence policy. |
| [Causal panel](docs/causal_panel.md) | Tested | FLOW and top-of-book features only. |
| [Binance public ingestion](docs/live_ingestion.md) | Tested with fakes | No authenticated endpoints or order placement; see the limitations below. |
| [Experiment locks](docs/immutable_experiments.md) | Tested | Audit boundary, not an operating-system sandbox. |

## Causal validation and the leakage lesson

The affected data, checkpoints, and metrics are not published or reused here. The repair is
structural:

- observation populations cannot depend on labels or horizons;
- candles become available only after their close;
- each stream declares historical-event-time or observed-time semantics;
- observed events become usable at knowledge time, never before their receive time;
- deterministic source identity and order define the causal prefix;
- changing future events must not change earlier features;
- missing, stale, gap-affected, or reset-required channels fail closed;
- labels look at the future only after the observation prefix has been validated;
- replay and labels share the same executable quote and cost primitives.

See the [leakage postmortem](docs/case_studies/leakage_postmortem.md) and the
[causal validation contract](docs/causal_validation.md).

## Testing

```bash
python -m pytest --cov=neot --cov-report=term-missing --cov-fail-under=85
python -m ruff check .
python -m ruff format --check .
python -m mypy
python -m compileall -q src tests examples
python -m build
```

CI runs these commands on Python 3.11 and 3.12 with only the `dev` extra installed. The suite
covers unit, integration, golden, independent-oracle, corruption, crash/restart,
prefix-invariance, replay/label-consistency, and experiment-lock cases. The
[V0.1.1 engineering validation](PORTFOLIO_V0_1_1_VALIDATION.md) records the scope and results of
the current release.

## Limitations

- No model training, alpha model, portfolio strategy, or live order execution is included.
- Synthetic fixtures prove deterministic contracts, not predictive value or market realism.
- Replay holds one position at a time and fills at the best quote plus a fixed slippage, whatever
  the order size. It omits funding payments, queue position, partial matching, network jitter,
  and venue-specific liquidation engines.
- Historical-event-time mode is offline reconstruction, not a claim about what a live system
  would have known.
- Archive files must be parsed into canonical events by the caller; no exchange archive parser is
  included.
- Binance depth ingestion requires the caller to supply a coherent snapshot/delta bootstrap; the
  package does not implement a complete production bootstrap service.
- Binance now splits its futures streams by URL. The default URL here delivers only book-ticker and
  depth streams; trades, mark price, and funding need a second client with
  `url="wss://fstream.binance.com/market/ws"`.
- Users of the public adapters should review current exchange terms, regional restrictions, and
  rate limits first.
- Private data is excluded, so this repository cannot reproduce private research results.

## Provenance

This edition keeps the canonical code, synthetic fixtures, tests, and a short engineering
provenance record. Raw migration reports, historical workspace names, private hypotheses,
datasets, weights, logs, ledgers, and experiment outputs are left out. See
[PROVENANCE.md](PROVENANCE.md).

## Related project

[binance-recorder](https://github.com/Exter0346/binance-recorder) records Binance futures and
spot order-book changes and snapshots, futures mark price, and open interest to Parquet, and
Binance, Bybit, and OKX liquidations to CSV. It checks that every depth message links to the
previous one and requests a new snapshot after a break, the kind of depth handling that NEOT
leaves to the caller. The two projects are separate and are not integrated.

## License

Source-available, all rights reserved. Copyright (c) 2026 Exter0346.

The code is published for portfolio review only. No permission is granted to copy, redistribute,
modify, sublicense, or use it without explicit permission from the owner. See
[NOTICE.md](NOTICE.md).

NEOT is not affiliated with, endorsed by, or sponsored by Binance.
