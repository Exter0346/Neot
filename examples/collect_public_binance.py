"""Print canonical Binance public events; no credentials or order access."""

from __future__ import annotations

import asyncio
import contextlib
import json

from neot.data.contracts import CausalEvent
from neot.ingestion import BinanceRestClient, BinanceWebSocketClient, OpenInterestPoller


class JsonLineSink:
    async def emit(self, event: CausalEvent) -> None:
        print(json.dumps(event.to_dict(), separators=(",", ":"), sort_keys=True))


async def collect() -> None:
    sink = JsonLineSink()
    stop = asyncio.Event()
    websocket = BinanceWebSocketClient(
        streams=(
            "btcusdt@aggTrade",
            "btcusdt@bookTicker",
            "btcusdt@depth20@500ms",
            "btcusdt@markPrice@1s",
        ),
        sink=sink,
    )
    open_interest = OpenInterestPoller(BinanceRestClient(), sink)
    try:
        await asyncio.gather(
            websocket.run(),
            open_interest.run(("BTCUSDT",), stop),
        )
    finally:
        stop.set()
        await websocket.stop()


def main() -> None:
    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(collect())


if __name__ == "__main__":
    main()
