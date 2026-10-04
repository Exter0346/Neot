from __future__ import annotations

import argparse
import datetime as dt
import json
from pathlib import Path

from neot.data.acquisition import (
    ArtifactDescriptor,
    ContentAddressedStore,
    RetryPolicy,
    SealedRange,
    SealedRangeGuard,
)


def optional_date(value: str | None) -> dt.date | None:
    return None if value is None else dt.date.fromisoformat(value)


def parse_sealed_range(value: str) -> SealedRange:
    try:
        name, start, end = value.split(":", maxsplit=2)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("expected NAME:YYYY-MM-DD:YYYY-MM-DD") from exc
    return SealedRange(name, dt.date.fromisoformat(start), dt.date.fromisoformat(end))


def parser() -> argparse.ArgumentParser:
    result = argparse.ArgumentParser(description="Acquire one public historical artifact")
    result.add_argument("--root", type=Path, required=True)
    result.add_argument("--source-id", required=True)
    result.add_argument("--revision", required=True)
    result.add_argument("--remote-path", required=True)
    result.add_argument("--url", required=True)
    result.add_argument("--expected-bytes", type=int)
    result.add_argument("--sha256")
    result.add_argument("--md5")
    result.add_argument("--etag")
    result.add_argument("--period-start")
    result.add_argument("--period-end-exclusive")
    result.add_argument(
        "--sealed-range",
        action="append",
        type=parse_sealed_range,
        default=[],
        metavar="NAME:START:END",
    )
    result.add_argument("--attempts", type=int, default=5)
    return result


def main() -> int:
    args = parser().parse_args()
    artifact = ArtifactDescriptor(
        source_id=args.source_id,
        revision=args.revision,
        remote_path=args.remote_path,
        url=args.url,
        expected_bytes=args.expected_bytes,
        expected_sha256=args.sha256,
        expected_md5=args.md5,
        expected_etag=args.etag,
        period_start=optional_date(args.period_start),
        period_end_exclusive=optional_date(args.period_end_exclusive),
    )
    guard = SealedRangeGuard(tuple(args.sealed_range))
    store = ContentAddressedStore(args.root, guard=guard)
    result = store.acquire(artifact, retry=RetryPolicy(attempts=args.attempts))
    print(
        json.dumps(
            {
                "download": result.download.to_dict(),
                "audit": result.audit.to_dict(),
                "promotion": result.promotion.to_dict(),
            },
            indent=2,
            sort_keys=True,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
