"""Small independent reference algorithms for causal FLOW/L2 tests."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from itertools import pairwise


def flow_oracle(rows: list[dict[str, object]]) -> list[dict[str, object]]:
    """Deduplicate by stream/trade ID and sort without production helpers."""

    unique: dict[tuple[str, str, str], dict[str, object]] = {}
    for row in rows:
        identity = (str(row["exchange"]), str(row["symbol"]), str(row["trade_id"]))
        economic = (
            int(row["timestamp_ns"]),
            str(row["side"]),
            Decimal(str(row["price"])),
            Decimal(str(row["quantity"])),
        )
        prior = unique.get(identity)
        if prior is not None:
            prior_economic = (
                int(prior["timestamp_ns"]),
                str(prior["side"]),
                Decimal(str(prior["price"])),
                Decimal(str(prior["quantity"])),
            )
            if prior_economic != economic:
                raise ValueError("conflicting duplicate")
            continue
        unique[identity] = row
    return sorted(
        unique.values(),
        key=lambda row: (
            int(row["timestamp_ns"]),
            int(row["sequence"]),
            int(row["source_order"]),
            str(row["trade_id"]),
        ),
    )


def apply_book_oracle(
    bids: dict[str, str],
    asks: dict[str, str],
    updates: list[tuple[str, str, str]],
) -> tuple[list[tuple[Decimal, Decimal]], list[tuple[Decimal, Decimal]]]:
    """Apply set/delete updates using an independent Decimal dictionary model."""

    bid_book = {Decimal(price): Decimal(quantity) for price, quantity in bids.items()}
    ask_book = {Decimal(price): Decimal(quantity) for price, quantity in asks.items()}
    for side, raw_price, raw_quantity in updates:
        book = bid_book if side == "bid" else ask_book
        price = Decimal(raw_price)
        quantity = Decimal(raw_quantity)
        if quantity == 0:
            book.pop(price, None)
        else:
            book[price] = quantity
    if not bid_book or not ask_book or max(bid_book) >= min(ask_book):
        raise ValueError("unavailable book")
    return (
        sorted(bid_book.items(), reverse=True),
        sorted(ask_book.items()),
    )


def exact_band_oracle(
    bids: list[tuple[str, str]],
    asks: list[tuple[str, str]],
    band_bps: int,
) -> tuple[int, int, Decimal, Decimal]:
    parsed_bids = [(Decimal(price), Decimal(quantity)) for price, quantity in bids]
    parsed_asks = [(Decimal(price), Decimal(quantity)) for price, quantity in asks]
    best_bid = max(price for price, _ in parsed_bids)
    best_ask = min(price for price, _ in parsed_asks)
    scale = Decimal(band_bps) * (best_bid + best_ask)
    selected_bids = [
        (price, quantity)
        for price, quantity in parsed_bids
        if Decimal(20_000) * (best_bid - price) <= scale
    ]
    selected_asks = [
        (price, quantity)
        for price, quantity in parsed_asks
        if Decimal(20_000) * (price - best_ask) <= scale
    ]
    return (
        len(selected_bids),
        len(selected_asks),
        sum((quantity for _, quantity in selected_bids), Decimal(0)),
        sum((quantity for _, quantity in selected_asks), Decimal(0)),
    )


Levels = tuple[tuple[str, str], ...]


@dataclass(frozen=True)
class BookRow:
    """One source message in plain terms, without any production type."""

    order: int
    kind: str
    event_ns: int
    receive_ns: int | None = None
    sequence: int | str | None = None
    previous: int | str | None = None
    bids: Levels = ()
    asks: Levels = ()
    updates: tuple[tuple[str, str, str], ...] = ()
    usable: bool = True

    @property
    def known_ns(self) -> int:
        return self.event_ns if self.receive_ns is None else max(self.event_ns, self.receive_ns)


@dataclass(frozen=True)
class OracleBook:
    bids: list[tuple[Decimal, Decimal]]
    asks: list[tuple[Decimal, Decimal]]
    proven: bool


def _number(sequence: int | str | None) -> int | None:
    if isinstance(sequence, str):
        digits = sequence.removeprefix("-")
        return int(sequence) if digits.isascii() and digits.isdigit() else None
    return sequence


def _same(left: int | str | None, right: int | str | None) -> bool:
    if _number(left) is not None or _number(right) is not None:
        return _number(left) == _number(right)
    return left == right


def _sort_key(row: BookRow) -> tuple[int, int, int, str, int]:
    number = _number(row.sequence)
    if number is not None:
        return row.known_ns, 0, number, "", row.order
    if row.sequence is not None:
        return row.known_ns, 1, 0, str(row.sequence), row.order
    return row.known_ns, 2, 0, "", row.order


def _link(left: BookRow, right: BookRow) -> str:
    """Classify one step of a chain as broken, unproven, or proven by its sequences."""

    if left.sequence is None:
        return "unproven"
    if right.previous is not None and not _same(right.previous, left.sequence):
        return "broken"
    if right.sequence is None:
        return "unproven"
    if _same(left.sequence, right.sequence):
        return "broken"
    before, after = _number(left.sequence), _number(right.sequence)
    if before is not None and after is not None:
        if after < before or (right.previous is None and after - before != 1):
            return "broken"
        return "proven"
    return "unproven" if right.previous is None else "proven"


def _repeats(left: BookRow, right: BookRow) -> bool:
    return (
        left.kind == right.kind == "delta"
        and right.usable
        and left.sequence is not None
        and _same(left.sequence, right.sequence)
        and _same(left.previous, right.previous)
        and left.updates == right.updates
    )


def _replay(chain: list[BookRow]) -> OracleBook | None:
    """Rebuild a book from its snapshot, applying every later update of the chain."""

    links = [_link(left, right) for left, right in pairwise(chain)]
    if "broken" in links:
        return None
    updates = [update for row in chain[1:] for update in row.updates]
    try:
        bids, asks = apply_book_oracle(dict(chain[0].bids), dict(chain[0].asks), updates)
    except ValueError:
        return None
    return OracleBook(bids, asks, chain[0].sequence is not None and "unproven" not in links)


def book_oracle(rows: list[BookRow]) -> list[OracleBook | None]:
    """Return the usable book after each row in knowledge order, or ``None``.

    Every state is recomputed from the last valid snapshot, so nothing is carried between rows
    except the chain itself, its latest exchange time, and the numeric sequences published under
    the current numbering.
    """

    chain: list[BookRow] = []
    times: list[int] = []
    published: list[int] = []
    result: list[OracleBook | None] = []
    for row in sorted(rows, key=_sort_key):
        number = _number(row.sequence)
        late = bool(chain) and row.receive_ns is not None and row.event_ns < max(times)
        if chain and _repeats(chain[-1], row):
            result.append(result[-1])
            continue
        if row.kind == "snapshot":
            rollback = number is not None and any(number < earlier for earlier in published)
            numbered = bool(chain) and None not in (number, _number(chain[-1].sequence))
            chain = [] if rollback or (late and not numbered) else [row]
        elif row.kind == "delta":
            unproven = bool(chain) and _link(chain[-1], row) == "unproven"
            chain = [*chain, row] if chain and not (late and unproven) else []
        else:
            chain = []
            if row.kind == "reset":
                published = []
        book = _replay(chain) if chain and row.usable else None
        times.append(row.event_ns)
        if book is None:
            chain, times = [], []
        elif number is not None:
            published.append(number)
        result.append(book)
    return result
