"""Small independent oracle for the synthetic causal-panel fixture.

This intentionally does not import the production panel implementation.
"""

from __future__ import annotations

from dataclasses import dataclass
from fractions import Fraction


def top_of_book_oracle(
    *,
    decision_time_ns: int,
    event_time_ns: int,
    best_bid: float,
    best_ask: float,
    bid_quantity: float,
    ask_quantity: float,
) -> dict[str, float]:
    midpoint = (best_bid + best_ask) / 2.0
    return {
        "l2_age_ms": (decision_time_ns - event_time_ns) / 1_000_000.0,
        "l2_best_bid": best_bid,
        "l2_best_ask": best_ask,
        "l2_mid_price": midpoint,
        "l2_spread_bps": (best_ask - best_bid) / midpoint * 10_000.0,
        "l2_top_bid_quantity": bid_quantity,
        "l2_top_ask_quantity": ask_quantity,
        "l2_top_imbalance": (bid_quantity - ask_quantity) / (bid_quantity + ask_quantity),
    }


@dataclass(frozen=True)
class TradeRow:
    """One row of a trade feed.

    ``kind`` is ``trade``, ``bad`` (a row its source rejects), ``down`` (the feed was silent, no
    sequence), or ``gap`` (a declared loss). Prices and quantities are decimal text, as an
    exchange sends them.
    """

    known_ns: int
    order: int
    kind: str = "trade"
    trade_id: str = ""
    side: str = "buy"
    price: str = "1"
    quantity: str = "1"
    sequence: int | None = None
    previous: int | None = None


def _link(rows: list[TradeRow], index: int) -> str:
    """Compare a trade with the last row before it that holds a place in the sequence."""

    row = rows[index]
    places = [other.sequence for other in rows[:index] if other.kind != "down"]
    if not places or places[-1] is None:
        return "unknown"
    if row.previous is not None:
        follows = row.previous == places[-1] and row.sequence > places[-1]
        return "linked" if follows else "broken"
    return "linked" if row.sequence == places[-1] + 1 else "unknown"


def _was_down(rows: list[TradeRow], index: int) -> bool:
    """Tell whether the feed was reported down since the last good trade."""

    for other in reversed(rows[:index]):
        if other.kind in {"down", "gap"}:
            return True
        if other.kind == "trade":
            return False
    return False


def flow_window_oracle(
    rows: list[TradeRow],
    *,
    start_ns: int,
    end_ns: int,
    multiplier: str | None,
    inverse: bool = False,
) -> dict[str, bool | int | float | None]:
    """Recompute one decision from scratch, using only the rows known before *end_ns*.

    Trade IDs must be unique: removing duplicates is outside this oracle.
    """

    known = sorted(
        (row for row in rows if row.known_ns < end_ns),
        key=lambda row: (row.known_ns, row.sequence is None, row.sequence or 0, row.order),
    )
    inside = [index for index, row in enumerate(known) if row.known_ns >= start_ns]
    trades = [index for index in inside if known[index].kind == "trade"]
    links = {index: _link(known, index) for index in trades}
    accounted = len(trades) == len(inside) and not any(
        links[index] == "broken" or (links[index] == "unknown" and _was_down(known, index))
        for index in trades
    )
    names = (
        "trade_count buy_count sell_count buy_quantity sell_quantity signed_quantity "
        "total_quantity total_notional vwap last_price"
    )
    result: dict[str, bool | int | float | None] = {f"flow_{name}": None for name in names.split()}
    result.update(flow_available=False, flow_ready=False, flow_notional_available=False)
    if not trades or not accounted:
        return result

    first = known[trades[0]]
    opens_record = trades[0] == 0 and first.sequence is not None and first.known_ns == start_ns
    fills = [
        (Fraction(known[index].price), Fraction(known[index].quantity), known[index].side)
        for index in trades
    ]
    buy = [quantity for _, quantity, side in fills if side == "buy"]
    sell = [quantity for _, quantity, side in fills if side == "sell"]
    # A linear contract is worth quantity * price; an inverse one is worth a fixed quote amount.
    quote = sum(quantity if inverse else quantity * price for price, quantity, _ in fills)
    base = sum(quantity / price if inverse else quantity for price, quantity, _ in fills)
    result.update(
        flow_available=True,
        flow_ready=all(
            links[index] == "linked" or (index == 0 and opens_record) for index in trades
        ),
        flow_notional_available=multiplier is not None,
        flow_trade_count=len(trades),
        flow_buy_count=len(buy),
        flow_sell_count=len(sell),
        flow_buy_quantity=float(sum(buy)),
        flow_sell_quantity=float(sum(sell)),
        flow_signed_quantity=float(sum(buy) - sum(sell)),
        flow_total_quantity=float(sum(buy) + sum(sell)),
        flow_total_notional=None if multiplier is None else float(quote * Fraction(multiplier)),
        flow_vwap=float(quote / base),
        flow_last_price=float(fills[-1][0]),
    )
    return result
