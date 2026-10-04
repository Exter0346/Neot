"""Small independent reference algorithms for causal FLOW/L2 tests."""

from __future__ import annotations

from decimal import Decimal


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
