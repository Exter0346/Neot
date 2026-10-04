"""Small independent oracle for the synthetic causal-panel fixture.

This intentionally does not import the production panel implementation.
"""

from __future__ import annotations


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


def flow_oracle(
    trades: list[tuple[str, float, float]],
) -> dict[str, int | float]:
    buy = [(price, quantity) for side, price, quantity in trades if side == "buy"]
    sell = [(price, quantity) for side, price, quantity in trades if side == "sell"]
    total_quantity = sum(quantity for _, _, quantity in trades)
    return {
        "flow_trade_count": len(trades),
        "flow_buy_count": len(buy),
        "flow_sell_count": len(sell),
        "flow_buy_quantity": sum(quantity for _, quantity in buy),
        "flow_sell_quantity": sum(quantity for _, quantity in sell),
        "flow_signed_quantity": sum(quantity for _, quantity in buy)
        - sum(quantity for _, quantity in sell),
        "flow_total_quantity": total_quantity,
        "flow_total_notional": sum(price * quantity for _, price, quantity in trades),
        "flow_vwap": sum(price * quantity for _, price, quantity in trades) / total_quantity,
        "flow_last_price": trades[-1][1],
    }
