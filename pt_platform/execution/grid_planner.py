"""Safe q1 add formula (§5.3) & BE-protected hedge/pyramid admission math."""

from __future__ import annotations

import math

from pt_platform.core.types import Direction


def compute_safe_add_qty(
    *,
    q0: float,
    entry0: float,
    entry1: float,
    guard_price: float,
    direction: Direction,
    fee_in_rate: float,
    fee_out_rate: float,
    funding_paid_usdt: float = 0.0,
) -> float:
    """Exact max safe add quantity q1 keeping net combined equity at P_guard >= 0 (§5.3)."""
    if (
        min(q0, entry0, entry1, guard_price) <= 0.0
        or fee_in_rate < 0.0
        or fee_in_rate >= 1.0
        or fee_out_rate < 0.0
        or fee_out_rate >= 1.0
        or not all(
            math.isfinite(v)
            for v in (
                q0,
                entry0,
                entry1,
                guard_price,
                fee_in_rate,
                fee_out_rate,
                funding_paid_usdt,
            )
        )
    ):
        return 0.0
    if direction == "LONG":
        num = q0 * (guard_price * (1.0 - fee_out_rate) - entry0 * (1.0 + fee_in_rate))
        num -= max(funding_paid_usdt, 0.0)
        den = entry1 * (1.0 + fee_in_rate) - guard_price * (1.0 - fee_out_rate)
    else:
        num = q0 * (entry0 * (1.0 - fee_in_rate) - guard_price * (1.0 + fee_out_rate))
        num -= max(funding_paid_usdt, 0.0)
        den = guard_price * (1.0 + fee_out_rate) - entry1 * (1.0 - fee_in_rate)
    if num <= 0.0 or den <= 0.0:
        return 0.0
    return num / den


def evaluate_hedge_or_pyramid_admission(
    *,
    existing_side: Direction | None,
    existing_in_be: bool,
    new_direction: Direction,
    hedged: bool,
    enable_hedge_on_be: bool,
    combined_risk_usdt: float,
    max_trade_risk_usdt: float,
) -> str:
    """Admit BE-protected hedge (R-44) or risk-bounded pyramid add (R-35)."""
    if existing_side is None:
        return "ALLOW"
    if existing_side != new_direction:
        if hedged and enable_hedge_on_be and existing_in_be:
            return "HEDGE_ALLOW"
        return "HEDGE_BLOCKED"
    if (
        existing_in_be
        and math.isfinite(combined_risk_usdt)
        and combined_risk_usdt >= 0.0
        and math.isfinite(max_trade_risk_usdt)
        and max_trade_risk_usdt > 0.0
        and combined_risk_usdt <= max_trade_risk_usdt + 1e-9
    ):
        return "PYRAMID_ALLOW"
    return "PYRAMID_BLOCKED"
