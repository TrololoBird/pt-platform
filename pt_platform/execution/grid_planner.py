"""Multi-order grid sizing, safe q1 add formula (§5.3), & BE-protected hedge/pyramid math."""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass

from pt_platform.core.types import Direction, GridWeightingMode


@dataclass(frozen=True, slots=True)
class GridAllocation:
    """Single entry leg allocation with exact risk and notional contributions."""

    leg: int
    price: float
    qty: float
    notional_usdt: float
    risk_usdt: float


def compute_grid_allocations(
    *,
    legs: Sequence[Mapping[str, float | int]],
    sl_price: float,
    direction: Direction,
    total_risk_usdt: float,
    round_trip_cost_rate: float,
    stop_slippage_rate: float,
    weighting_mode: GridWeightingMode,
) -> list[GridAllocation]:
    """Compute grid leg quantities under 'equal_risk' vs 'notional_asymmetric' (non-equivalent)."""
    if (
        not legs
        or not math.isfinite(sl_price)
        or sl_price <= 0.0
        or not math.isfinite(total_risk_usdt)
        or total_risk_usdt <= 0.0
        or not math.isfinite(round_trip_cost_rate)
        or round_trip_cost_rate < 0.0
        or not math.isfinite(stop_slippage_rate)
        or stop_slippage_rate < 0.0
        or stop_slippage_rate >= 1.0
    ):
        return []
    sign = 1 if direction == "LONG" else -1
    eff_sl = sl_price * (1.0 - sign * stop_slippage_rate)
    risk_per_unit: list[float] = []
    prices: list[float] = []
    weights: list[float] = []
    for item in legs:
        p = float(item["price"])
        raw_w = item.get("weight", 1.0)
        if isinstance(raw_w, bool):
            return []
        w = float(raw_w)
        if (
            not math.isfinite(p)
            or p <= 0.0
            or sign * (p - sl_price) <= 0.0
            or not math.isfinite(w)
            or w <= 0.0
        ):
            return []
        per_unit = abs(p - eff_sl) + p * round_trip_cost_rate
        if per_unit <= 0.0 or not math.isfinite(per_unit):
            return []
        prices.append(p)
        risk_per_unit.append(per_unit)
        weights.append(w)

    k = len(prices)
    if weighting_mode == "equal_risk":
        leg_risk = total_risk_usdt / k
        allocs: list[GridAllocation] = []
        for idx in range(k):
            qty = leg_risk / risk_per_unit[idx]
            allocs.append(
                GridAllocation(
                    leg=idx + 1,
                    price=prices[idx],
                    qty=qty,
                    notional_usdt=qty * prices[idx],
                    risk_usdt=qty * risk_per_unit[idx],
                )
            )
        return allocs

    w_sum = sum(weights)
    if w_sum <= 0.0:
        return []
    norm_w = [w / w_sum for w in weights]
    # Total loss per unit of aggregate notional N: sum(norm_w[i] * risk_per_unit[i] / prices[i]).
    loss_per_dollar = sum(norm_w[i] * (risk_per_unit[i] / prices[i]) for i in range(k))
    if loss_per_dollar <= 0.0:
        return []
    total_notional = total_risk_usdt / loss_per_dollar
    return [
        GridAllocation(
            leg=i + 1,
            price=prices[i],
            qty=(total_notional * norm_w[i]) / prices[i],
            notional_usdt=total_notional * norm_w[i],
            risk_usdt=((total_notional * norm_w[i]) / prices[i]) * risk_per_unit[i],
        )
        for i in range(k)
    ]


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
