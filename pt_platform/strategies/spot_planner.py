"""Spot accumulation planner using real untested 1D/1W support levels (>=20% step, X2 target)."""

from __future__ import annotations

import math
from collections.abc import Collection
from pathlib import Path
from typing import Any

from pt_platform.config import DEFAULT_MONITORING_DENYLIST, is_symbol_in_monitoring_denylist
from pt_platform.indicators.common import OHLCVArrays
from pt_platform.indicators.liquidity_detector import compute_liquidity_detector
from pt_platform.indicators.profile_context import closed_weeks
from pt_platform.indicators.reversal_zones import compute_reversal_zones
from pt_platform.storage.db import ReadOnlyPool
from pt_platform.storage.market_store import load_spot_market_snapshot

_MIN_POOL_DROP_RATIO = 0.20


def _spot_support_candidates(
    ohlcv: OHLCVArrays, *, symbol: str, last_close: float
) -> list[tuple[float, str]]:
    """Collect real untested bullish 1D/1W structural supports strictly below current price."""
    candidates: list[tuple[float, str]] = []
    liq_1d = compute_liquidity_detector(ohlcv, market="spot", symbol=symbol, tf="1d")
    for z in liq_1d.zones:
        if (
            z.direction == "BULL"
            and z.state in ("ACTIVE", "TRAP", "DOUBLE_TRAP")
            and z.first_touch_idx is None
            and z.kind != "WICK_REJECTION"
            and z.construct != "PP_EARLY"
        ):
            lvl = z.poc if z.kind != "PP" else z.top
            if math.isfinite(lvl) and 0.0 < lvl < last_close:
                candidates.append((lvl, f"1D_{z.kind}"))
    weeks = closed_weeks(ohlcv)
    if len(weeks) >= 4:
        liq_1w = compute_liquidity_detector(weeks, market="spot", symbol=symbol, tf="1w")
        for z in liq_1w.zones:
            if (
                z.direction == "BULL"
                and z.state in ("ACTIVE", "TRAP", "DOUBLE_TRAP")
                and z.first_touch_idx is None
                and z.kind != "WICK_REJECTION"
                and z.construct != "PP_EARLY"
            ):
                lvl = z.poc if z.kind != "PP" else z.top
                if math.isfinite(lvl) and 0.0 < lvl < last_close:
                    candidates.append((lvl, f"1W_{z.kind}"))
    candidates.sort(key=lambda item: -item[0])
    return candidates


def _select_spaced_pool_targets(
    candidates: list[tuple[float, str]], count: int
) -> list[tuple[float, str]]:
    """Pick ONLY real structural supports enforcing >= 20% spacing (no fake step fallback)."""
    if not candidates or count <= 0:
        return []
    selected: list[tuple[float, str]] = [candidates[0]]
    while len(selected) < count:
        prev_px = selected[-1][0]
        max_next_px = prev_px * (1.0 - _MIN_POOL_DROP_RATIO)
        match = next((c for c in candidates if c[0] <= max_next_px), None)
        if match is None:
            break
        selected.append(match)
    return selected


def build_spot_pool_plans(
    db: Path | ReadOnlyPool,
    *,
    capital_usdt: float = 3_000.0,
    pool_weights: tuple[float, float, float] = (0.333, 0.333, 0.334),
    limit: int = 20,
    bingx_only: bool = False,
    monitoring_denylist: Collection[str] = DEFAULT_MONITORING_DENYLIST,
) -> list[dict[str, Any]]:
    """Build Spot 1D/1W accumulation allocations strictly from real supports (no SL or UTA)."""
    own_pool = isinstance(db, Path)
    pool = ReadOnlyPool(db) if own_pool else db
    try:
        inst_rows = pool.fetchall(
            """SELECT s.symbol, s.futures_symbol FROM spot_instruments s
               WHERE s.is_active = 1 AND (? = 0 OR EXISTS (
                   SELECT 1 FROM instruments i WHERE i.symbol = s.futures_symbol
                   AND i.is_active = 1 AND (i.tradable_on_bingx = 1 OR i.tradable_on_bingx_live = 1)
               )) ORDER BY s.symbol;""",
            (bingx_only,),
        )
        if not inst_rows or capital_usdt <= 0.0 or not math.isfinite(capital_usdt):
            return []
        if (
            len(pool_weights) != 3
            or any((not math.isfinite(w)) or w <= 0.0 for w in pool_weights)
            or sum(pool_weights) > 1.0 + 1e-6
        ):
            return []

        plans: list[dict[str, Any]] = []
        for r in inst_rows:
            rd: dict[str, Any] = dict(r)
            sym = str(rd["symbol"])
            if is_symbol_in_monitoring_denylist(sym, monitoring_denylist):
                continue
            snap = load_spot_market_snapshot(pool, sym)
            if snap is None or snap.n_bars < 60:
                continue
            ohlcv = OHLCVArrays.from_snapshot(snap, include_oi=False)
            rev = compute_reversal_zones(ohlcv)
            last_close = float(ohlcv.close[-1])
            macro_floor = float(rev.macro_floor[-1])
            if not math.isfinite(last_close) or not math.isfinite(macro_floor) or last_close <= 0:
                continue
            accum = bool(rev.accumulation_bar[-1])
            regime = rev.regime
            drawdown = float(rev.drawdown_pct[-1])
            if (
                not accum
                and regime not in ("RECLAIM", "NEAR_FLOOR", "BELOW_FLOOR")
                and drawdown < 25.0
            ):
                continue
            supports = _spot_support_candidates(ohlcv, symbol=sym, last_close=last_close)
            targets = _select_spaced_pool_targets(supports, len(pool_weights))
            if not targets:
                continue
            tranches: list[dict[str, Any]] = []
            total_qty = 0.0
            total_alloc = 0.0
            used_weight = 0.0
            for idx, (w, (raw_target, source)) in enumerate(
                zip(pool_weights, targets, strict=False)
            ):
                alloc = round(capital_usdt * w, 2)
                t_px = float(f"{raw_target:.10g}")
                tranches.append(
                    {
                        "pool": idx + 1,
                        "weight": w,
                        "allocation_usdt": alloc,
                        "target_price": t_px,
                        "level_source": source,
                    }
                )
                used_weight += w
                if t_px > 0.0:
                    total_qty += alloc / t_px
                    total_alloc += alloc
            first_entry = float(tranches[0]["target_price"])
            avg_all_filled = total_alloc / total_qty if total_qty > 0.0 else first_entry
            reserve_usdt = round(max(0.0, capital_usdt - total_alloc), 2)
            reserve_pct = round(max(0.0, 1.0 - used_weight) * 100.0, 2)
            plan_status = (
                rev.status if len(targets) == len(pool_weights) else "NO_DEEPER_STRUCTURAL_LEVELS"
            )
            plans.append(
                {
                    "symbol": sym,
                    "futures_symbol": rd["futures_symbol"],
                    "status": plan_status,
                    "last_close": last_close,
                    "macro_floor": macro_floor,
                    "drawdown_pct": round(drawdown, 2),
                    "capitulation": round(float(rev.capitulation_index[-1]), 2),
                    "sl_price": None,
                    "horizon": "MACRO_HOLD",
                    "margin_mode": "SPOT_ISOLATED_NO_UTA",
                    "avg_entry_price": float(f"{first_entry:.10g}"),
                    "avg_entry_all_filled": float(f"{avg_all_filled:.10g}"),
                    "target_x2_price": float(f"{(2.0 * first_entry):.10g}"),
                    "target_x2_avg_price": float(f"{(2.0 * avg_all_filled):.10g}"),
                    "take_profit_50pct_free_coins": True,
                    "pools": tranches,
                    "cash_reserve_usdt": reserve_usdt,
                    "cash_reserve_pct": reserve_pct,
                }
            )
        plans.sort(
            key=lambda p: (
                -float(p["capitulation"]),
                -float(p["drawdown_pct"]),
                str(p["symbol"]),
            )
        )
        return plans[: max(limit, 0)]
    finally:
        if own_pool:
            pool.close()
