"""Spot 3-pool accumulation planner using 1D/1W support levels (>=20% step, X2 target)."""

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
_FALLBACK_POOL_DROP_RATIO = 0.25


def _spot_support_candidates(
    ohlcv: OHLCVArrays, *, symbol: str, last_close: float, macro_floor: float
) -> list[tuple[float, str]]:
    """Collect untested bullish 1D and 1W structural supports strictly below current price."""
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
    if math.isfinite(macro_floor) and 0.0 < macro_floor < last_close:
        candidates.append((macro_floor, "MACRO_FLOOR"))
    candidates.sort(key=lambda item: -item[0])
    return candidates


def _select_spaced_pool_targets(
    last_close: float, candidates: list[tuple[float, str]], count: int
) -> list[tuple[float, str]]:
    """Pick pool targets enforcing >= 20% spacing between consecutive accumulation zones."""
    selected: list[tuple[float, str]] = [(last_close, "CURRENT_ZONE")]
    for _idx in range(1, count):
        prev_px = selected[-1][0]
        max_next_px = prev_px * (1.0 - _MIN_POOL_DROP_RATIO)
        match = next((c for c in candidates if c[0] <= max_next_px), None)
        if match is not None:
            selected.append(match)
        else:
            selected.append((prev_px * (1.0 - _FALLBACK_POOL_DROP_RATIO), "STEP_25PCT"))
    return selected


def build_spot_pool_plans(
    db: Path | ReadOnlyPool,
    *,
    capital_usdt: float = 3_000.0,
    pool_weights: tuple[float, float, float] = (0.333, 0.333, 0.334),
    limit: int = 20,
    monitoring_denylist: Collection[str] = DEFAULT_MONITORING_DENYLIST,
) -> list[dict[str, Any]]:
    """Build 3-pool Spot 1D/1W accumulation allocations without SL or UTA."""
    own_pool = isinstance(db, Path)
    pool = ReadOnlyPool(db) if own_pool else db
    try:
        inst_rows = pool.fetchall(
            """SELECT symbol, futures_symbol FROM spot_instruments
               WHERE is_active = 1 ORDER BY symbol;""",
        )
        if not inst_rows or capital_usdt <= 0.0 or not math.isfinite(capital_usdt):
            return []
        if (
            len(pool_weights) != 3
            or any((not math.isfinite(w)) or w <= 0.0 for w in pool_weights)
            or sum(pool_weights) > 1.0 + 1e-6
        ):
            return []

        w_sum = sum(pool_weights)
        reserve_usdt = round(max(0.0, 1.0 - w_sum) * capital_usdt, 2)
        plans: list[dict[str, Any]] = []
        for r in inst_rows:
            sym = str(r["symbol"])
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
            supports = _spot_support_candidates(
                ohlcv, symbol=sym, last_close=last_close, macro_floor=macro_floor
            )
            targets = _select_spaced_pool_targets(last_close, supports, len(pool_weights))
            tranches: list[dict[str, Any]] = []
            total_qty = 0.0
            total_alloc = 0.0
            for idx, (w, (raw_target, source)) in enumerate(
                zip(pool_weights, targets, strict=True)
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
                if t_px > 0.0:
                    total_qty += alloc / t_px
                    total_alloc += alloc
            avg_entry = total_alloc / total_qty if total_qty > 0.0 else last_close
            plans.append(
                {
                    "symbol": sym,
                    "futures_symbol": r["futures_symbol"],
                    "status": rev.status,
                    "last_close": last_close,
                    "macro_floor": macro_floor,
                    "drawdown_pct": round(drawdown, 2),
                    "capitulation": round(float(rev.capitulation_index[-1]), 2),
                    "sl_price": None,
                    "horizon": "MACRO_HOLD",
                    "margin_mode": "SPOT_ISOLATED_NO_UTA",
                    "avg_entry_price": float(f"{avg_entry:.10g}"),
                    "target_x2_price": float(f"{(2.0 * avg_entry):.10g}"),
                    "take_profit_50pct_free_coins": True,
                    "pools": tranches,
                    "cash_reserve_usdt": reserve_usdt,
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
