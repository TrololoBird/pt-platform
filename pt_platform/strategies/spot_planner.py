"""Spot 3-pool accumulation planner without Futures stop-loss (R-23 .. R-25)."""

from __future__ import annotations

import logging
import math
from pathlib import Path
from typing import Any

from pt_platform.core.json_codec import JSONDecodeError, loads
from pt_platform.indicators.common import OHLCVArrays
from pt_platform.indicators.reversal_zones import compute_reversal_zones
from pt_platform.storage.db import ReadOnlyPool
from pt_platform.storage.market_store import load_spot_market_snapshot

LOGGER = logging.getLogger(__name__)


def build_spot_pool_plans(
    db: Path | ReadOnlyPool,
    *,
    capital_usdt: float = 3_000.0,
    pool_weights: tuple[float, float, float] = (0.333, 0.333, 0.334),
    limit: int = 20,
) -> list[dict[str, Any]]:
    """Build 3-pool Spot 1D accumulation allocations strictly without stop-loss (mode=ro)."""
    own_pool = isinstance(db, Path)
    pool = ReadOnlyPool(db) if own_pool else db
    try:
        cap_row = pool.fetchone(
            "SELECT payload_json FROM external_feed_snapshots WHERE feed_key = 'CRYPTOCAP'"
        )
        cap_context: dict[str, Any] = {}
        if cap_row is not None and cap_row[0]:
            try:
                parsed = loads(str(cap_row[0]))
                if isinstance(parsed, dict):
                    cap_context = parsed
            except (JSONDecodeError, ValueError, TypeError):
                LOGGER.warning("Ignoring corrupt CRYPTOCAP snapshot in spot planner")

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
            tranches = []
            for idx, w in enumerate(pool_weights):
                raw_target = (
                    last_close * (1.0 - idx * 0.08)
                    if idx > 0 and macro_floor < last_close
                    else last_close
                )
                tranches.append(
                    {
                        "pool": idx + 1,
                        "weight": w,
                        "allocation_usdt": round(capital_usdt * w, 2),
                        "target_price": float(f"{raw_target:.10g}"),
                    }
                )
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
                    "pools": tranches,
                    "cash_reserve_usdt": reserve_usdt,
                    "cryptocap_supply_stable": cap_context.get("supply_stable"),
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
