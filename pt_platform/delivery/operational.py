"""Read-only level context. No order admission or price adjustments."""

from __future__ import annotations

import math
import time
from functools import lru_cache

import numpy as np

from pt_platform.core.types import TF_MS, Timeframe, is_timeframe
from pt_platform.delivery.schemas import (
    LiquidityZoneDto,
    LiveSignalDto,
    OperationalFields,
    ProfileDiagnostic,
)
from pt_platform.indicators.accumulation import _tick_aligned_edges, volume_histogram
from pt_platform.indicators.common import OHLCVArrays, atr_wilder
from pt_platform.indicators.liquidity_detector import LiquidityZone
from pt_platform.indicators.neon_channel import compute_neon_channel
from pt_platform.storage.db import ReadOnlyPool
from pt_platform.storage.market_store import load_market_snapshot, load_spot_market_snapshot
from pt_platform.strategies.higher_timeframes import _TF_NEXT, cached_summary

_KERNEL = np.exp(-0.5 * (np.arange(-8, 9) / 2) ** 2)


def diagnose(volumes: np.ndarray, poc: int) -> ProfileDiagnostic:
    """Report Gaussian mode displacement in rows, retaining the FRVP tie rule."""
    n = len(volumes)
    peak = volumes[poc]
    smooth = np.convolve(volumes, _KERNEL, mode="full")[8 : 8 + n]
    modes = np.flatnonzero(np.isclose(smooth, smooth.max(), rtol=1e-10, atol=0))
    shift = int(np.min(np.abs(modes - poc)))
    padded = np.pad(volumes, 1, constant_values=0)
    peaks = np.flatnonzero(
        (volumes >= 0.8 * peak) & (volumes >= padded[:-2]) & (volumes >= padded[2:])
    )
    bimodal = False
    if n >= 12 and peak > 0:
        for other in peaks:
            if abs(other - poc) >= 5:
                lo, hi = sorted((poc, other))
                if volumes[lo : hi + 1].min() <= 0.9 * min(peak, volumes[other]):
                    bimodal = True
                    break
    base = max(volumes[: poc + 1].min(), volumes[poc:].min())
    return ProfileDiagnostic(
        bins_count=n,
        is_bimodal=bimodal,
        kde_shift_bins=shift,
        prominence=float((peak - base) / peak) if peak > 0 else 0.0,
    )


def weekend_majority(start: int, end: int, step: int) -> bool:
    # Unix epoch was Thursday. Count bar opens (UTC) including both endpoints.
    count = (end - start) // step + 1
    return (
        count > 0
        and sum(((start + i * step) // 86_400_000 + 3) % 7 >= 5 for i in range(count)) * 2 > count
    )


def channel_position(price: float, lower: float, upper: float) -> str:
    if not (math.isfinite(lower) and math.isfinite(upper) and upper > lower):
        return "UNKNOWN"
    pos = (price - lower) / (upper - lower)
    if pos < 0 or pos > 1:
        return "OUTSIDE"
    return "MIDDLE" if 0.35 <= pos <= 0.65 else "BOUNDARY"


def classify(
    level: OperationalFields,
    *,
    limit: float = 5.0,
    active: bool = True,
    touched: bool = False,
    early: bool = False,
    counter: bool = False,
) -> None:
    reasons = []
    if not active:
        reasons.append("Инструмент неактивен")
    if level.distance_atr is None:
        reasons.append("Нет дистанции")
    elif level.distance_atr > limit:
        reasons.append(f"Дальше {limit:g} ATR")
    if touched:
        reasons.append("Касание VA")
    if early:
        reasons.append("Ранний ПП")
    mapped = bool(reasons)
    if level.is_weekend_structure:
        reasons.append("Выходные")
    if level.neon_zone_pos == "MIDDLE":
        reasons.append("Медиана канала")
    diag = level.profile_diag
    if diag:
        if diag.is_bimodal:
            reasons.append("Два пика")
        if diag.kde_shift_bins >= 5:
            reasons.append("Сдвиг KDE")
        if diag.bins_count < 12:
            reasons.append("Мало рядов")
    if counter:
        reasons.append("Контртренд")
    level.operational_tier = "MAP_ONLY" if mapped else "ALERT_YELLOW" if reasons else "WORKABLE"
    level.tier_reasons = reasons


def _measure(
    level: OperationalFields,
    price: float,
    reference: float,
    atr: float,
    elapsed: int,
    step: int,
) -> None:
    level.atr_price = atr if atr > 0 else None
    level.distance_atr = abs(price - reference) / atr if price > 0 and atr > 0 else None
    level.age_hours = round(max(0, elapsed) / 3_600_000, 2)
    level.age_bars = max(0, elapsed) // step


class OperationalContext:
    """Bounded, per-runtime memoization of closed-bar inputs and compact diagnostics."""

    def __init__(self, db: ReadOnlyPool) -> None:
        self.db = db
        self.formation = lru_cache(maxsize=2048)(self._formation)
        self.current = lru_cache(maxsize=1024)(self._current)

    def _current(self, symbol: str, tf: Timeframe, last_ts: int) -> tuple[float, float]:
        rows = self.db.fetchall(
            """SELECT high,low,close FROM candles WHERE symbol=? AND tf=? AND open_ts<=?
               ORDER BY open_ts DESC LIMIT 500""",
            (symbol, tf, last_ts),
        )
        if not rows:
            return 0.0, 0.0
        high, low, close = np.asarray(rows[::-1], dtype=float).T
        return float(close[-1]), float(atr_wilder(high, low, close)[-1])

    def _formation(
        self,
        symbol: str,
        tf: Timeframe,
        start: int,
        end: int,
        confirmed: int,
        poc: float,
        source: str,
        tick: float,
        spot: bool,
        _revision: int,
    ) -> tuple[str, ProfileDiagnostic | None]:
        """Only use bars through confirmation, even for a historical plan."""
        snap = (
            load_spot_market_snapshot(self.db, symbol, limit=160, as_of_open_ts=confirmed)
            if spot
            else load_market_snapshot(
                self.db,
                symbol,
                tf,
                limit=160,
                include_oi=False,
                include_force_orders=False,
                as_of_open_ts=confirmed,
            )
        )
        if snap is None:
            return "UNKNOWN", None
        bars = OHLCVArrays.from_snapshot(snap, include_oi=False)
        position = "UNKNOWN"
        if len(bars) >= 60 and bars.open_ts[-1] == confirmed:
            neon = compute_neon_channel(bars)
            position = channel_position(
                poc, float(neon.lower_outer[-1]), float(neon.upper_outer[-1])
            )
        if not is_timeframe(source):
            return position, None
        i = int(np.searchsorted(bars.open_ts, start))
        j = int(np.searchsorted(bars.open_ts, end, side="right"))
        if i >= j or bars.open_ts[i] != start or bars.open_ts[j - 1] != end:
            return position, None
        if np.any(np.diff(bars.open_ts[i:j]) != TF_MS[tf]):
            return position, None
        high, low, volume = bars.high[i:j], bars.low[i:j], bars.volume[i:j]
        bottom, top = float(low.min()), float(high.max())
        if source != tf:
            stop = end + TF_MS[tf]
            rows = self.db.fetchall(
                """SELECT open_ts, high, low, volume FROM candles WHERE symbol=? AND tf=?
                   AND open_ts>=? AND open_ts<? AND close_ts<? ORDER BY open_ts""",
                (symbol, source, start, stop, stop),
            )
            if not rows or len(rows) * TF_MS[source] != stop - start:
                return position, None
            native_volume = float(volume.sum())
            times, high, low, volume = np.asarray(rows, dtype=float).T
            if native_volume > 0 and abs(volume.sum() - native_volume) > 0.02 * native_volume:
                return position, None
            if times[0] != start or np.any(np.diff(times) != TF_MS[source]):
                return position, None
        edges = _tick_aligned_edges(bottom, top, 64, tick)
        hist, row = volume_histogram(high, low, volume, edges)
        expected = min(top, max(bottom, float((edges[row] + edges[row + 1]) / 2)))
        if hist[row] <= 0 or not math.isclose(poc, expected, rel_tol=1e-9):
            return position, None
        return position, diagnose(hist, row)

    def plan(self, plan: LiveSignalDto, limit: float, now: int) -> None:
        tf = plan.tf
        if not is_timeframe(tf):
            return
        row = self.db.fetchone(
            """SELECT i.tick_size,i.is_active,q.last_price,
                  (SELECT max(open_ts) FROM candles WHERE symbol=i.symbol AND tf=?) AS last_ts
               FROM instruments i LEFT JOIN latest_quotes q USING(symbol) WHERE i.symbol=?""",
            (tf, plan.symbol),
        )
        meta = plan.meta
        close, atr = (0.0, 0.0)
        if row and row["last_ts"] is not None:
            close, atr = self.current(plan.symbol, tf, int(row["last_ts"]))
        price = float(row["last_price"] or close) if row else close
        _measure(
            plan,
            price,
            plan.entry_price,
            atr or float(meta.get("atr") or 0),
            now - plan.created_at_ms,
            TF_MS[tf],
        )
        parts = str(meta.get("zone_id", "")).rsplit(":", 2)
        if len(parts) == 3 and parts[-2].isdigit() and parts[-1].isdigit():
            start, confirmed = int(parts[-2]), int(parts[-1])
            end = start if meta.get("kind") == "PP" else confirmed - TF_MS[tf]
            if start <= end and confirmed <= plan.strategy_bar_ts:
                plan.is_weekend_structure = weekend_majority(start, end, TF_MS[tf])
                source = "" if meta.get("kind") == "PP" else str(meta.get("volume_source_tf", tf))
                plan.neon_zone_pos, plan.profile_diag = self.formation(
                    plan.symbol,
                    tf,
                    start,
                    end,
                    confirmed,
                    float(meta.get("zone_poc") or plan.entry_price),
                    source,
                    float(row["tick_size"]) if row else 0.0,
                    False,
                    now // 300_000,
                )
        classify(
            plan,
            limit=limit,
            active=bool(row and row["is_active"]),
            counter=meta.get("trend_alignment") == "COUNTER",
        )

    def zones(
        self,
        symbol: str,
        tf: Timeframe,
        spot: bool,
        bars: OHLCVArrays,
        levels: list[LiquidityZoneDto],
        zones: tuple[LiquidityZone, ...],
        limit: float,
    ) -> None:
        if not levels:
            return
        row = self.db.fetchone(
            """SELECT is_active FROM spot_instruments WHERE symbol=? OR futures_symbol=?"""
            if spot
            else """SELECT i.is_active,i.tick_size,q.last_price FROM instruments i
                    LEFT JOIN latest_quotes q USING(symbol) WHERE i.symbol=?""",
            (symbol, symbol) if spot else (symbol,),
        )
        price = float(bars.close[-1])
        tick = 0.0
        if row and not spot:
            price = float(row["last_price"] or price)
            tick = float(row["tick_size"])
        atr = float(atr_wilder(bars.high, bars.low, bars.close)[-1])
        last = int(bars.open_ts[-1])
        trend = "NEUTRAL"
        if not spot:
            ctx = cached_summary(self.db, symbol, tf, last + TF_MS[tf] - 1, price)
            trend = next(
                (f.get("structural_trend") for f in ctx["frames"] if f["tf"] == _TF_NEXT.get(tf)),
                "NEUTRAL",
            )
        by_id = {z.zone_id: z for z in zones}
        for level in levels:
            z = by_id[level.zone_id]
            _measure(level, price, z.poc, atr, last - z.confirmed_ts, TF_MS[tf])
            level.is_weekend_structure = weekend_majority(z.start_ts, z.end_ts, TF_MS[tf])
            level.neon_zone_pos, level.profile_diag = self.formation(
                symbol,
                tf,
                z.start_ts,
                z.end_ts,
                z.confirmed_ts,
                z.poc,
                z.volume_source_tf if z.kind != "PP" else "",
                tick,
                spot,
                int(time.time()) // 300,
            )
            classify(
                level,
                limit=limit,
                active=bool(row and row["is_active"]),
                touched=z.first_touch_idx is not None,
                early=z.construct == "PP_EARLY",
                counter=trend in ("BULL", "BEAR") and z.direction != trend,
            )
