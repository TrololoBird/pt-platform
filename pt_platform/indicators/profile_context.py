"""Causal context. Only completely closed native bars enter these calculations."""

from typing import NamedTuple

import numpy as np

from pt_platform.indicators.common import BoolArr, FloatArr, OHLCVArrays, rolling_mean


class CourseFactors(NamedTuple):
    ma200: FloatArr
    ema200: FloatArr
    upper: FloatArr
    lower: FloatArr
    squeeze: BoolArr
    width: FloatArr
    width_percentile: FloatArr


def _ema_sma_seed(close: FloatArr, period: int) -> FloatArr:
    """Causal EMA seeded with SMA(period) at index period - 1 to dampen bar-0 outlier jumps."""
    out = np.full(len(close), np.nan, dtype=np.float64)
    if len(close) < period:
        return out
    alpha = 2.0 / float(period + 1)
    vals: list[float] = close.tolist()
    prev = sum(vals[:period]) / float(period)
    out[period - 1] = prev
    for i in range(period, len(vals)):
        prev = prev + alpha * (vals[i] - prev)
        out[i] = prev
    return out


def course_factors(close: FloatArr) -> CourseFactors:
    """BB(20,2) using population deviation and inclusive trailing 100-width rank."""
    ma, exp = rolling_mean(close, 200), _ema_sma_seed(close, 200)
    ma[:199] = np.nan
    mid = np.full(len(close), np.nan)
    half = np.full_like(mid, np.nan)
    percentile = np.full_like(mid, np.nan)
    if len(close) >= 20:
        windows = np.lib.stride_tricks.sliding_window_view(close, 20)
        mid[19:] = windows.mean(axis=1)
        half[19:] = 2 * windows.std(axis=1)
    width = np.divide(2 * half, mid, out=np.full_like(mid, np.nan), where=mid > 0)
    if len(close) >= 119:
        widths = np.lib.stride_tricks.sliding_window_view(width[19:], 100)
        valid = np.isfinite(widths).all(axis=1)
        ranks = np.count_nonzero(widths <= widths[:, -1:], axis=1)
        percentile[118:] = np.where(valid, ranks, np.nan)
    lower = np.maximum(mid - half, 0.0)
    return CourseFactors(ma, exp, mid + half, lower, percentile <= 20, width, percentile)


def ma_confluence(
    factors: CourseFactors, t: int, zone_low: float, zone_high: float,
    target: float | None, atr: float,
) -> tuple[str, ...]:
    """List warmed-up averages inside or within half an ATR of the zone or target."""
    if not np.isfinite(atr) or atr <= 0:
        return ()
    radius = 0.5 * atr
    return tuple(
        name for name, value in (("MA200", factors.ma200[t]), ("EMA200", factors.ema200[t]))
        if zone_low - radius <= value <= zone_high + radius
        or (target is not None and abs(value - target) <= radius)
    )


def closed_weeks(days: OHLCVArrays) -> OHLCVArrays:
    """Monday 00 UTC to Sunday close. Discard partial weeks and gaps."""
    day = 86_400_000
    mon = np.flatnonzero((days.open_ts - 4 * day) % (7 * day) == 0)
    idx = mon[mon + 6 < len(days), None] + np.arange(7)
    valid = np.all(np.diff(days.open_ts[idx], axis=1) == day, axis=1)
    if days.close_ts is None:
        raise ValueError("Daily close times required for weekly context")
    valid &= np.all(days.close_ts[idx] == days.open_ts[idx] + day - 1, axis=1)
    idx = idx[valid]
    return OHLCVArrays(
        open_ts=days.open_ts[idx[:, 0]],
        close_ts=days.close_ts[idx[:, -1]],
        open=days.open[idx[:, 0]],
        close=days.close[idx[:, -1]],
        high=days.high[idx].max(axis=1),
        low=days.low[idx].min(axis=1),
        volume=days.volume[idx].sum(axis=1),
        quote_volume=days.quote_volume[idx].sum(axis=1),
        taker_buy_quote_volume=days.taker_buy_quote_volume[idx].sum(axis=1),
    )
