"""Causal context. Only completely closed native bars enter these calculations."""

from typing import NamedTuple

import numpy as np

from pt_platform.indicators.common import BoolArr, FloatArr, OHLCVArrays, ema, rolling_mean


class CourseFactors(NamedTuple):
    ma200: FloatArr
    ema200: FloatArr
    upper: FloatArr
    lower: FloatArr
    squeeze: BoolArr


def course_factors(close: FloatArr) -> CourseFactors:
    """BB(20,2) contracts below 70% of its trailing 30-bar mean width."""
    ma, exp = rolling_mean(close, 200), ema(close, 200)
    ma[:199] = exp[:199] = np.nan
    mid = rolling_mean(close, 20)
    half = 2 * np.sqrt(np.maximum(0, rolling_mean(close**2, 20) - mid**2))
    width = 2 * half / np.maximum(mid, 1e-16)
    squeeze = width < 0.7 * rolling_mean(width, 30)
    squeeze[:48] = False
    half[:19] = np.nan
    return CourseFactors(ma, exp, mid + half, mid - half, squeeze)


def successive_lows(low: FloatArr) -> bool:
    """Two daily record lows in available history. Never claim a lifetime ATL."""
    return len(low) >= 3 and bool(low[-1] < low[-2] < np.min(low[:-2]))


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
