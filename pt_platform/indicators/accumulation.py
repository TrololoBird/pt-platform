"""Boundary visits and fixed-range volume for closed OHLCV bars."""

import math
from dataclasses import dataclass

import numpy as np

from pt_platform.indicators.common import OHLCVArrays


@dataclass(frozen=True, slots=True)
class Accumulation:
    start_idx: int
    end_idx: int
    bottom: float
    top: float
    touches: int


@dataclass(frozen=True, slots=True)
class FixedRangeProfile:
    poc: float
    val: float
    vah: float


def fixed_range_poc(data: OHLCVArrays, box: Accumulation, rows: int = 64) -> float | None:
    profile = fixed_range_profile(data, box, rows)
    return profile.poc if profile else None


def fixed_range_profile(
    data: OHLCVArrays, box: Accumulation, rows: int = 64
) -> FixedRangeProfile | None:
    """Allocate volume by exact overlap with price rows, excluding the exit bar.

    OHLCV gives no intrabar trades. Assume uniform density between the low and high
    and assign a zero-range candle entirely to its price row.
    """
    span = slice(box.start_idx, box.end_idx + 1)
    volume = data.volume[span]
    if not np.any(volume > 0):
        return None
    high, low = data.high[span, None], data.low[span, None]
    edges = np.linspace(box.bottom, box.top, rows + 1)
    overlap = np.minimum(high, edges[1:]) - np.maximum(low, edges[:-1])
    extent = high - low
    weight = np.maximum(overlap, 0.0) / np.where(extent > 0, extent, 1.0)
    flat = np.flatnonzero(extent == 0)
    if flat.size:
        weight[flat, np.searchsorted(edges[1:-1], low[flat, 0], side="right")] = 1.0
    profile = volume @ weight
    # Floating row-width noise must not choose an arbitrary end of a flat maximum.
    modes = np.flatnonzero(np.isclose(profile, profile.max(), rtol=1e-10, atol=0))
    row = modes[np.argmin(np.abs(modes - (rows - 1) / 2))]
    left = right = int(row)
    covered = profile[row]
    target = 0.7 * profile.sum()
    while covered < target and (left > 0 or right < rows - 1):
        # TradingView VA tie: nearer POC first, then the higher row.
        choose_left = left > 0 and (
            right == rows - 1
            or profile[left - 1] > profile[right + 1]
            or (profile[left - 1] == profile[right + 1] and row - (left - 1) < (right + 1) - row)
        )
        if choose_left:
            left -= 1
            covered += profile[left]
        else:
            right += 1
            covered += profile[right]
    return FixedRangeProfile(
        float((edges[row] + edges[row + 1]) / 2), float(edges[left]), float(edges[right + 1])
    )


def compact_body_range(
    opens: list[float], closes: list[float], end: int, floor: int, atr: float
) -> Accumulation | None:
    """Repeated closing levels inside a wick-heavy range, confirmed by a body exit."""
    exit_price = closes[end]
    for start in range(max(floor, end - 22), end - 6):
        values = closes[start:end]
        if min(*values, *opens[start:end]) <= exit_price <= max(*values, *opens[start:end]):
            continue
        ordered = sorted(values)
        lo, hi = ordered[1], ordered[-2]
        if hi <= lo or max(values) - min(values) > atr:
            continue
        side = count = 0
        for i, v in enumerate(values):
            visit = 1 if v >= hi - (hi - lo) * 0.25 else -1 if v <= lo + (hi - lo) * 0.25 else 0
            if visit and side != visit:
                side = visit
                count += 1
                if count == 3:
                    after = values[i + 1 :]
                    if after and (v - min(after) if side > 0 else max(after) - v) >= (hi - lo) / 2:
                        return Accumulation(start, end - 1, lo, hi, count)
                    break
    return None


def find_accumulation(
    highs: list[float],
    lows: list[float],
    end: int,
    atr: float,
    *,
    floor: int = 0,
    max_width: int = 90,
    min_width: int = 4,
    exit_margin: float = 0.5,
    exit_close: float | None = None,
    allow_wide: bool = False,
) -> Accumulation | None:
    """Find a compressed range ending at end (exclusive), with three visits and a half-range return.

    Probe common scales first. Extend a match to include the entire contiguous run
    within its boundaries. A single candle can establish at most one visit.
    """
    if end - floor < min_width or not math.isfinite(atr) or atr <= 0:
        return None
    # An exit must clear all prior extremes. Scan backwards once and stop at
    # the first bar that makes every larger interval impossible.
    floor = max(floor, end - max_width)
    windows = []
    top, bottom = highs[end - 1], lows[end - 1]
    for start in range(end - 2, floor - 1, -1):
        top, bottom = max(top, highs[start]), min(bottom, lows[start])
        if (
            exit_close is not None
            and bottom - exit_margin * atr <= exit_close <= top + exit_margin * atr
        ):
            break
        width = end - start
        height = top - bottom
        if width < min_width or height <= 0:
            continue
        ceiling = (
            6.0
            if width > 22 and (allow_wide or exit_close is not None)
            else 3.2
            if width >= 22
            else 2.5
            if width >= 7
            else 2.0
        )
        if height <= ceiling * atr:
            windows.append((start, top, bottom))
    for win_start, top, bottom in reversed(windows):
        start = win_start
        height = top - bottom
        tol = min(0.25 * height, max(0.18 * height, 0.15 * atr))
        while start > floor and highs[start - 1] <= top and lows[start - 1] >= bottom:
            start -= 1
        # A single overshoot must not erase repeated visits to the same edge
        # on 5+ bar ranges; 4-bar windows keep full extremes to avoid collapsing
        # inside-bar clusters to their middle two bars.
        if end - start > 4:
            upper = sorted(highs[start:end])[-2]
            lower = sorted(lows[start:end])[1]
        else:
            upper = max(highs[start:end])
            lower = min(lows[start:end])
        if upper <= lower:
            continue
        tol = min(tol, (upper - lower) * 0.25)
        first = -1
        last = touches = 0
        third = -1
        third_side = 0
        for i in range(start, end):
            up, down = upper - highs[i], lows[i] - lower
            if min(up, down) > tol:
                continue
            side = 1 if up <= down else -1
            if first < 0:
                first = i
            if side != last:
                touches += 1
                last = side
                if touches == 3:
                    third, third_side = i, side
        if third < 0 or third + 1 >= end:
            continue
        # The exit and the third visit cannot confirm their own pullback.
        pullback = (
            highs[third] - min(lows[third + 1 : end])
            if third_side > 0
            else max(highs[third + 1 : end]) - lows[third]
        )
        if end - first >= min_width and 2 * pullback >= height:
            return Accumulation(
                first, end - 1, min(lows[first:end]), max(highs[first:end]), touches
            )
    return None
