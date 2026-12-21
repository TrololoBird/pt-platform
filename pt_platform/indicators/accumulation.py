"""Boundary visits and fixed-range volume for closed OHLCV bars."""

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
    while covered < target:
        if right == rows - 1 or (left and profile[left - 1] >= profile[right + 1]):
            left -= 1
            covered += profile[left]
        else:
            right += 1
            covered += profile[right]
    return FixedRangeProfile(
        float((edges[row] + edges[row + 1]) / 2), float(edges[left]), float(edges[right + 1])
    )


def find_accumulation(
    highs: list[float],
    lows: list[float],
    end: int,
    atr: float,
    *,
    floor: int = 0,
    exit_close: float | None = None,
) -> Accumulation | None:
    """Find a compressed range ending at end (exclusive), with three visits and a half-range return.

    Probe common scales first. Extend a match to include the entire contiguous run
    within its boundaries. A single candle can establish at most one visit.
    """
    if end - floor < 4 or atr <= 0:
        return None
    # Every admissible window includes the last four bars. Reject an incomplete
    # displacement once before probing the different scales.
    if exit_close is not None and (
        min(lows[end - 4 : end]) - 0.5 * atr < exit_close < max(highs[end - 4 : end]) + 0.5 * atr
    ):
        return None
    for width in range(min(22, end - floor), 3, -1):
        start = end - width
        if start < floor:
            continue
        top, bottom = max(highs[start:end]), min(lows[start:end])
        height = top - bottom
        max_height = 3.2 if width >= 22 else 2.5 if width >= 7 else 2.0
        if height <= 0 or height > max_height * atr:
            continue
        if exit_close is not None and max(exit_close - top, bottom - exit_close) < 0.5 * atr:
            continue
        tol = min(0.25 * height, max(0.18 * height, 0.15 * atr))
        while start > floor and highs[start - 1] <= top and lows[start - 1] >= bottom:
            start -= 1
        # A single overshoot must not erase repeated visits to the same edge.
        # Keep the full extremes for profile, exit and stop calculations.
        upper = sorted(highs[start:end])[-2]
        lower = sorted(lows[start:end])[1]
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
        if 2 * pullback >= height:
            return Accumulation(
                first, end - 1, min(lows[first:end]), max(highs[first:end]), touches
            )
    return None
