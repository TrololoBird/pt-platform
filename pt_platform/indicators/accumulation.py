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


def fixed_range_poc(data: OHLCVArrays, box: Accumulation, rows: int = 64) -> float | None:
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
    return float((edges[row] + edges[row + 1]) / 2)


def find_accumulation(
    highs: list[float],
    lows: list[float],
    end: int,
    atr: float,
    *,
    floor: int = 0,
    exit_close: float | None = None,
) -> Accumulation | None:
    """Find a compressed range ending at end (exclusive), with four alternating visits.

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
    for width in (10, 14, 7, 22, 9, 8, 11, 12, 13, 15, 16, 17, 18, 19, 20, 21, 6, 5, 4):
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
        last = touches = 0
        for i in range(start, end):
            up, down = top - highs[i], lows[i] - bottom
            if min(up, down) > tol:
                continue
            side = 1 if up <= down else -1
            if side != last:
                touches += 1
                last = side
        if touches >= 4:
            return Accumulation(start, end - 1, bottom, top, touches)
    return None
