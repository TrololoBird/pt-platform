"""Boundary visits and fixed-range volume for closed OHLCV bars."""

import math
from dataclasses import dataclass
from typing import Literal

import numpy as np

from pt_platform.core.types import TF_MS, is_timeframe
from pt_platform.indicators.common import OHLCVArrays


@dataclass(frozen=True, slots=True)
class Accumulation:
    """Horizontal range boundaries formed before an exit candle."""

    start_idx: int
    end_idx: int
    bottom: float
    top: float
    touches: int
    expanded: bool = False
    first_touch_side: int = 0
    potential_idx: int | None = None
    formed_idx: int | None = None

    @property
    def stage(self) -> Literal["POTENTIAL_RANGE", "CONFIRMED_RANGE"]:
        """Stage A (3 pts + 50% pullback) vs Stage B (4+ boundary points)."""
        if self.potential_idx is not None:
            return "CONFIRMED_RANGE" if self.formed_idx is not None else "POTENTIAL_RANGE"
        return "CONFIRMED_RANGE" if self.touches >= 4 else "POTENTIAL_RANGE"

    @property
    def range_status(self) -> Literal["POTENTIAL_RANGE", "CONFIRMED_RANGE", "RANGE_EXPANDED"]:
        """Expose RANGE_EXPANDED when boundaries expanded on 3++ touches."""
        if self.expanded and self.touches >= 3:
            return "RANGE_EXPANDED"
        return self.stage


@dataclass(frozen=True, slots=True)
class FixedRangeProfile:
    poc: float
    val: float
    vah: float
    volume_source_tf: str = ""


def fixed_range_poc(data: OHLCVArrays, box: Accumulation, rows: int = 64) -> float | None:
    profile = fixed_range_profile(data, box, rows)
    return profile.poc if profile else None


def _tick_aligned_edges(bottom: float, top: float, rows: int, tick_size: float) -> np.ndarray:
    """Build price-bin edges snapped to integer multiples of tick_size (Ticks Per Row)."""
    if tick_size <= 0.0 or not math.isfinite(tick_size) or top <= bottom:
        return np.linspace(bottom, top, rows + 1)
    ticks_total = max(1, math.ceil((top - bottom) / tick_size - 1e-12))
    ticks_per_row = max(1, math.ceil(ticks_total / rows))
    step = ticks_per_row * tick_size
    base_tick = math.floor(bottom / tick_size + 1e-12) * tick_size
    actual_rows = max(1, math.ceil((top - base_tick) / step - 1e-12))
    if base_tick + actual_rows * step < top - 1e-12:
        actual_rows += 1
    return base_tick + np.arange(actual_rows + 1, dtype=np.float64) * step


def _resolve_frvp_source(
    data: OHLCVArrays,
    box: Accumulation,
    *,
    volume_bars: OHLCVArrays | None,
    volume_source_tf: str,
    native_tf: str,
) -> tuple[np.ndarray, np.ndarray, np.ndarray, str]:
    """Use closed lower-TF bars when they cover [box.start_idx .. box.end_idx], else native."""
    span = slice(box.start_idx, box.end_idx + 1)
    fallback = (data.high[span], data.low[span], data.volume[span], native_tf)
    if volume_bars is None or len(volume_bars) == 0:
        return fallback
    win_start = int(data.open_ts[box.start_idx])
    if data.close_ts is not None:
        win_end = int(data.close_ts[box.end_idx])
    elif box.end_idx + 1 < len(data):
        win_end = int(data.open_ts[box.end_idx + 1]) - 1
    else:
        return fallback
    lo_i = int(np.searchsorted(volume_bars.open_ts, win_start, side="left"))
    hi_i = int(np.searchsorted(volume_bars.open_ts, win_end, side="right"))
    if volume_bars.close_ts is not None:
        while hi_i > lo_i and int(volume_bars.close_ts[hi_i - 1]) > win_end:
            hi_i -= 1
    if lo_i >= hi_i:
        return fallback
    if not is_timeframe(volume_source_tf):
        return fallback
    step = TF_MS[volume_source_tf]
    if volume_bars.close_ts is None:
        return fallback
    opens = volume_bars.open_ts[lo_i:hi_i]
    closes = volume_bars.close_ts[lo_i:hi_i]
    if (
        int(opens[0]) != win_start
        or int(closes[-1]) != win_end
        or bool(np.any(closes != opens + step - 1))
        or bool(np.any(np.diff(opens) != step))
    ):
        return fallback
    ltf_vol = volume_bars.volume[lo_i:hi_i]
    if not np.all(np.isfinite(ltf_vol)) or np.any(ltf_vol < 0) or not np.any(ltf_vol > 0):
        return fallback
    native_vol_sum = float(np.sum(data.volume[span]))
    ltf_vol_sum = float(np.sum(ltf_vol))
    if native_vol_sum > 0.0 and abs(ltf_vol_sum - native_vol_sum) > 0.02 * native_vol_sum:
        return fallback
    return (
        volume_bars.high[lo_i:hi_i],
        volume_bars.low[lo_i:hi_i],
        ltf_vol,
        volume_source_tf or "ltf",
    )


def fixed_range_profile(
    data: OHLCVArrays,
    box: Accumulation,
    rows: int = 64,
    *,
    tick_size: float = 0.0,
    volume_bars: OHLCVArrays | None = None,
    volume_source_tf: str = "",
    native_tf: str = "",
) -> FixedRangeProfile | None:
    """Allocate volume by exact overlap with price rows, excluding the exit bar.

    Uses closed lower-TF bars inside the box window when available (`volume_source_tf`),
    transparently falling back to native bars. When `tick_size > 0`, bins are whole-tick
    multiples (Ticks Per Row). Value Area expands greedily from POC until `covered >= 0.70 * sum`
    (inclusive stop rule: e.g. on `rows=3` with `[35, 40, 25]`, stops after `40 + 35 = 75 >= 70`).
    """
    hi_arr, lo_arr, volume, resolved_tf = _resolve_frvp_source(
        data,
        box,
        volume_bars=volume_bars,
        volume_source_tf=volume_source_tf,
        native_tf=native_tf,
    )
    if not np.all(np.isfinite(volume)):
        volume = np.where(np.isfinite(volume) & (volume > 0), volume, 0.0)
    if not np.any(volume > 0):
        return None
    high, low = hi_arr[:, None], lo_arr[:, None]
    edges = _tick_aligned_edges(box.bottom, box.top, rows, tick_size)
    actual_rows = len(edges) - 1
    overlap = np.minimum(high, edges[1:]) - np.maximum(low, edges[:-1])
    extent = high - low
    weight = np.maximum(overlap, 0.0) / np.where(extent > 0, extent, 1.0)
    flat = np.flatnonzero(extent == 0)
    if flat.size:
        flat_px = low[flat, 0]
        in_box = (flat_px >= edges[0]) & (flat_px <= edges[-1])
        flat_in = flat[in_box]
        if flat_in.size:
            pos = np.searchsorted(edges[1:-1], flat_px[in_box], side="right")
            bin_idx = np.clip(pos, 0, actual_rows - 1)
            weight[flat_in, bin_idx] = 1.0
    profile = volume @ weight
    if not np.any(profile > 0):
        return None
    # Floating row-width noise must not choose an arbitrary end of a flat maximum.
    modes = np.flatnonzero(np.isclose(profile, profile.max(), rtol=1e-10, atol=0))
    row = modes[np.argmin(np.abs(modes - (actual_rows - 1) / 2))]
    left = right = int(row)
    covered = profile[row]
    target = 0.7 * profile.sum()
    while covered < target and (left > 0 or right < actual_rows - 1):
        # TradingView VA tie: nearer POC first, then the higher row.
        choose_left = left > 0 and (
            right == actual_rows - 1
            or profile[left - 1] > profile[right + 1]
            or (profile[left - 1] == profile[right + 1] and row - (left - 1) < (right + 1) - row)
        )
        if choose_left:
            left -= 1
            covered += profile[left]
        else:
            right += 1
            covered += profile[right]
    poc_px = min(max(float((edges[row] + edges[row + 1]) / 2), box.bottom), box.top)
    val_px = max(float(edges[left]), box.bottom)
    vah_px = min(float(edges[right + 1]), box.top)
    return FixedRangeProfile(poc_px, val_px, vah_px, resolved_tf)


def _is_horizontal_range(
    highs: list[float],
    lows: list[float],
    first: int,
    end: int,
    edge_span: float,
) -> bool:
    """Reject directional channels/staircases while tolerating a single outlier wick."""
    span = end - first
    if span < 5 or edge_span <= 0.0:
        return True
    mid = first + span // 2
    left_mids = sorted([0.5 * (highs[i] + lows[i]) for i in range(first, mid)])
    right_mids = sorted([0.5 * (highs[i] + lows[i]) for i in range(mid, end)])
    med_l = left_mids[len(left_mids) // 2]
    med_r = right_mids[len(right_mids) // 2]
    if abs(med_r - med_l) <= 0.30 * edge_span:
        return True
    l_hi = sorted(highs[first:mid])[-2 if mid - first > 4 else -1]
    r_hi = sorted(highs[mid:end])[-2 if end - mid > 4 else -1]
    l_lo = sorted(lows[first:mid])[1 if mid - first > 4 else 0]
    r_lo = sorted(lows[mid:end])[1 if end - mid > 4 else 0]
    shift_hi = r_hi - l_hi
    shift_lo = r_lo - l_lo
    min_shift = 0.15 * edge_span
    if abs(med_r - med_l) > 0.65 * edge_span and max(abs(shift_hi), abs(shift_lo)) > min_shift:
        return False
    if shift_hi > min_shift and shift_lo > min_shift:
        return False
    return not (shift_hi < -min_shift and shift_lo < -min_shift)


def compact_body_range(
    opens: list[float],
    closes: list[float],
    end: int,
    floor: int,
    atr: float,
    *,
    min_touches: int = 3,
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
        third_idx = -1
        third_side = 0
        for i, v in enumerate(values):
            visit = 1 if v >= hi - (hi - lo) * 0.25 else -1 if v <= lo + (hi - lo) * 0.25 else 0
            if visit and side != visit:
                side = visit
                count += 1
                if count == 3:
                    third_idx, third_side = i, side
        if count >= min_touches and third_idx >= 0:
            after = values[third_idx + 1 :]
            if (
                after
                and _is_horizontal_range(closes, closes, start, end, hi - lo)
                and (
                    values[third_idx] - min(after)
                    if third_side > 0
                    else max(after) - values[third_idx]
                )
                >= (hi - lo) / 2
            ):
                return Accumulation(start, end - 1, lo, hi, count)
    return None


MAX_RANGE_WIDTH = 90


def find_accumulation(
    highs: list[float],
    lows: list[float],
    end: int,
    atr: float,
    *,
    floor: int = 0,
    max_width: int = MAX_RANGE_WIDTH,
    min_width: int = 4,
    exit_margin: float = 0.5,
    exit_close: float | None = None,
    allow_wide: bool = False,
    min_touches: int = 3,
) -> Accumulation | None:
    """Find a compressed range ending at end (exclusive).

    Stage A (`min_touches=3`) tracks POTENTIAL_RANGE (3 visits + 50% pullback);
    Stage B (`min_touches=4`) confirms horizontal CONFIRMED_RANGE (4+ visits).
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
        first_side = 0
        last = touches = 0
        third = -1
        v1_p = v2_p = v3_p = v4_p = 0.0
        v4_i = -1
        for i in range(start, end):
            up, down = upper - highs[i], lows[i] - lower
            if up > tol and down > tol:
                continue
            side = 1 if up <= down else -1
            if first < 0:
                first = i
                first_side = side
            if side != last:
                if touches == 0:
                    v1_p = highs[i] if side > 0 else lows[i]
                elif touches == 1:
                    v2_p = highs[i] if side > 0 else lows[i]
                elif touches == 2:
                    v3_p = highs[i] if side > 0 else lows[i]
                    third = i
                elif touches == 3:
                    v4_p = highs[i] if side > 0 else lows[i]
                    v4_i = i
                touches += 1
                last = side
        if touches < min_touches or third < 0 or third + 1 >= end:
            continue
        if not _is_horizontal_range(highs, lows, first, end, upper - lower):
            continue
        # The exit and the third visit cannot confirm their own pullback.
        if not (
            math.isfinite(v1_p)
            and math.isfinite(v2_p)
            and math.isfinite(v3_p)
            and (v4_i < 0 or math.isfinite(v4_p))
        ):
            continue
        sign = 1 if first_side > 0 else -1
        impulse = sign * (v3_p - v2_p)
        if impulse <= 0 or sign * (v1_p - v2_p) <= 0:
            continue
        extrema = lows if sign > 0 else highs
        potential_idx: int | None = None
        for j in range(third + 1, end):
            pj = extrema[j]
            if math.isfinite(pj) and 2 * sign * (v3_p - pj) >= impulse:
                potential_idx = j
                break
        if potential_idx is None:
            continue
        formed_idx = v4_i if (v4_i >= 0 and v4_i >= potential_idx) else None
        if min_touches >= 4 and formed_idx is None:
            continue
        full_lo = min(lows[first:end])
        full_hi = max(highs[first:end])
        if end - first >= min_width:
            return Accumulation(
                first,
                end - 1,
                full_lo,
                full_hi,
                touches,
                expanded=(full_hi > upper or full_lo < lower),
                first_touch_side=first_side,
                potential_idx=potential_idx,
                formed_idx=formed_idx,
            )
    return None
