"""PT Liquidity Detector — pure NumPy causal institutional base, range, and PP detector.

Methodology:
- Bases: independent boundary touches (1 bar cannot count as both top & bottom touch),
  compression Range / ATR_14 <= threshold, exact displacement from boundary,
  and modal price-bin volume POC (OHLCV volume profile approximation).
- PP requires two closes beyond a previously confirmed swing.
- An extreme wick alone is WICK_REJECTION and never sets the PP signal.
- Lifecycle:
  - First touch of a previously confirmed zone (`confirmed_idx < t`) emits a
    `FirstTouchEvent` with the zone's pre-touch state, then marks normal zone MITIGATED.
  - Full break-through -> TRAP (polarity flip, preserving `original_direction` & `trap_idx`).
  - Pierce-through & full body reclaim -> DOUBLE_TRAP (emits `double_trap_signal`, stays ACTIVE).
- Strictly zero-repainting across ALL prefix lengths n = 1..500 (no early-return bugs).
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from typing import Literal

import numpy as np

from pt_platform.indicators.common import (
    BoolArr,
    IntArr,
    OHLCVArrays,
    atr_wilder,
    causal_pivot_confirmations,
)

ZoneKind = Literal["BASE", "MICRO_BASE", "RANGE", "PP", "WICK_REJECTION"]
ZoneConstruct = Literal[
    "PURE_BASE",
    "BASE_PLUS_BASE",
    "BASE_ON_BASE",
    "BASE_IN_BASE",
    "RANGE_BOX",
    "SWING_BREAK",
    "WICK_REJECTION",
]
ZoneState = Literal["ACTIVE", "MITIGATED", "TRAP", "DOUBLE_TRAP", "CHOPPED", "INVALIDATED"]
ZoneDirection = Literal["BULL", "BEAR"]


@dataclass(frozen=True, slots=True)
class LiquidityZone:
    """Single causally detected liquidity zone and its bar-t lifecycle state."""

    zone_id: str
    kind: ZoneKind
    construct: ZoneConstruct
    direction: ZoneDirection
    state: ZoneState
    start_idx: int
    end_idx: int
    confirmed_idx: int
    start_ts: int
    end_ts: int
    confirmed_ts: int
    top: float
    bottom: float
    poc: float
    touches: int
    swept_idx: int | None = None
    swept_ts: int | None = None
    trap_idx: int | None = None
    original_direction: ZoneDirection | None = None
    flipped_direction: ZoneDirection | None = None


@dataclass(frozen=True, slots=True)
class FirstTouchEvent:
    """First-touch event of a previously confirmed zone (`confirmed_idx < bar_idx`)."""

    zone: LiquidityZone
    bar_idx: int
    bar_ts: int
    reaction_ok: bool


@dataclass(frozen=True, slots=True)
class LiquidityDetectorResult:
    """Complete causal output of PT Liquidity Detector."""

    zones: tuple[LiquidityZone, ...]
    active_bull_count: IntArr
    active_bear_count: IntArr
    pp_signal: IntArr
    trap_signal: IntArr
    double_trap_signal: IntArr
    mitigated_signal: BoolArr
    first_touch_events: tuple[FirstTouchEvent, ...] = ()


def _count_independent_touches_list(
    highs: list[float],
    lows: list[float],
    start: int,
    end: int,
    top: float,
    bottom: float,
    tol: float,
) -> tuple[int, int]:
    """Count top and bottom boundary touches so a single bar cannot count for both sides."""
    top_thresh = top - tol
    bot_thresh = bottom + tol
    top_cnt = 0
    bot_cnt = 0
    for i in range(start, end):
        hi = highs[i]
        lo = lows[i]
        t_hit = hi >= top_thresh
        b_hit = lo <= bot_thresh
        if t_hit and b_hit:
            if abs(top - hi) <= abs(lo - bottom):
                top_cnt += 1
            else:
                bot_cnt += 1
        elif t_hit:
            top_cnt += 1
        elif b_hit:
            bot_cnt += 1
    return top_cnt, bot_cnt


def _compute_modal_bin_poc_list(
    highs: list[float],
    lows: list[float],
    closes: list[float],
    volumes: list[float],
    start: int,
    end: int,
    bottom: float,
    top: float,
    n_bins: int = 12,
) -> float:
    """Compute modal price-bin POC by distributing each bar's volume across overlapped bins."""
    height = top - bottom
    if height <= 1e-12 or end <= start:
        return 0.5 * (top + bottom)
    bin_vols = [0.0] * n_bins
    inv_bin_w = float(n_bins) / height
    max_b = n_bins - 1
    total_v = 0.0
    for i in range(start, end):
        v = volumes[i]
        if v <= 0.0:
            continue
        total_v += v
        lo_i = lows[i]
        if lo_i < bottom:
            lo_i = bottom
        hi_i = highs[i]
        if hi_i > top:
            hi_i = top
        if hi_i < lo_i:
            b = int((closes[i] - bottom) * inv_bin_w)
            if b < 0:
                b = 0
            elif b > max_b:
                b = max_b
            bin_vols[b] += v
            continue
        b0 = int((lo_i - bottom) * inv_bin_w)
        if b0 < 0:
            b0 = 0
        elif b0 > max_b:
            b0 = max_b
        b1 = int((hi_i - bottom) * inv_bin_w)
        if b1 < 0:
            b1 = 0
        elif b1 > max_b:
            b1 = max_b
        share = v / float(b1 - b0 + 1)
        for b in range(b0, b1 + 1):
            bin_vols[b] += share
    if total_v <= 1e-12:
        return 0.5 * (top + bottom)
    best_bin = 0
    best_vol = bin_vols[0]
    for b in range(1, n_bins):
        if bin_vols[b] > best_vol:
            best_vol = bin_vols[b]
            best_bin = b
    return bottom + (best_bin + 0.5) * (height / float(n_bins))


def _classify_construct(
    *,
    kind: ZoneKind,
    start_idx: int,
    bottom: float,
    top: float,
    atr_val: float,
    existing: list[LiquidityZone],
) -> ZoneConstruct:
    if kind == "PP":
        return "SWING_BREAK"
    if kind == "RANGE":
        return "RANGE_BOX"
    for prev in reversed(existing[-12:]):
        if prev.kind in ("PP", "WICK_REJECTION") or prev.state in ("CHOPPED", "INVALIDATED"):
            continue
        if prev.state == "MITIGATED" and (start_idx - prev.end_idx) > 24:
            continue
        overlap_low = max(bottom, prev.bottom)
        overlap_high = min(top, prev.top)
        overlap = max(0.0, overlap_high - overlap_low)
        min_h = max(min(top - bottom, prev.top - prev.bottom), 1e-12)
        if (
            kind == "MICRO_BASE"
            and 0 <= start_idx - prev.end_idx <= 30
            and bottom >= prev.bottom - 0.1 * atr_val
            and top <= prev.top + 0.1 * atr_val
        ):
            return "BASE_IN_BASE"
        if overlap / min_h >= 0.35 and 0 <= start_idx - prev.end_idx <= 16:
            return "BASE_PLUS_BASE"
        dist = min(abs(bottom - prev.top), abs(prev.bottom - top))
        if dist <= 0.6 * atr_val and 0 <= start_idx - prev.end_idx <= 24:
            return "BASE_ON_BASE"
    return "PURE_BASE"


def _advance_zone_lifecycle(
    zone: LiquidityZone,
    *,
    bar_idx: int,
    bar_ts: int,
    o: float,
    h: float,
    lo: float,
    c: float,
    atr_val: float,
) -> tuple[LiquidityZone, bool, bool, bool, FirstTouchEvent | None]:
    """Update one zone causally with bar *bar_idx*.

    Returns `(updated_zone, became_mitigated, became_trap, became_double_trap, first_touch)`.
    """
    if zone.state in ("MITIGATED", "CHOPPED", "INVALIDATED"):
        return zone, False, False, False, None

    is_bull = zone.direction == "BULL"
    # Two-sided interval intersection OR explicit gap past the zone
    interval_hit = lo <= zone.top and h >= zone.bottom
    gapped_through = (h < zone.bottom) if is_bull else (lo > zone.top)
    if not (interval_hit or gapped_through):
        return zone, False, False, False, None

    if zone.state != "TRAP":
        broke_through = (
            (gapped_through or c < zone.bottom - 0.15 * atr_val)
            if is_bull
            else (gapped_through or c > zone.top + 0.15 * atr_val)
        )
        if broke_through:
            flipped: ZoneDirection = "BEAR" if is_bull else "BULL"
            return (
                replace(
                    zone,
                    state="TRAP",
                    direction=flipped,
                    trap_idx=bar_idx,
                    original_direction=zone.original_direction or zone.direction,
                    flipped_direction=flipped,
                ),
                False,
                True,
                False,
                None,
            )

        # Full body reclaim after pierce -> DOUBLE_TRAP (remains ACTIVE)
        body_bot = min(o, c)
        body_top = max(o, c)
        reclaimed = (
            (lo < zone.bottom and c >= zone.bottom and body_top > zone.bottom and c > o)
            if is_bull
            else (h > zone.top and c <= zone.top and body_bot < zone.top and c < o)
        )
        if reclaimed:
            return replace(zone, state="DOUBLE_TRAP"), False, False, True, None

    # Normal first touch -> emit FirstTouchEvent with pre-touch state, then mark MITIGATED
    reaction_ok = (c >= zone.bottom and c >= o) if is_bull else (c <= zone.top and c <= o)
    ft_event = (
        FirstTouchEvent(
            zone=zone,
            bar_idx=bar_idx,
            bar_ts=bar_ts,
            reaction_ok=reaction_ok,
        )
        if zone.confirmed_idx < bar_idx
        else None
    )
    return (
        replace(zone, state="MITIGATED", swept_idx=bar_idx, swept_ts=bar_ts),
        True,
        False,
        False,
        ft_event,
    )


_BASE_SPECS: tuple[tuple[int, int, float, float, ZoneKind], ...] = (
    (10, 4, 2.3, 1.05, "BASE"),
    (14, 4, 2.5, 1.10, "BASE"),
    (7, 4, 2.0, 1.05, "BASE"),
    (22, 4, 3.2, 1.15, "RANGE"),
    (4, 3, 1.5, 0.90, "MICRO_BASE"),
)


def _detect_base_at_bar(
    open_ts: list[int],
    opens: list[float],
    highs: list[float],
    lows: list[float],
    closes: list[float],
    volumes: list[float],
    atr_t: float,
    t: int,
    last_base_end: int,
) -> LiquidityZone | None:
    """Detect a causal base / micro-base / range breaking out at bar *t*."""
    if t < 15 or atr_t <= 1e-12:
        return None

    c_t = closes[t]
    o_t = opens[t]
    if abs(c_t - o_t) < 0.45 * atr_t:
        return None

    for width, min_touches, max_range_atr, min_disp_atr, kind in _BASE_SPECS:
        start = t - width
        if start < 0 or start <= last_base_end - 2:
            continue

        top = highs[start]
        bottom = lows[start]
        for k in range(start + 1, t):
            hk = highs[k]
            lk = lows[k]
            if hk > top:
                top = hk
            if lk < bottom:
                bottom = lk

        height = top - bottom
        if height <= 1e-12 or height > max_range_atr * atr_t:
            continue

        # Check breakout displacement before counting touches (fast reject)
        min_disp = min_disp_atr * atr_t
        min_edge = min_disp * 0.55
        direction: ZoneDirection | None = None
        if (c_t - top) >= min_edge and (c_t - bottom) >= min_disp:
            direction = "BULL"
        elif (bottom - c_t) >= min_edge and (top - c_t) >= min_disp:
            direction = "BEAR"
        if direction is None:
            continue

        tol = max(0.18 * height, 0.15 * atr_t)
        top_t, bot_t = _count_independent_touches_list(highs, lows, start, t, top, bottom, tol)
        touches = top_t + bot_t
        if top_t < 1 or bot_t < 1 or touches < min_touches:
            continue
        if kind != "MICRO_BASE" and (top_t < 2 or bot_t < 2):
            continue

        poc = _compute_modal_bin_poc_list(highs, lows, closes, volumes, start, t, bottom, top)
        return LiquidityZone(
            zone_id="",
            kind=kind,
            construct="RANGE_BOX" if kind == "RANGE" else "PURE_BASE",
            direction=direction,
            state="ACTIVE",
            start_idx=start,
            end_idx=t - 1,
            confirmed_idx=t,
            start_ts=open_ts[start],
            end_ts=open_ts[t - 1],
            confirmed_ts=open_ts[t],
            top=top,
            bottom=bottom,
            poc=poc,
            touches=touches,
            original_direction=direction,
        )
    return None


def _detect_turn(
    ts: list[int],
    opens: list[float],
    highs: list[float],
    lows: list[float],
    closes: list[float],
    atr: float,
    t: int,
    swing_high: int,
    swing_low: int,
) -> LiquidityZone | None:
    """Require a confirmed prior swing and two consecutive closes beyond it for PP."""
    if t < 15 or atr <= 1e-12:
        return None
    direction: ZoneDirection
    kind: ZoneKind = "PP"
    if swing_high >= 0 and closes[t - 2] <= highs[swing_high] < min(closes[t - 1], closes[t]):
        direction, p = "BULL", swing_high
        top, bottom = highs[p], max(opens[p], closes[p])
    elif swing_low >= 0 and closes[t - 2] >= lows[swing_low] > max(closes[t - 1], closes[t]):
        direction, p = "BEAR", swing_low
        top, bottom = min(opens[p], closes[p]), lows[p]
    else:
        p = t
        kind = "WICK_REJECTION"
        upper = highs[t] - max(opens[t], closes[t])
        lower = min(opens[t], closes[t]) - lows[t]
        if max(upper, lower) < 0.45 * atr:
            return None
        if upper >= lower and highs[t] > max(highs[t - 6 : t]):
            direction, top, bottom = "BEAR", highs[t], highs[t] - upper
        elif lower > upper and lows[t] < min(lows[t - 6 : t]):
            direction, top, bottom = "BULL", lows[t] + lower, lows[t]
        else:
            return None
    if top <= bottom:
        top, bottom = highs[p], lows[p]
    ts_p = ts[p]
    return LiquidityZone(
        zone_id="",
        kind=kind,
        construct="SWING_BREAK" if kind == "PP" else "WICK_REJECTION",
        direction=direction,
        state="ACTIVE",
        start_idx=p,
        end_idx=p,
        confirmed_idx=t,
        start_ts=ts_p,
        end_ts=ts_p,
        confirmed_ts=ts[t],
        top=top,
        bottom=bottom,
        poc=(top + bottom) * 0.5,
        touches=1,
        original_direction=direction,
    )


def compute_liquidity_detector(
    ohlcv: OHLCVArrays, *, market: str = "futures", symbol: str = "", tf: str = ""
) -> LiquidityDetectorResult:
    """Run strictly causal PT Liquidity Detector on OHLCV arrays (exact prefix equality 1..N)."""
    n = len(ohlcv)
    active_bull = np.zeros(n, dtype=np.int64)
    active_bear = np.zeros(n, dtype=np.int64)
    pp_sig = np.zeros(n, dtype=np.int64)
    trap_sig = np.zeros(n, dtype=np.int64)
    double_trap_sig = np.zeros(n, dtype=np.int64)
    mitigated_sig = np.zeros(n, dtype=np.bool_)

    if n == 0:
        return LiquidityDetectorResult(
            zones=(),
            active_bull_count=active_bull,
            active_bear_count=active_bear,
            pp_signal=pp_sig,
            trap_signal=trap_sig,
            double_trap_signal=double_trap_sig,
            mitigated_signal=mitigated_sig,
            first_touch_events=(),
        )

    atr_arr = atr_wilder(ohlcv.high, ohlcv.low, ohlcv.close, period=14)
    zones: list[LiquidityZone] = []
    active_indices: list[int] = []
    first_touches: list[FirstTouchEvent] = []
    last_base_end = -1
    pivot_h, pivot_l = causal_pivot_confirmations(ohlcv.high, ohlcv.low)
    swing_high = swing_low = -1
    watching: list[int] = []

    def identified(z: LiquidityZone) -> LiquidityZone:
        key = f"{market}:{symbol}:{tf}:{z.kind}:{z.start_ts}:{z.confirmed_ts}"
        return replace(z, zone_id=key)

    open_ts_l: list[int] = ohlcv.open_ts.tolist()
    opens_l: list[float] = ohlcv.open.tolist()
    highs_l: list[float] = ohlcv.high.tolist()
    lows_l: list[float] = ohlcv.low.tolist()
    closes_l: list[float] = ohlcv.close.tolist()
    volumes_l: list[float] = ohlcv.volume.tolist()
    atr_l: list[float] = atr_arr.tolist()
    body_ok_l: list[bool] = (np.abs(ohlcv.close - ohlcv.open) >= (0.45 * atr_arr)).tolist()

    for t in range(n):
        ts_t = open_ts_l[t]
        o_t = opens_l[t]
        h_t = highs_l[t]
        l_t = lows_l[t]
        c_t = closes_l[t]
        atr_t = atr_l[t]

        # 1. Advance lifecycle of active zones with bar t
        still_active: list[int] = []
        bull_c = 0
        bear_c = 0
        # Keep observing a consumed level for two more bars without allowing another entry.
        prior_watch = watching
        watching = []
        for idx in active_indices + prior_watch:
            z = zones[idx]
            is_bull = z.direction == "BULL"
            if t >= z.confirmed_idx + 3:
                a, b, c = closes_l[t - 2], closes_l[t - 1], c_t
                inside = (
                    z.bottom <= a <= z.top and z.bottom <= b <= z.top and z.bottom <= c <= z.top
                )
                alternating = (a < z.bottom and b > z.top and c < z.bottom) or (
                    a > z.top and b < z.bottom and c > z.top
                )
                if inside or alternating:
                    zones[idx] = replace(z, state="CHOPPED", swept_idx=t, swept_ts=ts_t)
                    continue
            if z.kind in ("BASE", "MICRO_BASE", "RANGE") and (
                (is_bull and c_t < z.bottom - 0.15 * atr_t and c_t < o_t)
                or (not is_bull and c_t > z.top + 0.15 * atr_t and c_t > o_t)
            ):
                zones[idx] = replace(z, state="INVALIDATED", swept_idx=t, swept_ts=ts_t)
                continue
            if z.state == "MITIGATED":
                if z.swept_idx is not None and t < z.swept_idx + 2:
                    watching.append(idx)
                continue
            if not (
                (l_t <= z.top and h_t >= z.bottom) or (h_t < z.bottom if is_bull else l_t > z.top)
            ):
                still_active.append(idx)
                if is_bull:
                    bull_c += 1
                else:
                    bear_c += 1
                continue
            updated, is_mit, is_trap, is_dtrap, ft = _advance_zone_lifecycle(
                z,
                bar_idx=t,
                bar_ts=ts_t,
                o=o_t,
                h=h_t,
                lo=l_t,
                c=c_t,
                atr_val=atr_t,
            )
            zones[idx] = updated
            if ft is not None:
                first_touches.append(ft)
            if is_mit:
                mitigated_sig[t] = True
                watching.append(idx)
            if is_trap:
                trap_sig[t] = 1 if updated.flipped_direction == "BULL" else -1
            if is_dtrap:
                double_trap_sig[t] = 1 if updated.direction == "BULL" else -1
            if updated.state != "MITIGATED":
                still_active.append(idx)
                if updated.direction == "BULL":
                    bull_c += 1
                else:
                    bear_c += 1
        active_indices = still_active

        # 2. Detect new base / micro-base / range breaking out at bar t (only for t >= 15)
        if t >= 15 and body_ok_l[t]:
            new_base = _detect_base_at_bar(
                open_ts_l, opens_l, highs_l, lows_l, closes_l, volumes_l, atr_t, t, last_base_end
            )
            if new_base is not None:
                construct = _classify_construct(
                    kind=new_base.kind,
                    start_idx=new_base.start_idx,
                    bottom=new_base.bottom,
                    top=new_base.top,
                    atr_val=atr_t,
                    existing=zones,
                )
                zones.append(identified(replace(new_base, construct=construct)))
                active_indices.append(len(zones) - 1)
                last_base_end = new_base.end_idx
                if new_base.direction == "BULL":
                    bull_c += 1
                else:
                    bear_c += 1

        # The swing must already be confirmed before the first breakout close.
        if t >= 2:
            if pivot_h[t - 2] >= 0:
                swing_high = int(pivot_h[t - 2])
            if pivot_l[t - 2] >= 0:
                swing_low = int(pivot_l[t - 2])
        new_pp = _detect_turn(
            open_ts_l, opens_l, highs_l, lows_l, closes_l, atr_t, t, swing_high, swing_low
        )
        if new_pp is not None:
            zones.append(identified(new_pp))
            active_indices.append(len(zones) - 1)
            if new_pp.kind == "PP":
                pp_sig[t] = 1 if new_pp.direction == "BULL" else -1
                if new_pp.direction == "BULL":
                    swing_high = -1
                else:
                    swing_low = -1
            if new_pp.direction == "BULL":
                bull_c += 1
            else:
                bear_c += 1

        active_bull[t] = bull_c
        active_bear[t] = bear_c

    return LiquidityDetectorResult(
        zones=tuple(zones),
        active_bull_count=active_bull,
        active_bear_count=active_bear,
        pp_signal=pp_sig,
        trap_signal=trap_sig,
        double_trap_signal=double_trap_sig,
        mitigated_signal=mitigated_sig,
        first_touch_events=tuple(first_touches),
    )
