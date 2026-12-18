"""PT Liquidity Detector — pure NumPy causal institutional base, range, and PP detector.

Methodology (docs/MASTER_PLAN.md):
- Bases: 4+ boundary touches, compression Range / ATR_14 <= threshold, displacement exit >= 1.2 ATR,
  plus POC price level.
- Micro-bases: compact 3-5 bar compression with displacement (grey boxes).
- Ranges: wider 12-35 bar consolidation with 4+ boundary touches.
- 4 constructs: PURE_BASE, BASE_PLUS_BASE, BASE_ON_BASE, BASE_IN_BASE.
- ПереПриор (ПП): extreme candle wick confirmed strictly causally after 2 full body closes.
- Lifecycle: 1st touch with reaction -> MITIGATED (removed from active bands);
  full break-through -> TRAP (polarity flip); pierce-through & reclaim -> DOUBLE_TRAP (ACTIVE).
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from typing import Literal

import numpy as np

from pt_platform.indicators.common import BoolArr, FloatArr, IntArr, OHLCVArrays, atr_wilder

ZoneKind = Literal["BASE", "MICRO_BASE", "RANGE", "PP"]
ZoneConstruct = Literal["PURE_BASE", "BASE_PLUS_BASE", "BASE_ON_BASE", "BASE_IN_BASE", "PP_WICK"]
ZoneState = Literal["ACTIVE", "MITIGATED", "TRAP", "DOUBLE_TRAP"]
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
    flipped_direction: ZoneDirection | None = None


@dataclass(frozen=True, slots=True)
class LiquidityDetectorResult:
    """Complete causal output of PT Liquidity Detector."""

    zones: tuple[LiquidityZone, ...]
    active_bull_count: IntArr
    active_bear_count: IntArr
    pp_signal: IntArr
    trap_signal: IntArr
    mitigated_signal: BoolArr


def _count_boundary_touches(
    highs: FloatArr,
    lows: FloatArr,
    top: float,
    bottom: float,
    tol: float,
) -> tuple[int, int]:
    top_touches = int(np.sum(highs >= top - tol))
    bot_touches = int(np.sum(lows <= bottom + tol))
    return top_touches, bot_touches


def _compute_poc(
    highs: FloatArr,
    lows: FloatArr,
    closes: FloatArr,
    volumes: FloatArr,
) -> float:
    typical = (highs + lows + closes) / 3.0
    vol_sum = float(np.sum(volumes))
    if vol_sum <= 1e-12:
        return float(np.mean(typical))
    return float(np.sum(typical * volumes) / vol_sum)


def _classify_construct(
    *,
    kind: ZoneKind,
    start_idx: int,
    bottom: float,
    top: float,
    atr_val: float,
    existing: list[LiquidityZone],
) -> ZoneConstruct:
    for prev in reversed(existing[-12:]):
        if prev.kind == "PP":
            continue
        overlap_low = max(bottom, prev.bottom)
        overlap_high = min(top, prev.top)
        overlap = max(0.0, overlap_high - overlap_low)
        min_h = max(min(top - bottom, prev.top - prev.bottom), 1e-12)
        if (
            kind == "MICRO_BASE"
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
) -> tuple[LiquidityZone, bool, bool]:
    """Update one zone causally with bar *bar_idx*.

    Returns `(updated_zone, became_mitigated, became_trap)`.
    """
    if zone.state == "MITIGATED":
        return zone, False, False

    is_bull = zone.direction == "BULL"
    touched = lo <= zone.top if is_bull else h >= zone.bottom
    if not touched:
        return zone, False, False

    if zone.state != "TRAP":
        broke_through = (
            c < zone.bottom - 0.15 * atr_val if is_bull else c > zone.top + 0.15 * atr_val
        )
        if broke_through:
            flipped: ZoneDirection = "BEAR" if is_bull else "BULL"
            return (
                replace(
                    zone,
                    state="TRAP",
                    direction=flipped,
                    trap_idx=bar_idx,
                    flipped_direction=flipped,
                ),
                False,
                True,
            )
        reclaimed = (
            (lo < zone.bottom and c >= zone.bottom and c > o)
            if is_bull
            else (h > zone.top and c <= zone.top and c < o)
        )
        if reclaimed:
            return replace(zone, state="DOUBLE_TRAP"), False, False

    return (
        replace(zone, state="MITIGATED", swept_idx=bar_idx, swept_ts=bar_ts),
        True,
        False,
    )


def _detect_base_at_bar(
    ohlcv: OHLCVArrays,
    atr: FloatArr,
    t: int,
    last_base_end: int,
) -> LiquidityZone | None:
    """Try detecting a causal base / micro-base / range breaking out at bar *t*."""
    atr_t = float(atr[t])
    if atr_t <= 1e-12:
        return None

    c_t = float(ohlcv.close[t])
    o_t = float(ohlcv.open[t])
    body_t = abs(c_t - o_t)
    if body_t < 0.45 * atr_t:
        return None

    # Candidate windows: (width, min_touches, max_range_atr, min_disp_atr, kind)
    specs: tuple[tuple[int, int, float, float, ZoneKind], ...] = (
        (10, 4, 2.3, 1.15, "BASE"),
        (14, 4, 2.5, 1.20, "BASE"),
        (7, 4, 2.0, 1.15, "BASE"),
        (4, 3, 1.5, 1.00, "MICRO_BASE"),
        (22, 4, 3.0, 1.25, "RANGE"),
    )

    for width, min_touches, max_range_atr, min_disp_atr, kind in specs:
        start = t - width
        if start < 0 or start <= last_base_end - 2:
            continue
        w_h = ohlcv.high[start:t]
        w_l = ohlcv.low[start:t]
        w_c = ohlcv.close[start:t]
        w_v = ohlcv.volume[start:t]

        top = float(np.max(w_h))
        bottom = float(np.min(w_l))
        height = top - bottom
        if height <= 1e-12 or (height / atr_t) > max_range_atr:
            continue

        tol = max(0.18 * height, 0.15 * atr_t)
        top_t, bot_t = _count_boundary_touches(w_h, w_l, top, bottom, tol)
        touches = top_t + bot_t
        if top_t < 1 or bot_t < 1 or touches < min_touches:
            continue
        if kind != "MICRO_BASE" and (top_t < 2 or bot_t < 2):
            continue

        direction: ZoneDirection | None = None
        if c_t >= top + min_disp_atr * 0.5 * atr_t and (c_t - bottom) >= min_disp_atr * atr_t:
            direction = "BULL"
        elif c_t <= bottom - min_disp_atr * 0.5 * atr_t and (top - c_t) >= min_disp_atr * atr_t:
            direction = "BEAR"
        if direction is None:
            continue

        poc = _compute_poc(w_h, w_l, w_c, w_v)
        return LiquidityZone(
            zone_id=f"{kind}_{ohlcv.open_ts[start]}_{t}",
            kind=kind,
            construct="PURE_BASE",
            direction=direction,
            state="ACTIVE",
            start_idx=start,
            end_idx=t - 1,
            confirmed_idx=t,
            start_ts=int(ohlcv.open_ts[start]),
            end_ts=int(ohlcv.open_ts[t - 1]),
            confirmed_ts=int(ohlcv.open_ts[t]),
            top=top,
            bottom=bottom,
            poc=poc,
            touches=touches,
        )
    return None


def _detect_pp_at_bar(
    ohlcv: OHLCVArrays,
    atr: FloatArr,
    t: int,
    last_pp_idx: int,
) -> LiquidityZone | None:
    """Detect ПереПриор (ПП): extreme wick confirmed causally by 2 full body closes."""
    if t < 10 or t - last_pp_idx < 4:
        return None
    p = t - 2
    atr_p = float(atr[p])
    if atr_p <= 1e-12:
        return None

    o_p = float(ohlcv.open[p])
    h_p = float(ohlcv.high[p])
    l_p = float(ohlcv.low[p])
    c_p = float(ohlcv.close[p])
    body_top_p = max(o_p, c_p)
    body_bot_p = min(o_p, c_p)

    upper_wick = h_p - body_top_p
    lower_wick = body_bot_p - l_p

    o1, c1 = float(ohlcv.open[p + 1]), float(ohlcv.close[p + 1])
    o2, c2 = float(ohlcv.open[t]), float(ohlcv.close[t])

    pp_spec: tuple[ZoneDirection, float, float] | None = None
    if (
        upper_wick >= 0.45 * atr_p
        and h_p >= float(np.max(ohlcv.high[p - 6 : p + 1]))
        and c1 < o1
        and c2 < o2
        and c1 < body_bot_p
        and c2 < c1
    ):
        pp_spec = ("BEAR", h_p, body_top_p)
    elif (
        lower_wick >= 0.45 * atr_p
        and l_p <= float(np.min(ohlcv.low[p - 6 : p + 1]))
        and c1 > o1
        and c2 > o2
        and c1 > body_top_p
        and c2 > c1
    ):
        pp_spec = ("BULL", body_bot_p, l_p)

    if pp_spec is None:
        return None
    direction, top, bottom = pp_spec
    ts_p = int(ohlcv.open_ts[p])
    return LiquidityZone(
        zone_id=f"PP_{direction}_{ts_p}_{t}",
        kind="PP",
        construct="PP_WICK",
        direction=direction,
        state="ACTIVE",
        start_idx=p,
        end_idx=p,
        confirmed_idx=t,
        start_ts=ts_p,
        end_ts=ts_p,
        confirmed_ts=int(ohlcv.open_ts[t]),
        top=top,
        bottom=bottom,
        poc=(top + bottom) * 0.5,
        touches=1,
    )


def compute_liquidity_detector(ohlcv: OHLCVArrays) -> LiquidityDetectorResult:
    """Run strictly causal PT Liquidity Detector on OHLCV arrays."""
    n = len(ohlcv)
    active_bull = np.zeros(n, dtype=np.int64)
    active_bear = np.zeros(n, dtype=np.int64)
    pp_sig = np.zeros(n, dtype=np.int64)
    trap_sig = np.zeros(n, dtype=np.int64)
    mitigated_sig = np.zeros(n, dtype=np.bool_)

    if n < 15:
        return LiquidityDetectorResult(
            zones=(),
            active_bull_count=active_bull,
            active_bear_count=active_bear,
            pp_signal=pp_sig,
            trap_signal=trap_sig,
            mitigated_signal=mitigated_sig,
        )

    atr = atr_wilder(ohlcv.high, ohlcv.low, ohlcv.close, period=14)
    zones: list[LiquidityZone] = []
    active_indices: list[int] = []
    last_base_end = -1
    last_pp_idx = -1
    body_ok = np.abs(ohlcv.close - ohlcv.open) >= (0.45 * atr)

    open_ts = ohlcv.open_ts
    opens = ohlcv.open
    highs = ohlcv.high
    lows = ohlcv.low
    closes = ohlcv.close

    for t in range(n):
        ts_t = int(open_ts[t])
        o_t = float(opens[t])
        h_t = float(highs[t])
        l_t = float(lows[t])
        c_t = float(closes[t])
        atr_t = float(atr[t])

        # 1. Advance lifecycle of active zones with bar t
        still_active: list[int] = []
        bull_c = 0
        bear_c = 0
        for idx in active_indices:
            z = zones[idx]
            updated, is_mit, is_trap = _advance_zone_lifecycle(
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
            if is_mit:
                mitigated_sig[t] = True
            if is_trap:
                trap_sig[t] = 1 if updated.flipped_direction == "BULL" else -1
            if updated.state != "MITIGATED":
                still_active.append(idx)
                if updated.direction == "BULL":
                    bull_c += 1
                else:
                    bear_c += 1
        active_indices = still_active

        # 2. Detect new base / micro-base / range breaking out at bar t
        if bool(body_ok[t]):
            new_base = _detect_base_at_bar(ohlcv, atr, t, last_base_end)
            if new_base is not None:
                construct = _classify_construct(
                    kind=new_base.kind,
                    start_idx=new_base.start_idx,
                    bottom=new_base.bottom,
                    top=new_base.top,
                    atr_val=atr_t,
                    existing=zones,
                )
                zones.append(replace(new_base, construct=construct))
                active_indices.append(len(zones) - 1)
                last_base_end = new_base.end_idx
                if new_base.direction == "BULL":
                    bull_c += 1
                else:
                    bear_c += 1

        # 3. Detect causal ПереПриор (ПП) confirmed at bar t
        new_pp = _detect_pp_at_bar(ohlcv, atr, t, last_pp_idx)
        if new_pp is not None:
            zones.append(new_pp)
            active_indices.append(len(zones) - 1)
            last_pp_idx = t
            pp_sig[t] = 1 if new_pp.direction == "BULL" else -1
            if new_pp.direction == "BULL":
                bull_c += 1
            else:
                bear_c += 1

        # 4. Record causal active counts as of bar t
        active_bull[t] = bull_c
        active_bear[t] = bear_c

    return LiquidityDetectorResult(
        zones=tuple(zones),
        active_bull_count=active_bull,
        active_bear_count=active_bear,
        pp_signal=pp_sig,
        trap_signal=trap_sig,
        mitigated_signal=mitigated_sig,
    )
