"""PT Peak & Dump — causal mean-reversion overheat/capitulation detector (3 grades).

Methodology:
- Z_dev = (C - EMA_20) / ATR_14, V_spike = V / SMA_50(V), RSI_7.
- Diamond: |Z_dev| > 2.5 and RSI_7 (> 78 PEAK / < 22 DUMP).
- Golden:  Diamond + V_spike > 2.2 + rejection wick >= 35% of candle range.
- Sniper:  Golden + |Z_dev| > 3.2 (Порог ★) + (per-bar fresh OI drop <= 600s OR delta div).
- Episode & grade-upgrade deduplication: emits once on episode start and on grade
  upgrade (DIAMOND -> GOLDEN -> SNIPER), re-arming when |Z_dev| returns inside 1.5.
- Marks incomplete SMA_50 volume window (`vol_window_complete`).
"""

from __future__ import annotations

from dataclasses import dataclass
from math import isfinite
from typing import Literal

import numpy as np

from pt_platform.indicators.common import (
    FloatArr,
    IntArr,
    OHLCVArrays,
    atr_wilder,
    ema,
    rolling_mean,
    rsi_wilder,
)

PeakDumpGrade = Literal["DIAMOND", "GOLDEN", "SNIPER"]
PeakDumpSide = Literal["PEAK", "DUMP"]

OI_MAX_AGE_MS = 600_000


@dataclass(frozen=True, slots=True)
class PeakDumpEvent:
    """Single causally locked Peak & Dump signal on closed bar idx."""

    bar_idx: int
    open_ts: int
    side: PeakDumpSide
    grade: PeakDumpGrade
    price: float
    z_dev: float
    rsi7: float
    v_spike: float
    wick_ratio: float


@dataclass(frozen=True, slots=True)
class PeakDumpResult:
    """Complete causal output of PT Peak & Dump."""

    events: tuple[PeakDumpEvent, ...]
    grade_code: IntArr  # 0=none, +1/+2/+3 = DUMP (LONG), -1/-2/-3 = PEAK (SHORT)
    z_dev: FloatArr
    v_spike: FloatArr
    threshold_star_high: float
    overheat_zone: float
    interest_zone: float
    threshold_star_low: float
    status: str
    vol_window_complete: bool = True


def compute_peak_dump(
    ohlcv: OHLCVArrays,
    *,
    z_diamond: float = 2.5,
    z_sniper: float = 3.2,
    v_spike_golden: float = 2.2,
    wick_min_ratio: float = 0.35,
) -> PeakDumpResult:
    """Compute strictly causal PT Peak & Dump signals with per-bar OI freshness & episode dedup."""
    if not 0 < z_diamond < z_sniper:
        raise ValueError("Expected 0 < z_diamond < z_sniper")
    n = len(ohlcv)
    if n == 0:
        empty_f = np.empty(0, dtype=np.float64)
        return PeakDumpResult(
            events=(),
            grade_code=np.empty(0, dtype=np.int64),
            z_dev=empty_f,
            v_spike=empty_f,
            threshold_star_high=0.0,
            overheat_zone=0.0,
            interest_zone=0.0,
            threshold_star_low=0.0,
            status="Нейтрально",
            vol_window_complete=False,
        )

    safe_close = np.nan_to_num(ohlcv.close, nan=0.0, posinf=0.0, neginf=0.0)
    eps_p = np.maximum(np.abs(safe_close) * 1e-8, 1e-30)
    ema20 = ema(ohlcv.close, period=20)
    raw_atr = atr_wilder(ohlcv.high, ohlcv.low, ohlcv.close, period=14)
    atr_ok = np.isfinite(raw_atr) & (raw_atr > eps_p)
    atr14 = np.where(atr_ok, raw_atr, eps_p)
    rsi7 = rsi_wilder(ohlcv.close, period=7)
    vol_clean = np.nan_to_num(ohlcv.volume, nan=0.0, posinf=0.0, neginf=0.0)
    vol_sma_raw = rolling_mean(vol_clean, window=50)
    vol_ok = np.isfinite(vol_sma_raw) & (vol_sma_raw > 0.0)
    vol_sma50 = np.where(vol_ok, vol_sma_raw, 1.0)

    z_dev = np.divide(
        ohlcv.close - ema20,
        atr14,
        out=np.zeros(n, dtype=np.float64),
        where=atr_ok & np.isfinite(ohlcv.close) & np.isfinite(ema20),
    )
    v_spike = np.divide(vol_clean, vol_sma50, out=np.zeros(n, dtype=np.float64), where=vol_ok)

    raw_range = ohlcv.high - ohlcv.low
    range_ok = np.isfinite(raw_range) & (raw_range > eps_p)
    bar_range = np.where(range_ok, raw_range, eps_p)
    body_top = np.maximum(ohlcv.open, ohlcv.close)
    body_bot = np.minimum(ohlcv.open, ohlcv.close)
    upper_wick_ratio = np.divide(
        ohlcv.high - body_top, bar_range, out=np.zeros(n, dtype=np.float64), where=range_ok
    )
    lower_wick_ratio = np.divide(
        body_bot - ohlcv.low, bar_range, out=np.zeros(n, dtype=np.float64), where=range_ok
    )

    q_vol_clean = np.nan_to_num(ohlcv.quote_volume, nan=0.0, posinf=0.0, neginf=0.0)
    tb_clean = np.nan_to_num(ohlcv.taker_buy_quote_volume, nan=0.0, posinf=0.0, neginf=0.0)
    bar_delta = 2.0 * tb_clean - q_vol_clean

    # Strictly causal per-bar OI drop: two distinct valid positive OI points & age <= 600s at bar t
    oi_drop = np.zeros(n, dtype=np.bool_)
    oi, ts, valid = ohlcv.open_interest, ohlcv.oi_ts_ms, ohlcv.oi_valid
    if oi is not None and ts is not None and valid is not None and ohlcv.close_ts is not None:
        prev, prev_ts, prev_valid = ohlcv.oi_prev_value, ohlcv.oi_prev_ts_ms, ohlcv.oi_prev_valid
        if prev is None and prev_ts is None and prev_valid is None:
            # Direct bar series without intra-bar samples. Never wrap the last bar to the first.
            prev = np.r_[np.nan, oi[:-1]]
            prev_ts = np.r_[0, ts[:-1]]
            prev_valid = np.r_[False, valid[:-1]]
        if prev is not None and prev_ts is not None and prev_valid is not None:
            oi_drop = (
                valid & prev_valid & np.isfinite(oi) & np.isfinite(prev)
                & (prev > oi) & (oi > 0) & (prev_ts > 0) & (prev_ts < ts)
                & (ts <= ohlcv.close_ts) & (ohlcv.close_ts - prev_ts <= OI_MAX_AGE_MS)
            )

    peak_diamond = (z_dev > z_diamond) & (rsi7 > 78.0)
    dump_diamond = (z_dev < -z_diamond) & (rsi7 < 22.0)

    peak_golden = peak_diamond & (v_spike > v_spike_golden) & (upper_wick_ratio >= wick_min_ratio)
    dump_golden = dump_diamond & (v_spike > v_spike_golden) & (lower_wick_ratio >= wick_min_ratio)

    peak_sniper = peak_golden & (z_dev > z_sniper) & (oi_drop | (bar_delta < 0.0))
    dump_sniper = dump_golden & (z_dev < -z_sniper) & (oi_drop | (bar_delta > 0.0))

    raw_grade = np.zeros(n, dtype=np.int64)
    raw_grade = np.where(dump_diamond, 1, raw_grade)
    raw_grade = np.where(dump_golden, 2, raw_grade)
    raw_grade = np.where(dump_sniper, 3, raw_grade)
    raw_grade = np.where(peak_diamond, -1, raw_grade)
    raw_grade = np.where(peak_golden, -2, raw_grade)
    raw_grade = np.where(peak_sniper, -3, raw_grade)
    raw_grade[: min(14, n)] = 0

    # Episode & grade-upgrade deduplication (eliminates consecutive DIAMOND spam in trends)
    grade_code = np.zeros(n, dtype=np.int64)
    peak_best = 0
    dump_best = 0
    reset_z = 1.5
    for i in range(14, n):
        zi = float(z_dev[i])
        if zi < reset_z:
            peak_best = 0
        if zi > -reset_z:
            dump_best = 0
        code = int(raw_grade[i])
        if code > 0 and code > dump_best:
            grade_code[i] = code
            dump_best = code
        elif code < 0 and (-code) > peak_best:
            grade_code[i] = code
            peak_best = -code

    events: list[PeakDumpEvent] = []
    event_indices = np.nonzero(grade_code != 0)[0]
    grade_map: dict[int, PeakDumpGrade] = {1: "DIAMOND", 2: "GOLDEN", 3: "SNIPER"}
    for idx_np in event_indices:
        i = int(idx_np)
        code = int(grade_code[i])
        side: PeakDumpSide = "DUMP" if code > 0 else "PEAK"
        grade = grade_map[abs(code)]
        wick_r = float(lower_wick_ratio[i] if side == "DUMP" else upper_wick_ratio[i])
        price = float(ohlcv.low[i] if side == "DUMP" else ohlcv.high[i])
        events.append(
            PeakDumpEvent(
                bar_idx=i,
                open_ts=int(ohlcv.open_ts[i]),
                side=side,
                grade=grade,
                price=price,
                z_dev=round(float(z_dev[i]), 3),
                rsi7=round(float(rsi7[i]), 2),
                v_spike=round(float(v_spike[i]), 2),
                wick_ratio=round(wick_r, 3),
            )
        )

    last_ema = float(ema20[-1]) if isfinite(ema20[-1]) else 0.0
    last_atr = float(atr14[-1]) if isfinite(atr14[-1]) else 0.0
    last_z = float(z_dev[-1]) if isfinite(z_dev[-1]) else 0.0
    if last_z > z_sniper:
        status = "Порог ★ (Перегрев)"
    elif last_z > z_diamond:
        status = "Зона перегрева"
    elif last_z < -z_sniper:
        status = "Порог ★ (Капитуляция)"
    elif last_z < -z_diamond:
        status = "Зона интереса"
    else:
        status = "Нейтрально"

    def _safe_lvl(val: float) -> float:
        return max(val, 0.0) if isfinite(val) else 0.0

    return PeakDumpResult(
        events=tuple(events),
        grade_code=grade_code,
        z_dev=z_dev,
        v_spike=v_spike,
        threshold_star_high=_safe_lvl(last_ema + z_sniper * last_atr),
        overheat_zone=_safe_lvl(last_ema + z_diamond * last_atr),
        interest_zone=_safe_lvl(last_ema - z_diamond * last_atr),
        threshold_star_low=_safe_lvl(last_ema - z_sniper * last_atr),
        status=status,
        vol_window_complete=n >= 50,
    )
