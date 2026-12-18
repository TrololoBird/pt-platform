"""PT Peak & Dump — causal mean-reversion overheat/capitulation detector (3 grades).

Methodology (docs/MASTER_PLAN.md & docs/references/01_pt_peak_and_dump.jpg):
- Z_dev = (C - EMA_20) / ATR_14, V_spike = V / SMA_50(V), RSI_7.
- Diamond (Ромб):  |Z_dev| > 2.5 and RSI_7 (> 78 PEAK / < 22 DUMP).
- Golden (Золотой): Diamond + V_spike > 2.2 + rejection wick >= 35% of candle range.
- Sniper (Снайпер): Golden + |Z_dev| > 3.2 (Порог ★) + (OI drop if fresh, OR candle delta div).
- Strictly causal on closed candles (k.x == True).
"""

from __future__ import annotations

from dataclasses import dataclass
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
    grade_code: IntArr  # 0=none, +1/+2/+3 = DUMP (LONG) diamond/golden/sniper, -1/-2/-3 = PEAK
    z_dev: FloatArr
    v_spike: FloatArr
    threshold_star_high: float
    overheat_zone: float
    interest_zone: float
    threshold_star_low: float
    status: str


def compute_peak_dump(
    ohlcv: OHLCVArrays,
    *,
    oi_fresh: bool = True,
    z_diamond: float = 2.5,
    z_sniper: float = 3.2,
    v_spike_golden: float = 2.2,
    wick_min_ratio: float = 0.35,
) -> PeakDumpResult:
    """Compute strictly causal PT Peak & Dump signals."""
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
        )

    ema20 = ema(ohlcv.close, period=20)
    atr14 = np.maximum(atr_wilder(ohlcv.high, ohlcv.low, ohlcv.close, period=14), 1e-12)
    rsi7 = rsi_wilder(ohlcv.close, period=7)
    vol_sma50 = np.maximum(rolling_mean(ohlcv.volume, window=50), 1e-12)

    z_dev = (ohlcv.close - ema20) / atr14
    v_spike = ohlcv.volume / vol_sma50

    bar_range = np.maximum(ohlcv.high - ohlcv.low, 1e-12)
    body_top = np.maximum(ohlcv.open, ohlcv.close)
    body_bot = np.minimum(ohlcv.open, ohlcv.close)
    upper_wick_ratio = (ohlcv.high - body_top) / bar_range
    lower_wick_ratio = (body_bot - ohlcv.low) / bar_range

    # Candle taker delta direction: > 0 net buying, < 0 net selling
    bar_delta = 2.0 * ohlcv.taker_buy_quote_volume - ohlcv.quote_volume

    oi_drop = np.zeros(n, dtype=np.bool_)
    if oi_fresh and ohlcv.open_interest is not None and n >= 2:
        oi_drop[1:] = (ohlcv.open_interest[1:] > 0) & (
            ohlcv.open_interest[1:] < ohlcv.open_interest[:-1]
        )

    peak_diamond = (z_dev > z_diamond) & (rsi7 > 78.0)
    dump_diamond = (z_dev < -z_diamond) & (rsi7 < 22.0)

    peak_golden = peak_diamond & (v_spike > v_spike_golden) & (upper_wick_ratio >= wick_min_ratio)
    dump_golden = dump_diamond & (v_spike > v_spike_golden) & (lower_wick_ratio >= wick_min_ratio)

    # Sniper: Golden + |Z_dev| > 3.2 + (OI drop OR candle delta divergence)
    peak_sniper = peak_golden & (z_dev > z_sniper) & (oi_drop | (bar_delta < 0.0))
    dump_sniper = dump_golden & (z_dev < -z_sniper) & (oi_drop | (bar_delta > 0.0))

    grade_code = np.zeros(n, dtype=np.int64)
    grade_code = np.where(dump_diamond, 1, grade_code)
    grade_code = np.where(dump_golden, 2, grade_code)
    grade_code = np.where(dump_sniper, 3, grade_code)
    grade_code = np.where(peak_diamond, -1, grade_code)
    grade_code = np.where(peak_golden, -2, grade_code)
    grade_code = np.where(peak_sniper, -3, grade_code)

    # Require warmup (>= 14 bars) before emitting events
    if n > 0:
        grade_code[: min(14, n)] = 0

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

    last_ema = float(ema20[-1])
    last_atr = float(atr14[-1])
    last_z = float(z_dev[-1])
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

    return PeakDumpResult(
        events=tuple(events),
        grade_code=grade_code,
        z_dev=z_dev,
        v_spike=v_spike,
        threshold_star_high=last_ema + z_sniper * last_atr,
        overheat_zone=last_ema + z_diamond * last_atr,
        interest_zone=last_ema - z_diamond * last_atr,
        threshold_star_low=last_ema - z_sniper * last_atr,
        status=status,
    )
