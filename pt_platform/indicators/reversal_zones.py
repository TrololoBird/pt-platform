"""PT Зоны разворота — causal 1D spot macro-bottom and capitulation monitor.

Methodology:
- Adaptive Macro Floor = min(EMA_100(low) - k * ATR_50, EMA_21(low) - 0.65 * ATR_14).
- Regimes: NEAR_FLOOR, BELOW_FLOOR (breakdown below floor), RECLAIM (close back above floor).
- Signed distance to Macro Floor in ATR_14 units.
- Measurable fading selling pressure & strict episode re-arming (no solid walls of red dots).
- Zero-range / zero-volume guard returns neutral status.
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from typing import Literal

import numpy as np

from pt_platform.indicators.common import (
    BoolArr,
    FloatArr,
    OHLCVArrays,
    atr_wilder,
    ema,
)

ReversalRegime = Literal["ABOVE_FLOOR", "NEAR_FLOOR", "BELOW_FLOOR", "RECLAIM", "NEUTRAL"]


@dataclass(frozen=True, slots=True)
class ReversalZonesResult:
    """Complete causal output of PT Зоны разворота."""

    macro_floor: FloatArr
    capitulation_index: FloatArr
    capitulation_ema: FloatArr
    touch_signal: BoolArr
    accumulation_bar: BoolArr
    drawdown_pct: FloatArr
    distance_atr: FloatArr
    regime: ReversalRegime
    status: str
    formula_version: str = "v2_dual_ema"


def _causal_rolling_max(arr: FloatArr, window: int) -> FloatArr:
    """O(N) strictly causal sliding-window maximum via monotonic deque."""
    n = arr.shape[0]
    if n == 0:
        return np.empty(0, dtype=np.float64)
    out = np.empty(n, dtype=np.float64)
    dq: deque[int] = deque()
    for i in range(n):
        val = float(arr[i])
        while dq and dq[0] <= i - window:
            dq.popleft()
        while dq and float(arr[dq[-1]]) <= val:
            dq.pop()
        dq.append(i)
        out[i] = float(arr[dq[0]])
    return out


def compute_reversal_zones(
    ohlcv: OHLCVArrays,
    *,
    floor_ema_period: int = 100,
    floor_atr_period: int = 50,
    floor_k: float = 0.85,
    high_lookback: int = 240,
) -> ReversalZonesResult:
    """Compute strictly causal PT Зоны разворота (designed primarily for 1D)."""
    n = len(ohlcv)
    if n == 0:
        empty_f = np.empty(0, dtype=np.float64)
        empty_b = np.empty(0, dtype=np.bool_)
        return ReversalZonesResult(
            macro_floor=empty_f,
            capitulation_index=empty_f,
            capitulation_ema=empty_f,
            touch_signal=empty_b,
            accumulation_bar=empty_b,
            drawdown_pct=empty_f,
            distance_atr=empty_f,
            regime="NEUTRAL",
            status="Нет данных",
        )

    ema_low = ema(ohlcv.low, period=floor_ema_period)
    ema_fast_low = ema(ohlcv.low, period=21)
    atr50 = atr_wilder(ohlcv.high, ohlcv.low, ohlcv.close, period=floor_atr_period)
    atr14 = atr_wilder(ohlcv.high, ohlcv.low, ohlcv.close, period=14)
    slow_floor = ema_low - floor_k * atr50
    fast_floor = ema_fast_low - 0.65 * atr14
    macro_floor = np.maximum(np.minimum(slow_floor, fast_floor), 1e-12)

    roll_high = np.maximum(_causal_rolling_max(ohlcv.high, window=high_lookback), 1e-12)
    drawdown_pct = np.clip((roll_high - ohlcv.close) / roll_high * 100.0, 0.0, 100.0)
    safe_atr14 = np.maximum(atr14, 1e-12)
    distance_atr = (ohlcv.close - macro_floor) / safe_atr14

    vol_ratio = atr14 / np.maximum(atr50, 1e-12)
    compression_score = np.clip((1.15 - vol_ratio) / 0.75, 0.0, 1.0)

    dist_ratio = ohlcv.low / macro_floor
    floor_proximity = np.clip((1.30 - dist_ratio) / 0.30, 0.0, 1.0)

    # Measurable fading selling pressure: requires positive volume & buyer step-in
    has_vol = ohlcv.quote_volume > 1e-12
    q_vol = np.maximum(ohlcv.quote_volume, 1e-12)
    buy_share = np.where(
        has_vol, np.clip(ohlcv.taker_buy_quote_volume / q_vol, 0.0, 1.0), 0.0
    )
    red_body = np.maximum(ohlcv.open - ohlcv.close, 0.0)
    prev_red_body = np.empty(n, dtype=np.float64)
    prev_red_body[0] = red_body[0]
    if n > 1:
        prev_red_body[1:] = red_body[:-1]
    shrinking_sell = (ohlcv.close > ohlcv.open) | (
        (prev_red_body > 1e-12) & (red_body < 0.65 * prev_red_body)
    )
    fading_sell = has_vol & (buy_share >= 0.45) & shrinking_sell

    dd_component = np.clip(drawdown_pct / 85.0, 0.0, 1.0)
    raw_cap = (0.45 * dd_component + 0.30 * floor_proximity + 0.25 * compression_score) * 100.0
    capitulation_index = np.where(atr14 > 1e-12, np.clip(raw_cap, 0.0, 100.0), 0.0)
    capitulation_ema = ema(capitulation_index, period=14)

    # Zero-range / zero-volume bars cannot trigger touch or accumulation
    raw_touch = (
        has_vol
        & (atr14 > 1e-12)
        & (ohlcv.low <= 1.03 * macro_floor)
        & (drawdown_pct >= 25.0)
    )
    warmup = 20

    # Strict episode deduplication: re-arms only when price exits floor zone without touching
    touch_signal = np.zeros(n, dtype=np.bool_)
    touch_armed = accum_armed = True
    last_touch_low = last_accum_low = float("inf")
    accumulation_bar = np.zeros(n, dtype=np.bool_)
    qualifies = (fading_sell & (capitulation_index >= 55.0)).tolist()
    dist_atr_l: list[float] = distance_atr.tolist()
    raw_touch_l: list[bool] = raw_touch.tolist()
    lows_l: list[float] = ohlcv.low.tolist()
    for i in range(n):
        if i < warmup:
            continue
        if not raw_touch_l[i]:
            if dist_atr_l[i] >= 0.5:
                touch_armed = accum_armed = True
            continue
        low_i = lows_l[i]
        if touch_armed or low_i < last_touch_low * 0.94:
            touch_signal[i] = True
            touch_armed = False
            last_touch_low = low_i
        if qualifies[i] and (accum_armed or low_i < last_accum_low * 0.94):
            accumulation_bar[i] = True
            accum_armed = False
            last_accum_low = low_i

    # Determine final regime & status using both previous and current dynamic Macro Floor
    last_atr = float(atr14[-1])
    last_vol = float(ohlcv.quote_volume[-1])
    last_close = float(ohlcv.close[-1])
    last_floor = float(macro_floor[-1])
    last_dist_atr = float(distance_atr[-1])
    prev_floor = float(macro_floor[-2]) if n >= 2 else last_floor
    prev_below = n >= 2 and float(ohlcv.close[-2]) < prev_floor

    if last_atr <= 1e-12 or last_vol <= 1e-12:
        regime: ReversalRegime = "NEUTRAL"
        status = "Вне зоны дна"
    elif prev_below and last_close >= last_floor and last_close >= prev_floor:
        regime = "RECLAIM"
        status = "Возврат выше динамического Macro Floor"
    elif last_close < last_floor:
        regime = "BELOW_FLOOR"
        status = "Провал ниже динамического Macro Floor"
    elif last_dist_atr <= 0.6:
        regime = "NEAR_FLOOR"
        status = (
            "Зона набора дна" if bool(accumulation_bar[-1]) else "У динамического Macro Floor"
        )
    else:
        regime = "ABOVE_FLOOR"
        status = "Высокая капитуляция" if float(capitulation_index[-1]) >= 55.0 else "Вне зоны дна"

    return ReversalZonesResult(
        macro_floor=macro_floor,
        capitulation_index=capitulation_index,
        capitulation_ema=capitulation_ema,
        touch_signal=touch_signal,
        accumulation_bar=accumulation_bar,
        drawdown_pct=drawdown_pct,
        distance_atr=distance_atr,
        regime=regime,
        status=status,
    )
