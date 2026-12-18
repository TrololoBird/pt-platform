"""PT Зоны разворота — causal 1D spot macro-bottom and capitulation monitor.

Methodology (docs/MASTER_PLAN.md & docs/references/03_pt_reversal_zones.jpg):
- Macro Floor = EMA_100(low) - k * ATR_50 (turquoise line under price).
- Capitulation index in [0, 100]: drawdown from causal 180-365d rolling high,
  volatility compression (ATR_14 / ATR_50), and test L_t <= 1.05 * Floor_t
  with fading selling pressure.
- Emits causal touch_signal (red dots) and accumulation_bar (green vertical bars).
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass

import numpy as np

from pt_platform.indicators.common import (
    BoolArr,
    FloatArr,
    OHLCVArrays,
    atr_wilder,
    ema,
)


@dataclass(frozen=True, slots=True)
class ReversalZonesResult:
    """Complete causal output of PT Зоны разворота."""

    macro_floor: FloatArr
    capitulation_index: FloatArr
    capitulation_ema: FloatArr
    touch_signal: BoolArr
    accumulation_bar: BoolArr
    drawdown_pct: FloatArr
    status: str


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
            status="Нет данных",
        )

    ema_low = ema(ohlcv.low, period=floor_ema_period)
    ema_fast_low = ema(ohlcv.low, period=21)
    atr50 = atr_wilder(ohlcv.high, ohlcv.low, ohlcv.close, period=floor_atr_period)
    atr14 = atr_wilder(ohlcv.high, ohlcv.low, ohlcv.close, period=14)
    # Adaptive causal floor: tracks below price even during prolonged downtrends
    slow_floor = ema_low - floor_k * atr50
    fast_floor = ema_fast_low - 0.65 * atr14
    macro_floor = np.maximum(np.minimum(slow_floor, fast_floor), 1e-12)

    roll_high = np.maximum(_causal_rolling_max(ohlcv.high, window=high_lookback), 1e-12)
    drawdown_pct = np.clip((roll_high - ohlcv.close) / roll_high * 100.0, 0.0, 100.0)

    # Volatility compression: lower ATR_14 / ATR_50 near lows indicates seller exhaustion
    vol_ratio = atr14 / np.maximum(atr50, 1e-12)
    compression_score = np.clip((1.15 - vol_ratio) / 0.75, 0.0, 1.0)

    # Proximity to Macro Floor: 1.0 at or below 1.05 * floor, decaying above
    dist_ratio = ohlcv.low / macro_floor
    floor_proximity = np.clip((1.30 - dist_ratio) / 0.30, 0.0, 1.0)

    # Fading selling pressure: taker buy share >= 0.45 or green close
    q_vol = np.maximum(ohlcv.quote_volume, 1e-12)
    buy_share = np.clip(ohlcv.taker_buy_quote_volume / q_vol, 0.0, 1.0)
    fading_sell = (buy_share >= 0.45) | (ohlcv.close >= ohlcv.open)

    dd_component = np.clip(drawdown_pct / 85.0, 0.0, 1.0)
    raw_cap = (0.45 * dd_component + 0.30 * floor_proximity + 0.25 * compression_score) * 100.0
    capitulation_index = np.clip(raw_cap, 0.0, 100.0)
    capitulation_ema = ema(capitulation_index, period=14)

    raw_touch = (ohlcv.low <= 1.03 * macro_floor) & (drawdown_pct >= 25.0)
    warmup = min(20, n)
    raw_touch[:warmup] = False

    # Causal episode deduplication: avoid solid walls of red dots on prolonged dumps
    touch_signal = np.zeros(n, dtype=np.bool_)
    last_touch_idx = -100
    last_touch_low = float("inf")
    for i in range(warmup, n):
        if not bool(raw_touch[i]):
            continue
        low_i = float(ohlcv.low[i])
        new_extreme = low_i < last_touch_low * 0.96
        if (i - last_touch_idx) >= 5 or new_extreme:
            touch_signal[i] = True
            last_touch_idx = i
            last_touch_low = low_i

    accumulation_bar = touch_signal & fading_sell & (capitulation_index >= 55.0)

    last_cap = float(capitulation_index[-1])
    if bool(accumulation_bar[-1]):
        status = "Зона набора дна"
    elif bool(touch_signal[-1]):
        status = "Касание Macro Floor"
    elif last_cap >= 55.0:
        status = "Высокая капитуляция"
    else:
        status = "Вне зоны дна"

    return ReversalZonesResult(
        macro_floor=macro_floor,
        capitulation_index=capitulation_index,
        capitulation_ema=capitulation_ema,
        touch_signal=touch_signal,
        accumulation_bar=accumulation_bar,
        drawdown_pct=drawdown_pct,
        status=status,
    )
