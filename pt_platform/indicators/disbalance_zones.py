"""PT Disbalance Zones — causal [-100; +100] multi-factor oscillator and reversal signals.

Methodology (docs/MASTER_PLAN.md & docs/references/04_pt_disbalance_zones.jpg):
- D_t = 100 * tanh((w1 * Z_price + w2 * Z_rsi + w3 * Z_delta) / s)
  where Z_price = (C - EMA_50) / ATR_14,
        Z_rsi   = (RSI_14 - 50) / 15,
        Z_delta = smoothed normalized taker delta from native candle taker_buy_quote_volume.
- Attention zone: |D_t| >= 55.
- Signal: |D_{t-1}| > 65 and oscillator turns back toward zero on closed bar t.
"""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np

from pt_platform.indicators.common import (
    BoolArr,
    FloatArr,
    IntArr,
    OHLCVArrays,
    atr_wilder,
    ema,
    rsi_wilder,
)


@dataclass(frozen=True, slots=True)
class DisbalanceResult:
    """Complete causal output of PT Disbalance Zones."""

    score: FloatArr
    in_attention: BoolArr
    signal: IntArr  # +1 bullish rocket, -1 bearish warning, 0 none
    status: str


def compute_disbalance_zones(
    ohlcv: OHLCVArrays,
    *,
    w_price: float = 0.45,
    w_rsi: float = 0.35,
    w_delta: float = 0.20,
    scale: float = 1.65,
    attention_level: float = 55.0,
    signal_level: float = 65.0,
) -> DisbalanceResult:
    """Compute strictly causal PT Disbalance Zones oscillator in [-100, +100]."""
    n = len(ohlcv)
    if n == 0:
        return DisbalanceResult(
            score=np.empty(0, dtype=np.float64),
            in_attention=np.empty(0, dtype=np.bool_),
            signal=np.empty(0, dtype=np.int64),
            status="Вне зон внимания",
        )

    ema50 = ema(ohlcv.close, period=50)
    atr14 = np.maximum(atr_wilder(ohlcv.high, ohlcv.low, ohlcv.close, period=14), 1e-12)
    rsi14 = rsi_wilder(ohlcv.close, period=14)

    z_price = np.clip((ohlcv.close - ema50) / atr14, -6.0, 6.0)
    z_rsi = (rsi14 - 50.0) / 15.0

    # Normalized candle taker delta in [-1, +1], smoothed with EMA_8 and scaled to z-score range
    q_vol = np.maximum(ohlcv.quote_volume, 1e-12)
    raw_delta_ratio = np.clip(
        (2.0 * ohlcv.taker_buy_quote_volume - ohlcv.quote_volume) / q_vol,
        -1.0,
        1.0,
    )
    z_delta = ema(raw_delta_ratio, period=8) * 4.0

    raw_combo = (w_price * z_price + w_rsi * z_rsi + w_delta * z_delta) / max(scale, 1e-6)
    score = 100.0 * np.tanh(raw_combo)

    in_attention = np.abs(score) >= attention_level
    signal = np.zeros(n, dtype=np.int64)
    if n >= 2:
        reset_level = attention_level * 0.7
        cooldown_bars = 8
        bull_armed = True
        bear_armed = True
        last_bull_idx = -cooldown_bars
        last_bear_idx = -cooldown_bars
        for i in range(1, n):
            prev_v = float(score[i - 1])
            curr_v = float(score[i])
            if curr_v > -reset_level:
                bull_armed = True
            if curr_v < reset_level:
                bear_armed = True
            if (
                prev_v <= -signal_level
                and curr_v > prev_v
                and (bull_armed or (i - last_bull_idx) >= cooldown_bars)
            ):
                signal[i] = 1
                bull_armed = False
                last_bull_idx = i
            elif (
                prev_v >= signal_level
                and curr_v < prev_v
                and (bear_armed or (i - last_bear_idx) >= cooldown_bars)
            ):
                signal[i] = -1
                bear_armed = False
                last_bear_idx = i

    last_val = float(score[-1])
    if last_val <= -attention_level:
        status = "Зона внимания (Лонг)"
    elif last_val >= attention_level:
        status = "Зона внимания (Шорт)"
    else:
        status = "Вне зон внимания"

    return DisbalanceResult(
        score=score,
        in_attention=in_attention,
        signal=signal,
        status=status,
    )
