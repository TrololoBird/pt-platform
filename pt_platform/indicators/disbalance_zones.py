"""PT Disbalance Zones — causal [-100; +100] multi-factor oscillator with strict episode dedup.

Methodology:
- D_t = 100 * tanh((w1 * Z_price + w2 * Z_rsi + w3 * Z_delta) / s)
  where Z_price = (C - EMA_50) / ATR_14,
        Z_rsi   = (RSI_14 - 50) / 15,
        Z_delta = EMA_8(normalized taker delta) * 4.
- Attention zone: |D_t| >= 55.
- Strict episode deduplication: a signal fires ONLY when armed, |D_{t-1}| >= 65,
  and oscillator turns back toward zero. Re-arming requires exiting the extreme
  zone (|D_t| < reset_level) — no cooldown bypass spam.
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

    safe_close = np.nan_to_num(ohlcv.close, nan=0.0, posinf=0.0, neginf=0.0)
    eps_p = np.maximum(np.abs(safe_close) * 1e-8, 1e-30)
    ema50 = ema(ohlcv.close, period=50)
    raw_atr = atr_wilder(ohlcv.high, ohlcv.low, ohlcv.close, period=14)
    atr_ok = np.isfinite(raw_atr) & (raw_atr > eps_p)
    atr14 = np.where(atr_ok, raw_atr, eps_p)
    rsi14 = rsi_wilder(ohlcv.close, period=14)

    z_price = np.clip(
        np.divide(
            ohlcv.close - ema50,
            atr14,
            out=np.zeros(n, dtype=np.float64),
            where=atr_ok & np.isfinite(ohlcv.close) & np.isfinite(ema50),
        ),
        -6.0,
        6.0,
    )
    z_rsi = np.where(np.isfinite(rsi14), (rsi14 - 50.0) / 15.0, 0.0)

    q_vol_raw = np.nan_to_num(ohlcv.quote_volume, nan=0.0, posinf=0.0, neginf=0.0)
    tb_raw = np.nan_to_num(ohlcv.taker_buy_quote_volume, nan=0.0, posinf=0.0, neginf=0.0)
    raw_delta_ratio = np.clip(
        np.divide(
            2.0 * tb_raw - q_vol_raw,
            q_vol_raw,
            out=np.zeros(n, dtype=np.float64),
            where=q_vol_raw > 0.0,
        ),
        -1.0,
        1.0,
    )
    z_delta = ema(raw_delta_ratio, period=8) * 4.0

    raw_combo = (w_price * z_price + w_rsi * z_rsi + w_delta * z_delta) / max(scale, 1e-6)
    score = 100.0 * np.tanh(raw_combo)

    in_attention = np.abs(score) >= attention_level
    signal = np.zeros(n, dtype=np.int64)

    # Strict episode state machine: re-arms only AFTER checking current bar (no double-firing)
    reset_level = attention_level * 0.65
    warmup = 50
    in_attention[: min(warmup, n)] = False
    bull_armed = True
    bear_armed = True
    score_l: list[float] = score.tolist()
    for i in range(1, n):
        prev_v = score_l[i - 1]
        curr_v = score_l[i]
        if i >= warmup:
            if bull_armed and prev_v <= -signal_level and curr_v > prev_v:
                signal[i] = 1
                bull_armed = False
            elif bear_armed and prev_v >= signal_level and curr_v < prev_v:
                signal[i] = -1
                bear_armed = False
        if curr_v > -reset_level:
            bull_armed = True
        if curr_v < reset_level:
            bear_armed = True

    last_val = float(score[-1])
    if not np.isfinite(last_val):
        status = "Вне зон внимания"
    elif last_val <= -attention_level:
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
