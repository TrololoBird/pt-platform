"""Монитор дивергенций — causal RSI(14), CVD, and OI divergence scanner.

Methodology (docs/MASTER_PLAN.md & pt-indicator-audit):
- Classical (REGULAR) and hidden (HIDDEN) divergences/convergences on confirmed
  causal pivots (right shoulder R = 3, emitted strictly at t = p + 3).
- Distance between pivots: 8 <= p2 - p1 <= 60 bars.
- Ray cleanliness check: no intermediate bar in (p1, p2) crosses the connecting ray
  on either Price or Oscillator.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

import numpy as np

from pt_platform.indicators.common import (
    FloatArr,
    IntArr,
    OHLCVArrays,
    causal_pivot_confirmations,
    cumulative_delta,
    is_ray_clean,
    rsi_wilder,
)

DivergenceKind = Literal["REGULAR_BULL", "REGULAR_BEAR", "HIDDEN_BULL", "HIDDEN_BEAR"]
DivergenceMetric = Literal["RSI", "CVD", "OI"]


@dataclass(frozen=True, slots=True)
class DivergenceSignal:
    """Single causally confirmed divergence between two pivots p1 < p2."""

    kind: DivergenceKind
    metric: DivergenceMetric
    pivot1_idx: int
    pivot2_idx: int
    confirmed_idx: int
    pivot1_ts: int
    pivot2_ts: int
    confirmed_ts: int
    price1: float
    price2: float
    osc1: float
    osc2: float
    strength: float


@dataclass(frozen=True, slots=True)
class DivergenceResult:
    """Complete causal output of Монитор дивергенций."""

    signals: tuple[DivergenceSignal, ...]
    bull_signal: IntArr
    bear_signal: IntArr
    rsi: FloatArr
    cvd: FloatArr


def _check_pair_and_emit(
    *,
    metric: DivergenceMetric,
    price_arr: FloatArr,
    osc_arr: FloatArr,
    open_ts: IntArr,
    p1: int,
    p2: int,
    confirm_t: int,
    is_high: bool,
    min_osc_diff: float,
    min_price_pct: float = 0.004,
) -> DivergenceSignal | None:
    p_val1 = float(price_arr[p1])
    p_val2 = float(price_arr[p2])
    o_val1 = float(osc_arr[p1])
    o_val2 = float(osc_arr[p2])

    if abs(o_val2 - o_val1) <= min_osc_diff:
        return None
    price_pct = abs(p_val2 - p_val1) / max(abs(p_val1), 1e-12)
    if price_pct < min_price_pct:
        return None

    kind: DivergenceKind | None = None
    if not is_high:
        # Lows: Regular Bull (Price LL, Osc HL) or Hidden Bull (Price HL, Osc LL)
        if p_val2 < p_val1 and o_val2 > o_val1:
            kind = "REGULAR_BULL"
        elif p_val2 > p_val1 and o_val2 < o_val1:
            kind = "HIDDEN_BULL"
    else:
        # Highs: Regular Bear (Price HH, Osc LH) or Hidden Bear (Price LH, Osc HH)
        if p_val2 > p_val1 and o_val2 < o_val1:
            kind = "REGULAR_BEAR"
        elif p_val2 < p_val1 and o_val2 > o_val1:
            kind = "HIDDEN_BEAR"

    if kind is None:
        return None

    if not is_ray_clean(price_arr, p1, p2, is_upper=is_high):
        return None
    if not is_ray_clean(osc_arr, p1, p2, is_upper=is_high):
        return None

    osc_scale = max(abs(o_val1), abs(o_val2), 1.0)
    osc_pct = abs(o_val2 - o_val1) / osc_scale
    strength = round(min((price_pct * 100.0) + (osc_pct * 50.0), 100.0), 2)
    if strength < 5.0:
        return None

    return DivergenceSignal(
        kind=kind,
        metric=metric,
        pivot1_idx=p1,
        pivot2_idx=p2,
        confirmed_idx=confirm_t,
        pivot1_ts=int(open_ts[p1]),
        pivot2_ts=int(open_ts[p2]),
        confirmed_ts=int(open_ts[confirm_t]),
        price1=p_val1,
        price2=p_val2,
        osc1=o_val1,
        osc2=o_val2,
        strength=strength,
    )


def compute_divergences(
    ohlcv: OHLCVArrays,
    *,
    pivot_left: int = 3,
    pivot_right: int = 3,
    min_dist: int = 8,
    max_dist: int = 60,
) -> DivergenceResult:
    """Detect causal RSI(14), CVD, and optional OI divergences strictly at confirmation bar t."""
    n = len(ohlcv)
    bull_sig = np.zeros(n, dtype=np.int64)
    bear_sig = np.zeros(n, dtype=np.int64)
    rsi = rsi_wilder(ohlcv.close, period=14)
    cvd = cumulative_delta(ohlcv.quote_volume, ohlcv.taker_buy_quote_volume)

    if n < pivot_left + pivot_right + min_dist + 2:
        return DivergenceResult(
            signals=(),
            bull_signal=bull_sig,
            bear_signal=bear_sig,
            rsi=rsi,
            cvd=cvd,
        )

    confirm_high, confirm_low = causal_pivot_confirmations(
        ohlcv.high,
        ohlcv.low,
        left=pivot_left,
        right=pivot_right,
    )

    metrics: list[tuple[DivergenceMetric, FloatArr, float]] = [
        ("RSI", rsi, 3.0),
        ("CVD", cvd, 1e-6),
    ]
    if ohlcv.open_interest is not None and bool(np.any(ohlcv.open_interest > 0)):
        metrics.append(("OI", ohlcv.open_interest, 1e-6))

    recent_high_pivots: list[int] = []
    recent_low_pivots: list[int] = []
    signals: list[DivergenceSignal] = []

    for t in range(n):
        p_hi = int(confirm_high[t])
        if p_hi >= 0:
            best_by_metric_hi: dict[DivergenceMetric, DivergenceSignal] = {}
            for p1 in reversed(recent_high_pivots):
                dist = p_hi - p1
                if dist < min_dist:
                    continue
                if dist > max_dist:
                    break
                for metric_name, osc_arr, min_diff in metrics:
                    sig = _check_pair_and_emit(
                        metric=metric_name,
                        price_arr=ohlcv.high,
                        osc_arr=osc_arr,
                        open_ts=ohlcv.open_ts,
                        p1=p1,
                        p2=p_hi,
                        confirm_t=t,
                        is_high=True,
                        min_osc_diff=min_diff,
                    )
                    if sig is not None:
                        prev_best = best_by_metric_hi.get(metric_name)
                        if prev_best is None or sig.strength > prev_best.strength:
                            best_by_metric_hi[metric_name] = sig
            for sig in best_by_metric_hi.values():
                signals.append(sig)
                bear_sig[t] += 1
            recent_high_pivots.append(p_hi)

        p_lo = int(confirm_low[t])
        if p_lo >= 0:
            best_by_metric_lo: dict[DivergenceMetric, DivergenceSignal] = {}
            for p1 in reversed(recent_low_pivots):
                dist = p_lo - p1
                if dist < min_dist:
                    continue
                if dist > max_dist:
                    break
                for metric_name, osc_arr, min_diff in metrics:
                    sig = _check_pair_and_emit(
                        metric=metric_name,
                        price_arr=ohlcv.low,
                        osc_arr=osc_arr,
                        open_ts=ohlcv.open_ts,
                        p1=p1,
                        p2=p_lo,
                        confirm_t=t,
                        is_high=False,
                        min_osc_diff=min_diff,
                    )
                    if sig is not None:
                        prev_best = best_by_metric_lo.get(metric_name)
                        if prev_best is None or sig.strength > prev_best.strength:
                            best_by_metric_lo[metric_name] = sig
            for sig in best_by_metric_lo.values():
                signals.append(sig)
                bull_sig[t] += 1
            recent_low_pivots.append(p_lo)

    return DivergenceResult(
        signals=tuple(signals),
        bull_signal=bull_sig,
        bear_signal=bear_sig,
        rsi=rsi,
        cvd=cvd,
    )
