"""Монитор дивергенций — causal RSI(14), MACD(12,26,9), CVD, and valid-OI divergence scanner.

Methodology:
- Classical (REGULAR) and hidden (HIDDEN) divergences on confirmed causal pivots
  (right shoulder R = 3, emitted strictly at t = p + 3).
- Distance between pivots: 8 <= p2 - p1 <= 60 bars.
- Normalized CVD: segment delta divided by segment absolute-delta variation (invariant
  to the left boundary of the loaded candle window).
- Valid OI: requires finite positive OI AND `oi_valid == True` on both pivots and across
  the entire [p1..p2] segment — zero fake rays from missing OI / zero-fill.
- Strict ray cleanliness check on both Price and Oscillator.
- Strictly zero-repainting across ALL prefix lengths n = 1..500.
"""

from __future__ import annotations

from dataclasses import dataclass
from math import isfinite
from typing import Literal

import numpy as np

from pt_platform.indicators.common import (
    BoolArr,
    FloatArr,
    IntArr,
    OHLCVArrays,
    causal_pivot_confirmations,
    cumulative_delta,
    ema,
    rsi_wilder,
)

DivergenceKind = Literal["REGULAR_BULL", "REGULAR_BEAR", "HIDDEN_BULL", "HIDDEN_BEAR"]
DivergenceMetric = Literal["RSI", "CVD", "OI", "MACD"]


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
    macd: FloatArr
    macd_signal: FloatArr


def _is_ray_clean_list(
    series: list[float],
    p1: int,
    p2: int,
    *,
    is_upper: bool,
    tol: float = 1e-9,
) -> bool:
    """Fast pure-Python ray cleanliness check on a list (zero NumPy allocation)."""
    span = p2 - p1
    if span <= 1:
        return True
    start_value = series[p1]
    scale = max(abs(start_value), abs(series[p2]))
    tol = min(tol, scale * 1e-6) if scale > 0 else 0.0
    slope = (series[p2] - start_value) / float(span)
    if is_upper:
        return all(series[p1 + k] <= start_value + slope * k + tol for k in range(1, span))
    return all(series[p1 + k] >= start_value + slope * k - tol for k in range(1, span))


def _check_osc_and_emit(
    *,
    metric: DivergenceMetric,
    p_val1: float,
    p_val2: float,
    price_pct: float,
    osc_list: list[float],
    open_ts: list[int],
    p1: int,
    p2: int,
    confirm_t: int,
    is_high: bool,
    min_osc_diff: float,
    abs_delta_csum: list[float] | None = None,
    oi_valid_csum: list[int] | None = None,
) -> DivergenceSignal | None:
    if (
        metric == "OI"
        and oi_valid_csum is not None
        and oi_valid_csum[p2 + 1] - oi_valid_csum[p1] < (p2 - p1 + 1)
    ):
        return None

    if metric == "RSI" and p1 < 14:
        return None

    o_val1 = osc_list[p1]
    o_val2 = osc_list[p2]
    if not (isfinite(o_val1) and isfinite(o_val2)):
        return None
    if metric == "OI" and (o_val1 <= 0.0 or o_val2 <= 0.0):
        return None

    diff_osc = o_val2 - o_val1
    if abs(diff_osc) <= min_osc_diff:
        return None

    kind: DivergenceKind | None = None
    if not is_high:
        if p_val2 < p_val1 and o_val2 > o_val1:
            kind = "REGULAR_BULL"
        elif p_val2 > p_val1 and o_val2 < o_val1:
            kind = "HIDDEN_BULL"
    else:
        if p_val2 > p_val1 and o_val2 < o_val1:
            kind = "REGULAR_BEAR"
        elif p_val2 < p_val1 and o_val2 > o_val1:
            kind = "HIDDEN_BEAR"

    if kind is None:
        return None

    if not _is_ray_clean_list(osc_list, p1, p2, is_upper=is_high):
        return None

    if metric == "CVD" and abs_delta_csum is not None:
        seg_abs = abs_delta_csum[p2 + 1] - abs_delta_csum[p1 + 1]
        if not isfinite(seg_abs) or seg_abs <= 1e-12:
            return None
        osc_pct = min(abs(diff_osc) / seg_abs, 1.0)
        if osc_pct < 0.08:
            return None
    elif metric == "MACD":
        seg = [v for v in osc_list[p1 : p2 + 1] if isfinite(v)]
        if not seg:
            return None
        seg_hi, seg_lo = max(seg), min(seg)
        osc_scale = max(abs(seg_hi), abs(seg_lo), seg_hi - seg_lo, 1e-15)
        osc_pct = abs(diff_osc) / osc_scale
    else:
        osc_scale = max(abs(o_val1), abs(o_val2), 1.0)
        osc_pct = abs(diff_osc) / osc_scale

    strength = round(min((price_pct * 100.0) + (osc_pct * 50.0), 100.0), 2)
    if not isfinite(strength) or strength < 5.0:
        return None

    return DivergenceSignal(
        kind=kind,
        metric=metric,
        pivot1_idx=p1,
        pivot2_idx=p2,
        confirmed_idx=confirm_t,
        pivot1_ts=open_ts[p1],
        pivot2_ts=open_ts[p2],
        confirmed_ts=open_ts[confirm_t],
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
    confirmations_from: int = 0,
) -> DivergenceResult:
    """Detect causal RSI(14), MACD(12,26,9), CVD, and OI divergences at confirmation bar t."""
    n = len(ohlcv)
    bull_sig = np.zeros(n, dtype=np.int64)
    bear_sig = np.zeros(n, dtype=np.int64)
    q_vol = np.nan_to_num(ohlcv.quote_volume, nan=0.0, posinf=0.0, neginf=0.0)
    tb_vol = np.nan_to_num(ohlcv.taker_buy_quote_volume, nan=0.0, posinf=0.0, neginf=0.0)
    rsi = rsi_wilder(ohlcv.close, period=14)
    cvd = cumulative_delta(q_vol, tb_vol)

    if n == 0:
        return DivergenceResult(
            signals=(),
            bull_signal=bull_sig,
            bear_signal=bear_sig,
            rsi=rsi,
            cvd=cvd,
            macd=np.empty(0), macd_signal=np.empty(0),
        )

    bar_delta = 2.0 * tb_vol - q_vol
    abs_delta_csum = np.zeros(n + 1, dtype=np.float64)
    abs_delta_csum[1:] = np.cumsum(np.abs(bar_delta), dtype=np.float64)

    confirm_high, confirm_low = causal_pivot_confirmations(
        ohlcv.high,
        ohlcv.low,
        left=pivot_left,
        right=pivot_right,
    )

    macd = ema(ohlcv.close, 12) - ema(ohlcv.close, 26)
    macd_signal = ema(macd, 9)
    macd_signal[:33] = np.nan
    macd[:25] = np.nan
    metrics: list[tuple[DivergenceMetric, list[float], float]] = [
        ("RSI", rsi.tolist(), 3.0),
        ("MACD", macd.tolist(), 0.0),
        ("CVD", cvd.tolist(), 1e-6),
    ]
    oi_valid_csum_l: list[int] | None = None
    if ohlcv.open_interest is not None and ohlcv.oi_valid is not None:
        oi_arr = ohlcv.open_interest
        oi_mask: BoolArr = np.isfinite(oi_arr) & (oi_arr > 0.0)
        oi_mask &= ohlcv.oi_valid
        if bool(np.any(oi_mask)):
            oi_valid_csum = np.zeros(n + 1, dtype=np.int64)
            oi_valid_csum[1:] = np.cumsum(oi_mask.astype(np.int64), dtype=np.int64)
            oi_valid_csum_l = oi_valid_csum.tolist()
            metrics.append(("OI", oi_arr.tolist(), 1e-6))

    abs_delta_csum_l: list[float] = abs_delta_csum.tolist()
    highs_l: list[float] = ohlcv.high.tolist()
    lows_l: list[float] = ohlcv.low.tolist()
    open_ts_l: list[int] = ohlcv.open_ts.tolist()
    confirm_high_l: list[int] = confirm_high.tolist()
    confirm_low_l: list[int] = confirm_low.tolist()

    # Scanner consumers need only recent confirmations. Retain all eligible first
    # pivots and the full oscillator history, including OI validity along each ray.
    start = max(0, min(confirmations_from, n))
    lookback = slice(max(0, start-max_dist), start)
    recent_high_pivots = [p for p in confirm_high_l[lookback] if p >= 0]
    recent_low_pivots = [p for p in confirm_low_l[lookback] if p >= 0]
    signals: list[DivergenceSignal] = []

    for t in range(start, n):
        p_hi = confirm_high_l[t]
        if p_hi >= 0:
            p_val2 = highs_l[p_hi]
            best_by_metric_hi: dict[DivergenceMetric, DivergenceSignal] = {}
            for p1 in reversed(recent_high_pivots):
                dist = p_hi - p1
                if dist < min_dist:
                    continue
                if dist > max_dist:
                    break
                p_val1 = highs_l[p1]
                if not (isfinite(p_val1) and isfinite(p_val2) and p_val1 > 0.0):
                    continue
                price_pct = abs(p_val2 - p_val1) / max(abs(p_val1), 1e-30)
                if not isfinite(price_pct) or price_pct < 0.004:
                    continue
                if not _is_ray_clean_list(highs_l, p1, p_hi, is_upper=True):
                    continue
                for metric_name, osc_list, min_diff in metrics:
                    sig = _check_osc_and_emit(
                        metric=metric_name,
                        p_val1=p_val1,
                        p_val2=p_val2,
                        price_pct=price_pct,
                        osc_list=osc_list,
                        open_ts=open_ts_l,
                        p1=p1,
                        p2=p_hi,
                        confirm_t=t,
                        is_high=True,
                        min_osc_diff=min_diff,
                        abs_delta_csum=abs_delta_csum_l,
                        oi_valid_csum=oi_valid_csum_l,
                    )
                    if sig is not None:
                        prev_best = best_by_metric_hi.get(metric_name)
                        if prev_best is None or sig.strength > prev_best.strength:
                            best_by_metric_hi[metric_name] = sig
            for sig in best_by_metric_hi.values():
                signals.append(sig)
                bear_sig[t] += 1
            recent_high_pivots.append(p_hi)

        p_lo = confirm_low_l[t]
        if p_lo >= 0:
            p_val2 = lows_l[p_lo]
            best_by_metric_lo: dict[DivergenceMetric, DivergenceSignal] = {}
            for p1 in reversed(recent_low_pivots):
                dist = p_lo - p1
                if dist < min_dist:
                    continue
                if dist > max_dist:
                    break
                p_val1 = lows_l[p1]
                if not (isfinite(p_val1) and isfinite(p_val2) and p_val1 > 0.0):
                    continue
                price_pct = abs(p_val2 - p_val1) / max(abs(p_val1), 1e-30)
                if not isfinite(price_pct) or price_pct < 0.004:
                    continue
                if not _is_ray_clean_list(lows_l, p1, p_lo, is_upper=False):
                    continue
                for metric_name, osc_list, min_diff in metrics:
                    sig = _check_osc_and_emit(
                        metric=metric_name,
                        p_val1=p_val1,
                        p_val2=p_val2,
                        price_pct=price_pct,
                        osc_list=osc_list,
                        open_ts=open_ts_l,
                        p1=p1,
                        p2=p_lo,
                        confirm_t=t,
                        is_high=False,
                        min_osc_diff=min_diff,
                        abs_delta_csum=abs_delta_csum_l,
                        oi_valid_csum=oi_valid_csum_l,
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
        macd=macd, macd_signal=macd_signal,
    )


@dataclass(frozen=True, slots=True)
class RSITrendline:
    rsi_value: float
    event: str = "NONE"
    touches: int = 0
    line_value: float | None = None
    break_side: str = "NONE"
    is_flat_cooling: bool = False


def _trend_break(
    rsi: FloatArr, close: FloatArr, bar: int, sign: int, side: str, touches: int, line: float,
) -> RSITrendline:
    window = close[max(bar - 4, 0) : bar + 1]
    if bar < 1 or not bool(np.all(np.isfinite(window))) or not isfinite(line):
        return RSITrendline(float(rsi[bar]), "SIDEWAYS", touches, line, side, True)
    flat = bool(
        sign * (close[bar] - close[bar - 1]) <= 0
        or np.ptp(window) <= abs(close[bar]) * 0.001
    )
    return RSITrendline(
        float(rsi[bar]), "SIDEWAYS" if flat else f"RSI_TRENDLINE_BREAK_{side}",
        touches, line, side, flat,
    )


def _trendline_events(
    rsi: FloatArr, close: FloatArr, tf: str, start: int,
) -> tuple[RSITrendline, ...]:
    """Only prior 3/3 confirmations can define the line crossed on a closed bar.

    Anchor on the last two pivots and extend through consecutive monotone touches
    within two RSI points. Reject previously breached lines and micro-range drift
    (five closes spanning less than 0.1% of price).
    """
    n = len(rsi)
    events = [RSITrendline(value) for value in rsi[start:].tolist()]
    if tf not in ("15m", "1h", "4h", "1d"):
        return tuple(events)
    highs, lows = causal_pivot_confirmations(rsi, rsi)
    for pivots, sign, side in ((highs, 1, "UP"), (lows, -1, "DOWN")):
        confirmations = np.flatnonzero(pivots >= 14)
        points = pivots[confirmations]
        if len(points) < 3:
            continue
        t = np.arange(max(start, int(confirmations[2]) + 1), n)
        count = np.searchsorted(confirmations, t, side="left")
        a, b = points[count - 2], points[count - 1]
        slope = (rsi[b] - rsi[a]) / (b - a)
        line = rsi[b] + (t - b) * slope
        cross = (
            (sign * slope < 0)
            & (sign * (rsi[t - 1] - (line - slope)) <= 0)
            & (sign * (rsi[t] - line) >= 2)
        )
        for i in np.flatnonzero(sign * slope < 0):
            bar = int(t[i])
            previous = points[:count[i]][::-1]
            residual = rsi[previous] - (line[i] + (previous - bar) * slope[i])
            aligned = (sign * np.diff(rsi[previous]) > 0) & (np.abs(residual[1:]) <= 2)
            touches = 1 + int(np.count_nonzero(np.logical_and.accumulate(aligned)))
            if touches < 3 or b[i] - previous[touches - 1] < 15:
                continue
            span = np.arange(previous[touches - 1], bar)
            deviation = sign * (rsi[span] - (line[i] + (span - bar) * slope[i]))
            if np.any(deviation > np.where(span > b[i], 0.0, 2.0) + 1e-9):
                continue
            if not cross[i]:
                if events[bar - start].event == "NONE" and touches > events[bar - start].touches:
                    events[bar - start] = RSITrendline(
                        float(rsi[bar]), touches=touches, line_value=float(line[i])
                    )
                continue
            events[bar - start] = _trend_break(rsi, close, bar, sign, side, touches, float(line[i]))
        if tf == "1d" and len(points) >= 4:
            # A higher low above support (lower high below resistance) does
            # not erase the previous three clean daily touches.
            for bar in range(max(start, int(confirmations[3]) + 1), n):
                if events[bar - start].event != "NONE":
                    continue
                k = int(np.searchsorted(confirmations, bar, side="left"))
                first, left, right, last = points[k - 4 : k]
                if right - first < 15 or not np.all(
                    sign * np.diff(rsi[[first, left, right, last]]) < 0
                ):
                    continue
                rate = (rsi[right] - rsi[left]) / (right - left)
                span = np.arange(first, bar)
                trend = rsi[right] + (span - right) * rate
                error = sign * (rsi[span] - trend)
                if abs(error[0]) > 2 or np.any(error > np.where(span > right, 0.0, 2.0) + 1e-9):
                    continue
                trend_bar = float(rsi[right] + (bar - right) * rate)
                delta = sign * (rsi[bar] - trend_bar)
                if delta >= 2 and sign * (rsi[bar - 1] - (trend_bar - rate)) <= 0:
                    events[bar - start] = _trend_break(rsi, close, bar, sign, side, 3, trend_bar)
                elif delta <= 0 and events[bar - start].touches < 3:
                    events[bar - start] = RSITrendline(
                        float(rsi[bar]), touches=3, line_value=trend_bar
                    )
    return tuple(events)


def rsi_trendline(rsi: FloatArr, close: FloatArr, tf: str) -> tuple[RSITrendline, ...]:
    """Evaluate a closed Wilder RSI(14) series on eligible native timeframes."""
    return _trendline_events(rsi, close, tf, 0)


def rsi_trendline_last(rsi: FloatArr, close: FloatArr, tf: str) -> RSITrendline:
    """Evaluate only the newest closed bar, using the same pivot history."""
    if not len(rsi):
        raise ValueError("RSI trendline requires a closed bar")
    return _trendline_events(rsi, close, tf, len(rsi) - 1)[0]
