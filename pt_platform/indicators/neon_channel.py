"""PT Neon Channel — strictly causal one-sided Nadaraya-Watson envelope.

Methodology:
- One-sided Gaussian kernel strictly over past lags k in [0, W - 1] (W=60, h=14).
- Adaptive spread: sigma_t = 0.5 * MAE_t + 0.5 * ATR_14.
- Bands: mid * exp(±k * sigma / mid), k=2,3.
- Flat / zero-range guard returns neutral status instead of false breakout.
- Strictly zero-repainting across all prefix lengths n = 1..500.
"""

from __future__ import annotations

from dataclasses import dataclass
from math import exp, isfinite

import numpy as np

from pt_platform.indicators.common import FloatArr, OHLCVArrays, atr_wilder, rolling_mean


@dataclass(frozen=True, slots=True)
class NeonChannelResult:
    """Complete causal output of PT Neon Channel."""

    mid: FloatArr
    upper_inner: FloatArr
    upper_outer: FloatArr
    lower_inner: FloatArr
    lower_outer: FloatArr
    sigma: FloatArr
    status: str


def _causal_nadaraya_watson(close: FloatArr, window: int, bandwidth: float) -> FloatArr:
    """Vectorized one-sided Gaussian kernel regression strictly using lags [0, window - 1]."""
    n = close.shape[0]
    if n == 0:
        return np.empty(0, dtype=np.float64)

    # Fixed kernel and addition order: convolve can choose different SIMD
    # reductions when the input length changes, breaking exact prefix equality.
    weights = np.array(
        [exp(-0.5 * (k / max(bandwidth, 1e-6)) ** 2) for k in range(window)],
        dtype=np.float64,
    )
    num = np.zeros(n, dtype=np.float64)
    den = np.zeros(n, dtype=np.float64)
    for k in range(min(window, n)):
        num[k:] += close[: n - k] * weights[k]
        den[k:] += weights[k]
    return num / np.maximum(den, 1e-12)


def _channel_status(
    close_last: float,
    sigma_last: float,
    upper_in: float,
    upper_out: float,
    lower_in: float,
    lower_out: float,
) -> str:
    if not (isfinite(close_last) and isfinite(sigma_last)):
        return "Цена внутри канала"
    eps = max(1e-30, abs(close_last) * 1e-8)
    if sigma_last <= eps:
        return "Цена внутри канала"
    if close_last >= upper_out:
        return "Пробой верхней внешней границы"
    if close_last >= upper_in:
        return "В верхней зоне перекупленности"
    if close_last <= lower_out:
        return "Пробой нижней внешней границы"
    if close_last <= lower_in:
        return "В нижней зоне перепроданности"
    return "Цена внутри канала"


def compute_neon_channel(
    ohlcv: OHLCVArrays,
    *,
    window: int = 60,
    bandwidth: float = 14.0,
    inner_mult: float = 2.0,
    outer_mult: float = 3.0,
) -> NeonChannelResult:
    """Compute strictly causal PT Neon Channel."""
    n = len(ohlcv)
    if n == 0:
        empty = np.empty(0, dtype=np.float64)
        return NeonChannelResult(
            mid=empty,
            upper_inner=empty,
            upper_outer=empty,
            lower_inner=empty,
            lower_outer=empty,
            sigma=empty,
            status="Нет данных",
        )

    mid = _causal_nadaraya_watson(ohlcv.close, window=window, bandwidth=bandwidth)
    mae = rolling_mean(np.abs(ohlcv.close - mid), window=window)
    atr = atr_wilder(ohlcv.high, ohlcv.low, ohlcv.close, period=14)
    sigma = 0.5 * mae + 0.5 * atr

    valid_mid = np.isfinite(mid) & np.isfinite(sigma) & (mid > 0.0)
    relative = np.divide(sigma, mid, out=np.zeros_like(mid), where=valid_mid)
    safe_mid = np.where(valid_mid, mid, 1.0)
    max_mult = (np.finfo(np.float64).max * 0.5) / np.maximum(safe_mid, 1.0)
    inner = np.minimum(np.exp(np.clip(inner_mult * relative, 0.0, 20.0)), max_mult)
    outer = np.minimum(np.exp(np.clip(outer_mult * relative, 0.0, 20.0)), max_mult)
    upper_inner = np.where(valid_mid, safe_mid * inner, mid)
    lower_inner = np.where(valid_mid, safe_mid / inner, mid)
    upper_outer = np.where(valid_mid, safe_mid * outer, mid)
    lower_outer = np.where(valid_mid, safe_mid / outer, mid)

    status = _channel_status(
        float(ohlcv.close[-1]),
        float(sigma[-1]),
        float(upper_inner[-1]),
        float(upper_outer[-1]),
        float(lower_inner[-1]),
        float(lower_outer[-1]),
    )
    return NeonChannelResult(
        mid=mid,
        upper_inner=upper_inner,
        upper_outer=upper_outer,
        lower_inner=lower_inner,
        lower_outer=lower_outer,
        sigma=sigma,
        status=status,
    )
