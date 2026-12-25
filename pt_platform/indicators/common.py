"""Shared pure-NumPy causal technical primitives for indicators.

Strict invariants:
- Pure vectorized NumPy only (zero pandas, polars, numba, network, or disk I/O).
- Strictly causal: value at bar t depends ONLY on bars [:t+1].
- Pivots with right shoulder R are marked at confirmation bar t = p + R, never back-dated.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol, runtime_checkable

import numpy as np
from numpy.typing import NDArray

FloatArr = NDArray[np.float64]
IntArr = NDArray[np.int64]
BoolArr = NDArray[np.bool_]
OI_MAX_AGE_MS = 600_000


@dataclass(frozen=True, slots=True)
class OHLCVArrays:
    """Contiguous float64/int64 market bar arrays for vectorized causal computation."""

    open_ts: IntArr
    open: FloatArr
    high: FloatArr
    low: FloatArr
    close: FloatArr
    volume: FloatArr
    quote_volume: FloatArr
    taker_buy_quote_volume: FloatArr
    open_interest: FloatArr | None = None
    close_ts: IntArr | None = None
    oi_ts_ms: IntArr | None = None
    oi_valid: BoolArr | None = None
    oi_prev_value: FloatArr | None = None
    oi_prev_ts_ms: IntArr | None = None
    oi_prev_valid: BoolArr | None = None

    def __len__(self) -> int:
        return int(self.close.shape[0])

    def slice_prefix(self, end: int) -> OHLCVArrays:
        """Return causal prefix [:end] for Zero-Repainting tests."""
        return OHLCVArrays(
            open_ts=self.open_ts[:end],
            open=self.open[:end],
            high=self.high[:end],
            low=self.low[:end],
            close=self.close[:end],
            volume=self.volume[:end],
            quote_volume=self.quote_volume[:end],
            taker_buy_quote_volume=self.taker_buy_quote_volume[:end],
            open_interest=self.open_interest[:end] if self.open_interest is not None else None,
            close_ts=self.close_ts[:end] if self.close_ts is not None else None,
            oi_ts_ms=self.oi_ts_ms[:end] if self.oi_ts_ms is not None else None,
            oi_prev_value=self.oi_prev_value[:end] if self.oi_prev_value is not None else None,
            oi_prev_ts_ms=self.oi_prev_ts_ms[:end] if self.oi_prev_ts_ms is not None else None,
            oi_prev_valid=self.oi_prev_valid[:end] if self.oi_prev_valid is not None else None,
            oi_valid=self.oi_valid[:end] if self.oi_valid is not None else None,
        )

    @classmethod
    def from_snapshot(cls, snap: _SnapshotLike, *, include_oi: bool = True) -> OHLCVArrays:
        """Build OHLCVArrays from a MarketSnapshot-compatible object (pure, no SQL/I/O)."""
        oi_arr: FloatArr | None = None
        oi_ts: IntArr | None = None
        oi_val: BoolArr | None = None
        if include_oi:
            oi_val = snap.oi_valid
            oi_ts = snap.oi_ts_ms
            if bool(np.any(snap.oi_valid)):
                oi_arr = snap.oi_value
        return cls(
            open_ts=snap.open_ts,
            open=snap.open,
            high=snap.high,
            low=snap.low,
            close=snap.close,
            volume=snap.volume,
            quote_volume=snap.quote_volume,
            taker_buy_quote_volume=snap.taker_buy_quote_volume,
            open_interest=oi_arr,
            close_ts=snap.close_ts,
            oi_ts_ms=oi_ts,
            oi_valid=oi_val,
            oi_prev_value=snap.oi_prev_value if oi_arr is not None else None,
            oi_prev_ts_ms=snap.oi_prev_ts_ms if oi_arr is not None else None,
            oi_prev_valid=snap.oi_prev_valid if oi_arr is not None else None,
        )


@runtime_checkable
class _SnapshotLike(Protocol):
    @property
    def open_ts(self) -> IntArr: ...
    @property
    def close_ts(self) -> IntArr: ...
    @property
    def open(self) -> FloatArr: ...
    @property
    def high(self) -> FloatArr: ...
    @property
    def low(self) -> FloatArr: ...
    @property
    def close(self) -> FloatArr: ...
    @property
    def volume(self) -> FloatArr: ...
    @property
    def quote_volume(self) -> FloatArr: ...
    @property
    def taker_buy_quote_volume(self) -> FloatArr: ...
    @property
    def oi_value(self) -> FloatArr: ...
    @property
    def oi_ts_ms(self) -> IntArr: ...
    @property
    def oi_valid(self) -> BoolArr: ...
    @property
    def oi_prev_value(self) -> FloatArr | None: ...
    @property
    def oi_prev_ts_ms(self) -> IntArr | None: ...
    @property
    def oi_prev_valid(self) -> BoolArr | None: ...


def ema(series: FloatArr, period: int) -> FloatArr:
    """Compute causal Exponential Moving Average."""
    if period <= 0:
        raise ValueError("period must be positive")
    n = series.shape[0]
    if n == 0:
        return np.empty(0, dtype=np.float64)
    vals: list[float] = series.tolist()
    out_l = [0.0] * n
    alpha = 2.0 / float(period + 1)
    prev = vals[0]
    out_l[0] = prev
    for i in range(1, n):
        prev = prev + alpha * (vals[i] - prev)
        out_l[i] = prev
    return np.array(out_l, dtype=np.float64)


def rolling_mean(arr: FloatArr, window: int) -> FloatArr:
    """Compute causal simple moving average over up to *window* past bars."""
    if window <= 0:
        raise ValueError("window must be positive")
    n = arr.shape[0]
    if n == 0:
        return np.empty(0, dtype=np.float64)
    csum = np.cumsum(arr, dtype=np.float64)
    idx = np.arange(n, dtype=np.int64)
    starts = np.maximum(0, idx - window + 1)
    prev = np.where(starts > 0, csum[np.maximum(starts - 1, 0)], 0.0)
    counts = (idx - starts + 1).astype(np.float64)
    return (csum - prev) / counts


def true_range(high: FloatArr, low: FloatArr, close: FloatArr) -> FloatArr:
    """Compute causal True Range."""
    n = high.shape[0]
    if n == 0:
        return np.empty(0, dtype=np.float64)
    tr = high - low
    if n > 1:
        prev_c = close[:-1]
        tr[1:] = np.maximum(
            tr[1:],
            np.maximum(np.abs(high[1:] - prev_c), np.abs(low[1:] - prev_c)),
        )
    return tr


def atr_wilder(high: FloatArr, low: FloatArr, close: FloatArr, period: int = 14) -> FloatArr:
    """Compute causal Wilder ATR with period *period*."""
    if period <= 0:
        raise ValueError("period must be positive")
    n = close.shape[0]
    if n == 0:
        return np.empty(0, dtype=np.float64)
    tr_l: list[float] = true_range(high, low, close).tolist()
    out_l = [0.0] * n
    alpha = 1.0 / float(period)
    acc = tr_l[0]
    out_l[0] = acc
    prev = acc
    limit = period if period < n else n
    for i in range(1, limit):
        acc += tr_l[i]
        prev = acc / float(i + 1)
        out_l[i] = prev
    for i in range(limit, n):
        prev = prev + alpha * (tr_l[i] - prev)
        out_l[i] = prev
    return np.array(out_l, dtype=np.float64)


def rsi_wilder(close: FloatArr, period: int = 14) -> FloatArr:
    """Compute causal Wilder RSI in [0, 100]."""
    if period <= 0:
        raise ValueError("period must be positive")
    n = close.shape[0]
    if n == 0:
        return np.empty(0, dtype=np.float64)
    if n <= 1:
        return np.full(n, 50.0, dtype=np.float64)
    diff = np.diff(close)
    gains_l: list[float] = np.maximum(diff, 0.0).tolist()
    losses_l: list[float] = np.maximum(-diff, 0.0).tolist()
    out_l = [50.0] * n
    sum_g = 0.0
    sum_l = 0.0
    avg_g = 0.0
    avg_l = 0.0
    inv_p = 1.0 / float(period)
    pm1 = float(period - 1)
    for i in range(1, n):
        g = gains_l[i - 1]
        lo = losses_l[i - 1]
        if i <= period:
            sum_g += g
            sum_l += lo
            avg_g = sum_g / float(i)
            avg_l = sum_l / float(i)
        else:
            avg_g = (avg_g * pm1 + g) * inv_p
            avg_l = (avg_l * pm1 + lo) * inv_p
        denom = avg_g + avg_l
        out_l[i] = 50.0 if denom <= 0.0 else 100.0 * (avg_g / denom)
    return np.array(out_l, dtype=np.float64)


def cumulative_delta(quote_volume: FloatArr, taker_buy_quote_volume: FloatArr) -> FloatArr:
    """Compute causal CVD from native candle taker_buy_quote_volume."""
    if quote_volume.shape[0] == 0:
        return np.empty(0, dtype=np.float64)
    qv = np.maximum(np.nan_to_num(quote_volume, nan=0.0, posinf=0.0, neginf=0.0), 0.0)
    taker_buy = np.clip(np.nan_to_num(taker_buy_quote_volume, nan=0.0), 0.0, qv)
    bar_delta = 2.0 * taker_buy - qv
    return np.cumsum(bar_delta, dtype=np.float64)


def causal_pivot_confirmations(
    high: FloatArr,
    low: FloatArr,
    *,
    left: int = 3,
    right: int = 3,
) -> tuple[IntArr, IntArr]:
    """Find swing highs/lows and return arrays indexed by confirmation bar t = p + right.

    Returns `(confirm_high_idx, confirm_low_idx)` where each value is the pivot bar index `p`
    confirmed at bar `t`, or `-1` if no pivot is confirmed at bar `t`.
    Strictly causal: bar `t` uses only window `[p - left, p + right] == [t - left - right, t]`.
    """
    n = high.shape[0]
    confirm_high = np.full(n, -1, dtype=np.int64)
    confirm_low = np.full(n, -1, dtype=np.int64)
    if n < left + right + 1:
        return confirm_high, confirm_low

    # Vectorized sliding window checks over all valid pivot centers p in [left, n - 1 - right]
    win_len = left + right + 1
    h_windows = np.lib.stride_tricks.sliding_window_view(high, win_len)
    l_windows = np.lib.stride_tricks.sliding_window_view(low, win_len)

    center_h = h_windows[:, left : left + 1]
    center_l = l_windows[:, left : left + 1]

    # Strict extremum against left & right neighbors (or tie-break: strictly higher than right)
    left_h_ok = np.all(h_windows[:, :left] <= center_h, axis=1)
    right_h_ok = np.all(h_windows[:, left + 1 :] < center_h, axis=1)
    is_hi = left_h_ok & right_h_ok

    left_l_ok = np.all(l_windows[:, :left] >= center_l, axis=1)
    right_l_ok = np.all(l_windows[:, left + 1 :] > center_l, axis=1)
    is_lo = left_l_ok & right_l_ok

    p_indices = np.arange(left, n - right, dtype=np.int64)
    t_indices = p_indices + right
    confirm_high[t_indices[is_hi]] = p_indices[is_hi]
    confirm_low[t_indices[is_lo]] = p_indices[is_lo]
    return confirm_high, confirm_low
