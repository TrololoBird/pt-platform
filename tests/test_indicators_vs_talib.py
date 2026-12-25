"""Cross-verification of causal NumPy indicators against TA-Lib with explicit warmup bounds."""

from __future__ import annotations

from typing import Any

import numpy as np
import talib

from pt_platform.indicators.common import atr_wilder, ema, rsi_wilder
from pt_platform.indicators.profile_context import course_factors

_TALIB: Any = talib


def _synthetic_positive_ohlc(
    n: int, *, seed: int = 42
) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    rng = np.random.default_rng(seed)
    log_ret = rng.normal(0.0, 0.015, size=n)
    close = 100.0 * np.exp(np.cumsum(log_ret))
    spread = rng.uniform(0.002, 0.02, size=n) * close
    high = close + spread
    low = np.maximum(close - spread, 1e-6)
    return high, low, close


def test_rsi_wilder_matches_talib_exact_from_period_warmup() -> None:
    """RSI(14) uses the exact same 14-diff SMA seed as TA-Lib, matching from bar 14 onward."""
    _, _, close = _synthetic_positive_ohlc(400, seed=11)
    period = 14
    warmup = period  # bars 0..13 are NaN in TA-Lib; bar 14 is first seeded RSI

    ours = rsi_wilder(close, period=period)
    ref = np.asarray(_TALIB.RSI(close, timeperiod=period), dtype=np.float64)

    assert np.all(np.isnan(ref[:warmup]))
    assert np.all(np.isfinite(ours[warmup:]))
    assert np.allclose(ours[warmup:], ref[warmup:], rtol=0.0, atol=1e-12)


def test_atr_wilder_converges_to_talib_after_seed_warmup() -> None:
    """atr_wilder seeds with TR[0..13]/14 at bar 13 vs TA-Lib TR[1..14]/14 at bar 14.

    The initial seed difference decays as (13/14)^k, matching TA-Lib within 1e-9 by bar 250.
    """
    high, low, close = _synthetic_positive_ohlc(500, seed=23)
    period = 14
    warmup = 250

    ours = atr_wilder(high, low, close, period=period)
    ref = np.asarray(_TALIB.ATR(high, low, close, timeperiod=period), dtype=np.float64)

    assert np.all(np.isnan(ref[:period]))
    assert np.all(np.isfinite(ours[warmup:]))
    assert np.allclose(ours[warmup:], ref[warmup:], rtol=1e-9, atol=1e-9)


def test_ema_converges_to_talib_after_exponential_warmup() -> None:
    """ema() seeds at close[0] while TA-Lib seeds with SMA(p) at bar p-1.

    Seed offset decays exponentially as ((p-1)/(p+1))^k; parity holds within 1e-8 after warmup.
    """
    _, _, close = _synthetic_positive_ohlc(2800, seed=37)
    for period, warmup in ((14, 200), (20, 300), (200, 2500)):
        ours = ema(close, period)
        ref = np.asarray(_TALIB.EMA(close, timeperiod=period), dtype=np.float64)

        assert np.all(np.isnan(ref[: period - 1]))
        assert np.all(np.isfinite(ours[warmup:]))
        assert np.allclose(ours[warmup:], ref[warmup:], rtol=1e-8, atol=1e-8)


def test_bollinger_bands_match_talib_from_window_warmup() -> None:
    """course_factors computes BB(20, 2) via SMA(20) and ddof=0 std, matching TA-Lib from bar 19."""
    _, _, close = _synthetic_positive_ohlc(400, seed=51)
    period = 20
    warmup = period - 1  # first complete 20-bar window is at index 19

    cf = course_factors(close)
    ta_upper, ta_mid, ta_lower = _TALIB.BBANDS(
        close, timeperiod=period, nbdevup=2.0, nbdevdn=2.0, matype=0
    )
    upper_ref = np.asarray(ta_upper, dtype=np.float64)
    mid_ref = np.asarray(ta_mid, dtype=np.float64)
    lower_ref = np.asarray(ta_lower, dtype=np.float64)

    assert np.all(np.isnan(cf.upper[:warmup]))
    assert np.all(np.isnan(upper_ref[:warmup]))
    assert np.allclose(cf.upper[warmup:], upper_ref[warmup:], rtol=1e-11, atol=1e-11)
    assert np.allclose(
        0.5 * (cf.upper[warmup:] + cf.lower[warmup:]),
        mid_ref[warmup:],
        rtol=1e-11,
        atol=1e-11,
    )
    assert np.allclose(cf.lower[warmup:], lower_ref[warmup:], rtol=1e-11, atol=1e-11)
