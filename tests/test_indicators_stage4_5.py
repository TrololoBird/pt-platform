"""Zero-Repainting, methodology, and 450-symbol benchmark tests for Stages 4 & 5 indicators."""

from __future__ import annotations

import time

import numpy as np

from pt_platform.core.types import TF_MS
from pt_platform.indicators.common import OHLCVArrays
from pt_platform.indicators.disbalance_zones import compute_disbalance_zones
from pt_platform.indicators.neon_channel import compute_neon_channel
from pt_platform.indicators.peak_dump import compute_peak_dump
from pt_platform.indicators.reversal_zones import compute_reversal_zones
from tests.test_indicators_stage2_3 import _make_synthetic_ohlcv


def test_zero_repainting_neon_channel() -> None:
    full = _make_synthetic_ohlcv(220, seed=101)
    full_res = compute_neon_channel(full)

    for upper, lower in (
        (full_res.upper_inner, full_res.lower_inner),
        (full_res.upper_outer, full_res.lower_outer),
    ):
        np.testing.assert_allclose(upper / full_res.mid, full_res.mid / lower, rtol=1e-14)

    for t in (30, 75, 130, 185, 219):
        pref_res = compute_neon_channel(full.slice_prefix(t + 1))
        sl = slice(None, t + 1)
        assert np.allclose(pref_res.mid, full_res.mid[sl], rtol=0.0, atol=1e-12)
        assert np.allclose(pref_res.upper_inner, full_res.upper_inner[sl], rtol=0.0, atol=1e-12)
        assert np.allclose(pref_res.upper_outer, full_res.upper_outer[sl], rtol=0.0, atol=1e-12)
        assert np.allclose(pref_res.lower_inner, full_res.lower_inner[sl], rtol=0.0, atol=1e-12)
        assert np.allclose(pref_res.lower_outer, full_res.lower_outer[sl], rtol=0.0, atol=1e-12)


def test_zero_repainting_disbalance_zones() -> None:
    full = _make_synthetic_ohlcv(220, seed=202)
    full_res = compute_disbalance_zones(full)
    assert float(np.max(np.abs(full_res.score))) <= 100.0 + 1e-9

    for t in (35, 85, 140, 219):
        pref_res = compute_disbalance_zones(full.slice_prefix(t + 1))
        assert np.allclose(pref_res.score, full_res.score[: t + 1], rtol=0.0, atol=1e-12)
        assert np.array_equal(pref_res.in_attention, full_res.in_attention[: t + 1])
        assert np.array_equal(pref_res.signal, full_res.signal[: t + 1])


def test_zero_repainting_peak_dump_and_grades() -> None:
    full = _make_synthetic_ohlcv(220, seed=303)
    full_res = compute_peak_dump(full)

    for t in (40, 95, 150, 219):
        pref_res = compute_peak_dump(full.slice_prefix(t + 1))
        assert np.array_equal(pref_res.grade_code, full_res.grade_code[: t + 1])
        assert np.allclose(pref_res.z_dev, full_res.z_dev[: t + 1], rtol=0.0, atol=1e-12)
        full_events_t = tuple(e for e in full_res.events if e.bar_idx <= t)
        assert pref_res.events == full_events_t

    # Deterministic Sniper PEAK test: calm range -> blow-off spike with upper wick & OI drop
    n = 70
    tf_ms = TF_MS["15m"]
    open_ts = 1_700_000_000_000 + np.arange(n, dtype=np.int64) * tf_ms
    o = np.full(n, 100.0, dtype=np.float64)
    h = np.full(n, 100.5, dtype=np.float64)
    lo = np.full(n, 99.5, dtype=np.float64)
    c = np.full(n, 100.0, dtype=np.float64)
    v = np.full(n, 1000.0, dtype=np.float64)
    oi = np.full(n, 50_000.0, dtype=np.float64)

    # Gradual run-up so RSI_7 > 78, then blow-off spike at bar 60
    for i in range(52, 60):
        c[i] = 100.0 + (i - 51) * 0.5
        o[i] = c[i] - 0.3
        h[i] = c[i] + 0.2
        lo[i] = o[i] - 0.1
    # Bar 60: huge spike with >=35% upper wick, 5x volume, negative candle delta & OI drop
    o[60], c[60], h[60], lo[60], v[60] = 104.0, 108.5, 112.5, 103.8, 6000.0
    oi[60] = 48_000.0
    qv = v * c
    tb_qv = qv * 0.55
    tb_qv[60] = qv[60] * 0.30  # net selling delta divergence on blow-off bar

    ohlcv = OHLCVArrays(
        open_ts=open_ts,
        open=o,
        high=h,
        low=lo,
        close=c,
        volume=v,
        quote_volume=qv,
        taker_buy_quote_volume=tb_qv,
        open_interest=oi,
    )
    res = compute_peak_dump(ohlcv)
    assert int(res.grade_code[60]) == -3
    sniper_events = [e for e in res.events if e.bar_idx == 60]
    assert len(sniper_events) == 1
    assert sniper_events[0].side == "PEAK"
    assert sniper_events[0].grade == "SNIPER"


def test_zero_repainting_reversal_zones_and_macro_floor() -> None:
    full = _make_synthetic_ohlcv(260, seed=404)
    full_res = compute_reversal_zones(full)
    assert float(np.min(full_res.capitulation_index)) >= 0.0
    assert float(np.max(full_res.capitulation_index)) <= 100.0

    for t in (50, 120, 190, 259):
        pref_res = compute_reversal_zones(full.slice_prefix(t + 1))
        assert np.allclose(
            pref_res.macro_floor, full_res.macro_floor[: t + 1], rtol=0.0, atol=1e-12
        )
        assert np.allclose(
            pref_res.capitulation_index,
            full_res.capitulation_index[: t + 1],
            rtol=0.0,
            atol=1e-12,
        )
        assert np.array_equal(pref_res.touch_signal, full_res.touch_signal[: t + 1])
        assert np.array_equal(pref_res.accumulation_bar, full_res.accumulation_bar[: t + 1])

    # Deep 70% drawdown onto Macro Floor with green close -> triggers touch & accumulation_bar
    n = 150
    tf_ms = TF_MS["1d"]
    open_ts = 1_700_000_000_000 + np.arange(n, dtype=np.int64) * tf_ms
    close = np.linspace(100.0, 22.0, n, dtype=np.float64)
    open_p = close - 0.2
    high = close + 0.5
    low = close - 0.5
    # Sharp capitulation wick into floor at bar 140 with green recovery close
    low[140] = 10.0
    open_p[140] = 15.0
    close[140] = 17.0
    high[140] = 18.0
    vol = np.full(n, 1000.0, dtype=np.float64)
    ohlcv = OHLCVArrays(
        open_ts=open_ts,
        open=open_p,
        high=high,
        low=low,
        close=close,
        volume=vol,
        quote_volume=vol * close,
        taker_buy_quote_volume=vol * close * 0.55,
    )
    res = compute_reversal_zones(ohlcv)
    assert bool(res.touch_signal[140]) is True
    assert bool(res.accumulation_bar[140]) is True

    low[141:143], high[141:143] = 10, 18
    open_p[140:143], close[140:143] = [18, 12, 12], [11, 17, 17]
    rebound = compute_reversal_zones(ohlcv)
    assert rebound.touch_signal[140:143].tolist() == [True, False, False]
    assert rebound.accumulation_bar[140:143].tolist() == [False, True, False]


def test_benchmark_stage4_5_450_symbols_x_500_bars() -> None:
    sample = _make_synthetic_ohlcv(500, seed=77)
    t0 = time.perf_counter()
    for _ in range(450):
        compute_neon_channel(sample)
        compute_disbalance_zones(sample)
        compute_peak_dump(sample)
        compute_reversal_zones(sample)
    elapsed = time.perf_counter() - t0
    assert elapsed < 10.0, f"Stage 4 & 5 benchmark too slow: {elapsed:.2f}s for 450x500"


def test_extreme_volatility_bounds() -> None:
    bars = _make_synthetic_ohlcv(120, seed=17)
    bars.high[-1] = 1e9
    with np.errstate(over="raise"):
        neon = compute_neon_channel(bars)
    assert np.isfinite(neon.upper_outer).all() and np.isfinite(neon.upper_inner).all()
    levels = compute_peak_dump(bars)
    assert levels.interest_zone == levels.threshold_star_low == 0


def test_warmup_masks_suppress_early_bars_for_disbalance_peak_dump_and_reversal() -> None:
    # Build 120 bars with an extreme spike at bar 25 (before EMA_50 / SMA_50 / EMA_100 warmup)
    # and verify all three indicators stay strictly silent during their warmup windows.
    n = 120
    tf_ms = TF_MS["1h"]
    open_ts = 1_700_000_000_000 + np.arange(n, dtype=np.int64) * tf_ms
    o = np.full(n, 100.0, dtype=np.float64)
    h = np.full(n, 100.5, dtype=np.float64)
    lo = np.full(n, 99.5, dtype=np.float64)
    c = np.full(n, 100.0, dtype=np.float64)
    v = np.full(n, 1000.0, dtype=np.float64)
    for i in range(18, 25):
        c[i] = 100.0 + (i - 17) * 0.6
        o[i] = c[i] - 0.3
        h[i] = c[i] + 0.2
        lo[i] = o[i] - 0.1
    # Extreme blow-off at bar 25 followed by mean reversion at bar 26
    o[25], c[25], h[25], lo[25], v[25] = 105.0, 110.0, 116.0, 104.5, 8000.0
    o[26], c[26], h[26], lo[26] = 110.0, 99.0, 110.5, 98.5
    # Deep drawdown at bar 35..45 (before bar 100) for reversal_zones
    for i in range(35, 45):
        c[i] = 50.0
        o[i] = 48.0
        h[i] = 51.0
        lo[i] = 30.0
    qv = v * c
    tb_qv = qv * 0.85
    tb_qv[25] = qv[25] * 0.15
    ohlcv = OHLCVArrays(
        open_ts=open_ts,
        open=o,
        high=h,
        low=lo,
        close=c,
        volume=v,
        quote_volume=qv,
        taker_buy_quote_volume=tb_qv,
    )

    dz = compute_disbalance_zones(ohlcv)
    assert not dz.in_attention[:50].any()
    assert not dz.signal[:50].any()

    pd_res = compute_peak_dump(ohlcv)
    assert not pd_res.grade_code[:50].any()
    assert all(e.bar_idx >= 50 for e in pd_res.events)

    rz = compute_reversal_zones(ohlcv)
    assert not rz.touch_signal[:100].any()
    assert not rz.accumulation_bar[:100].any()
