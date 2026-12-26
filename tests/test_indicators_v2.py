"""Strict Stage 2 v2 indicator tests: exact prefix equality n=0..500, OI masks, regimes."""

from __future__ import annotations

import numpy as np

from pt_platform.indicators.common import OHLCVArrays
from pt_platform.indicators.disbalance_zones import compute_disbalance_zones
from pt_platform.indicators.divergences import compute_divergences
from pt_platform.indicators.liq_heatmap import compute_liq_heatmap
from pt_platform.indicators.liquidity_detector import compute_liquidity_detector
from pt_platform.indicators.neon_channel import compute_neon_channel
from pt_platform.indicators.peak_dump import compute_peak_dump
from pt_platform.indicators.reversal_zones import compute_reversal_zones


def _make_rich_ohlcv(n: int = 160, seed: int = 7) -> OHLCVArrays:
    rng = np.random.default_rng(seed)
    tf_ms = 3_600_000
    base_ts = 1_700_000_000_000
    open_ts = base_ts + np.arange(n, dtype=np.int64) * tf_ms
    close_ts = open_ts + tf_ms - 1
    rets = rng.normal(0.0, 0.015, size=n)
    close = 100.0 * np.exp(np.cumsum(rets))
    open_ = np.empty(n, dtype=np.float64)
    open_[0] = 100.0
    if n > 1:
        open_[1:] = close[:-1]
    spread = np.abs(rng.normal(0.008, 0.004, size=n)) * close
    high = np.maximum(open_, close) + spread
    low = np.maximum(np.minimum(open_, close) - spread, 1e-6)
    volume = rng.uniform(50.0, 500.0, size=n)
    quote_volume = volume * close
    taker_buy = quote_volume * rng.uniform(0.3, 0.7, size=n)
    oi = 10_000.0 + np.cumsum(rng.normal(0.0, 150.0, size=n))
    oi = np.maximum(oi, 100.0)
    oi_valid = np.ones(n, dtype=np.bool_)
    oi_ts_ms = close_ts - 60_000
    return OHLCVArrays(
        open_ts=open_ts,
        open=open_,
        high=high,
        low=low,
        close=close,
        volume=volume,
        quote_volume=quote_volume,
        taker_buy_quote_volume=taker_buy,
        open_interest=oi,
        close_ts=close_ts,
        oi_ts_ms=oi_ts_ms,
        oi_valid=oi_valid,
    )


def test_exact_prefix_equality_including_warmup_boundaries() -> None:
    """Every indicator must satisfy exact prefix[t] == full[t] on warmup 1..30 and beyond."""
    full = _make_rich_ohlcv(500, seed=11)
    # Verify empty input doesn't crash
    empty = full.slice_prefix(0)
    assert len(compute_liquidity_detector(empty).zones) == 0
    assert len(compute_liq_heatmap(empty).bands) == 0
    assert compute_neon_channel(empty).status == "Нет данных"
    assert compute_disbalance_zones(empty).score.size == 0
    assert compute_peak_dump(empty).grade_code.size == 0
    assert compute_reversal_zones(empty).regime == "NEUTRAL"
    assert len(compute_divergences(empty).signals) == 0

    full_ld = compute_liquidity_detector(full)
    full_hm = compute_liq_heatmap(full)
    full_nc = compute_neon_channel(full)
    full_dz = compute_disbalance_zones(full)
    full_pd = compute_peak_dump(full)
    full_rz = compute_reversal_zones(full)
    full_dv = compute_divergences(full)

    check_lengths = range(1, 501)
    for length in check_lengths:
        t = length - 1
        pref = full.slice_prefix(length)

        ld = compute_liquidity_detector(pref)
        assert int(ld.active_bull_count[t]) == int(full_ld.active_bull_count[t])
        assert int(ld.active_bear_count[t]) == int(full_ld.active_bear_count[t])
        assert ld.wick_poke_signal[t] == full_ld.wick_poke_signal[t]
        assert int(ld.pp_signal[t]) == int(full_ld.pp_signal[t])
        assert int(ld.trap_signal[t]) == int(full_ld.trap_signal[t])
        assert int(ld.double_trap_signal[t]) == int(full_ld.double_trap_signal[t])
        assert bool(ld.mitigated_signal[t]) == bool(full_ld.mitigated_signal[t])

        hm = compute_liq_heatmap(pref)
        assert int(hm.active_count[t]) == int(full_hm.active_count[t])
        assert int(hm.swept_count_at_bar[t]) == int(full_hm.swept_count_at_bar[t])
        np.testing.assert_allclose(
            hm.max_active_intensity[t], full_hm.max_active_intensity[t], rtol=0.0, atol=1e-12
        )

        nc = compute_neon_channel(pref)
        np.testing.assert_allclose(nc.mid[t], full_nc.mid[t], rtol=0.0, atol=1e-12)
        np.testing.assert_allclose(nc.sigma[t], full_nc.sigma[t], rtol=0.0, atol=1e-12)

        dz = compute_disbalance_zones(pref)
        np.testing.assert_allclose(dz.score[t], full_dz.score[t], rtol=0.0, atol=1e-12)
        assert int(dz.signal[t]) == int(full_dz.signal[t])

        pd = compute_peak_dump(pref)
        assert int(pd.grade_code[t]) == int(full_pd.grade_code[t])
        np.testing.assert_allclose(pd.z_dev[t], full_pd.z_dev[t], rtol=0.0, atol=1e-12)

        rz = compute_reversal_zones(pref)
        np.testing.assert_allclose(rz.macro_floor[t], full_rz.macro_floor[t], rtol=0.0, atol=1e-12)
        assert bool(rz.touch_signal[t]) == bool(full_rz.touch_signal[t])
        assert bool(rz.accumulation_bar[t]) == bool(full_rz.accumulation_bar[t])

        dv = compute_divergences(pref)
        np.testing.assert_equal(dv.macd_signal[t], full_dv.macd_signal[t])
        np.testing.assert_equal(dv.macd[t], full_dv.macd[t])
        assert int(dv.bull_signal[t]) == int(full_dv.bull_signal[t])
        assert int(dv.bear_signal[t]) == int(full_dv.bear_signal[t])


def test_divergences_reject_missing_oi_segments() -> None:
    """Missing/NaN OI segments must produce ZERO fake OI divergences."""
    ohlcv = _make_rich_ohlcv(100, seed=42)
    oi = np.full(100, np.nan, dtype=np.float64)
    oi_valid = np.zeros(100, dtype=np.bool_)
    # Only last 5 bars have valid OI -> no pivot pair [p1..p2] with min_dist=8 can have valid OI
    oi[95:] = 50_000.0
    oi_valid[95:] = True
    masked = OHLCVArrays(
        open_ts=ohlcv.open_ts,
        open=ohlcv.open,
        high=ohlcv.high,
        low=ohlcv.low,
        close=ohlcv.close,
        volume=ohlcv.volume,
        quote_volume=ohlcv.quote_volume,
        taker_buy_quote_volume=ohlcv.taker_buy_quote_volume,
        open_interest=oi,
        close_ts=ohlcv.close_ts,
        oi_ts_ms=ohlcv.oi_ts_ms,
        oi_valid=oi_valid,
    )
    res = compute_divergences(masked)
    assert all(sig.metric != "OI" for sig in res.signals)


def test_neon_channel_flat_series_is_neutral() -> None:
    n = 40
    ts = 1_700_000_000_000 + np.arange(n, dtype=np.int64) * 3_600_000
    flat = np.full(n, 100.0, dtype=np.float64)
    ohlcv = OHLCVArrays(
        open_ts=ts, open=flat, high=flat, low=flat, close=flat,
        volume=np.ones(n), quote_volume=flat, taker_buy_quote_volume=flat * 0.5,
    )
    res = compute_neon_channel(ohlcv)
    assert res.status == "Цена внутри канала"


def test_reversal_zones_regimes_and_zero_volume_guard() -> None:
    n = 60
    ts = 1_700_000_000_000 + np.arange(n, dtype=np.int64) * 86_400_000
    flat = np.full(n, 50.0, dtype=np.float64)
    zeros = np.zeros(n, dtype=np.float64)
    ohlcv = OHLCVArrays(
        open_ts=ts, open=flat, high=flat, low=flat, close=flat,
        volume=zeros, quote_volume=zeros, taker_buy_quote_volume=zeros,
    )
    res = compute_reversal_zones(ohlcv)
    assert res.regime == "NEUTRAL"
    assert not bool(np.any(res.touch_signal))


def test_liquidity_detector_emits_first_touch_event_on_confirmed_zone() -> None:
    """Reproduces P0.3: base forms at bar 30, first touch at bar 33 emits FirstTouchEvent."""
    n = 34
    ts = 1_700_000_000_000 + np.arange(n, dtype=np.int64) * 3_600_000
    o = np.full(n, 100.0, dtype=np.float64)
    c = np.full(n, 100.0, dtype=np.float64)
    h = np.full(n, 100.5, dtype=np.float64)
    lo = np.full(n, 99.5, dtype=np.float64)
    # Alternate touches so bars independently touch top & bottom
    for i in range(30):
        if i % 2 == 0:
            h[i], lo[i] = 100.5, 99.9
        else:
            h[i], lo[i] = 100.1, 99.5
    # Bar 30: breakout above base
    o[30], c[30], h[30], lo[30] = 100.0, 101.8, 102.3, 99.9
    # Bars 31..32: cleanly above base
    o[31], c[31], h[31], lo[31] = 101.8, 102.1, 102.5, 101.5
    o[32], c[32], h[32], lo[32] = 102.1, 101.9, 102.3, 101.4
    # Bar 33: first return touching base VA (inside val..vah) with bullish close
    o[33], c[33], h[33], lo[33] = 101.4, 101.8, 102.0, 100.25

    vol = np.full(n, 100.0, dtype=np.float64)
    ohlcv = OHLCVArrays(
        open_ts=ts, open=o, high=h, low=lo, close=c,
        volume=vol, quote_volume=vol * c, taker_buy_quote_volume=vol * c * 0.55,
    )
    res = compute_liquidity_detector(ohlcv)
    assert any(z.confirmed_idx == 30 and z.direction == "BULL" for z in res.zones)
    ft_33 = [ft for ft in res.first_touch_events if ft.bar_idx == 33]
    assert len(ft_33) >= 1
    assert ft_33[0].zone.confirmed_idx < 33
    assert ft_33[0].zone.state == "ACTIVE"
    assert ft_33[0].reaction_ok is True


def test_heatmap_zero_retroactive_tier_change_on_seed33() -> None:
    """No HeatmapBand may ever change its tier retroactively after creation."""
    full = _make_rich_ohlcv(260, seed=33)
    full_hm = compute_liq_heatmap(full)
    full_by_id = {b.band_id: b for b in full_hm.bands}
    # Check several prefix snapshots to confirm every band keeps its birth tier
    for length in (50, 100, 150, 200, 240):
        pref_hm = compute_liq_heatmap(full.slice_prefix(length))
        for b in pref_hm.bands:
            assert b.band_id in full_by_id
            assert full_by_id[b.band_id].tier == b.tier


def test_disbalance_no_consecutive_double_firing_seed7() -> None:
    """Disbalance must re-arm strictly AFTER evaluating bar i (no back-to-back signals)."""
    ohlcv = _make_rich_ohlcv(200, seed=7)
    res = compute_disbalance_zones(ohlcv)
    sig = res.signal
    for i in range(1, len(sig)):
        if sig[i] != 0:
            assert sig[i - 1] != sig[i], f"Consecutive double-firing at bar {i}"


def test_divergence_metrics_use_clean_rays_and_explicit_oi_mask() -> None:
    from dataclasses import replace

    from pt_platform.indicators.common import ema

    observed: set[tuple[str, str]] = set()
    for seed in range(10):
        bars = _make_rich_ohlcv(500, seed=seed)
        result = compute_divergences(bars)
        assert bars.open_interest is not None
        oscillators = {
            "RSI": result.rsi, "CVD": result.cvd, "OI": bars.open_interest,
            "MACD": ema(bars.close, 12) - ema(bars.close, 26),
        }
        for signal in result.signals:
            observed.add((signal.metric, signal.kind))
            p, q = signal.pivot1_idx, signal.pivot2_idx
            assert signal.confirmed_idx == q + 3
            if signal.metric == "RSI":
                assert p >= 14
            sign = 1 if signal.kind.endswith("BEAR") else -1
            price = bars.high if sign == 1 else bars.low
            for series in (price, oscillators[signal.metric]):
                ray = np.linspace(series[p], series[q], q - p + 1)
                assert np.all(sign * (series[p:q + 1] - ray) <= 1e-8)
            if signal.metric == "OI":
                mask = np.ones(len(bars), dtype=np.bool_)
                mask[(p + q) // 2] = False
                assert signal not in compute_divergences(replace(bars, oi_valid=mask)).signals
        unmasked = compute_divergences(replace(bars, oi_valid=None))
        assert all(s.metric != "OI" for s in unmasked.signals)
    assert len(observed) == 16


def test_micro_macd_ray_rejects_intersection() -> None:
    from pt_platform.indicators.divergences import _is_ray_clean_list

    assert not _is_ray_clean_list([1e-9, 1e-9, 1.9e-9, 1e-9], 0, 3, is_upper=True)


def test_liq_heatmap_oi_boost_respects_oi_max_age_ms() -> None:
    from dataclasses import replace

    from pt_platform.indicators.common import OI_MAX_AGE_MS

    data = _make_rich_ohlcv(80, seed=2)
    assert data.close_ts is not None
    # Construct sharp swing low at bar 20 with fresh intra-bar OI jump vs stale prev OI.
    data.low[20] = data.low[20] * 0.85
    data.quote_volume[20] = float(np.max(data.quote_volume) * 3.0)
    oi = np.full(80, 10_000.0, dtype=np.float64)
    oi[20] = 10_500.0
    oi_prev = np.full(80, 10_000.0, dtype=np.float64)
    oi_ts = data.close_ts - 60_000
    fresh = replace(
        data,
        open_interest=oi,
        oi_ts_ms=oi_ts,
        oi_valid=np.ones(80, dtype=np.bool_),
        oi_prev_value=oi_prev,
        oi_prev_ts_ms=data.close_ts - OI_MAX_AGE_MS,
        oi_prev_valid=np.ones(80, dtype=np.bool_),
    )
    stale = replace(fresh, oi_prev_ts_ms=data.close_ts - (OI_MAX_AGE_MS + 1))

    res_fresh = compute_liq_heatmap(fresh)
    res_stale = compute_liq_heatmap(stale)
    bands_fresh = [b for b in res_fresh.bands if b.start_idx == 24 and b.side == "LONG_LIQ"]
    bands_stale = [b for b in res_stale.bands if b.start_idx == 24 and b.side == "LONG_LIQ"]
    assert bands_fresh and bands_stale
    assert bands_fresh[0].intensity > bands_stale[0].intensity
    # Zero-repainting check with OI freshness fields populated
    pref = compute_liq_heatmap(fresh.slice_prefix(25))
    assert np.allclose(pref.max_active_intensity, res_fresh.max_active_intensity[:25])
