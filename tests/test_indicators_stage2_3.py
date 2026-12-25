"""Zero-Repainting causality, methodology, and 450-symbol benchmark tests for Stages 2 & 3."""

from __future__ import annotations

import time

import numpy as np

from pt_platform.core.types import TF_MS
from pt_platform.indicators.common import OHLCVArrays
from pt_platform.indicators.divergences import compute_divergences
from pt_platform.indicators.liq_heatmap import compute_liq_heatmap
from pt_platform.indicators.liquidity_detector import compute_liquidity_detector


def _make_synthetic_ohlcv(n: int = 240, *, seed: int = 42) -> OHLCVArrays:
    rng = np.random.default_rng(seed)
    tf_ms = TF_MS["1h"]
    base_ts = 1_700_000_000_000
    open_ts = base_ts + np.arange(n, dtype=np.int64) * tf_ms

    # Construct regime shifts: trends, tight consolidations, sweeps, and reversals
    close = np.empty(n, dtype=np.float64)
    price = 100.0
    for i in range(n):
        if 20 <= i < 32:
            price = 100.0 + 0.6 * np.sin(i * 1.6)
        elif i == 32:
            price = 105.5
        elif 60 <= i < 72:
            price = 108.0 + 0.5 * np.sin(i * 1.7)
        elif i == 72:
            price = 102.0
        else:
            price = max(20.0, price + float(rng.normal(0.0, 1.1)))
        close[i] = price

    open_p = np.roll(close, 1)
    open_p[0] = close[0] - 0.3
    spread = np.abs(rng.normal(0.7, 0.25, size=n)) + 0.2
    high = np.maximum(open_p, close) + spread * 0.55
    low = np.minimum(open_p, close) - spread * 0.55
    volume = rng.uniform(500.0, 2500.0, size=n)
    volume[32] = 6500.0
    volume[72] = 7200.0
    quote_volume = volume * close
    buy_ratio = np.clip(0.5 + (close - open_p) / (high - low + 1e-9) * 0.35, 0.1, 0.9)
    taker_buy_qv = quote_volume * buy_ratio
    oi = 100_000.0 + np.cumsum(rng.normal(250.0, 900.0, size=n))

    return OHLCVArrays(
        open_ts=open_ts,
        open=open_p,
        high=high,
        low=low,
        close=close,
        volume=volume,
        quote_volume=quote_volume,
        taker_buy_quote_volume=taker_buy_qv,
        open_interest=oi,
    )


def test_zero_repainting_liquidity_detector() -> None:
    full = _make_synthetic_ohlcv(240, seed=7)
    full_res = compute_liquidity_detector(full)

    for t in (40, 80, 120, 160, 200, 239):
        pref = full.slice_prefix(t + 1)
        pref_res = compute_liquidity_detector(pref)

        assert np.array_equal(pref_res.active_bull_count, full_res.active_bull_count[: t + 1])
        assert np.array_equal(pref_res.active_bear_count, full_res.active_bear_count[: t + 1])
        assert np.array_equal(pref_res.pp_signal, full_res.pp_signal[: t + 1])
        assert np.array_equal(pref_res.trap_signal, full_res.trap_signal[: t + 1])
        assert np.array_equal(pref_res.mitigated_signal, full_res.mitigated_signal[: t + 1])

        full_zones_up_to_t = [z for z in full_res.zones if z.confirmed_idx <= t]
        assert len(pref_res.zones) == len(full_zones_up_to_t)
        for pz, fz in zip(pref_res.zones, full_zones_up_to_t, strict=True):
            assert pz.zone_id == fz.zone_id
            assert pz.kind == fz.kind
            assert pz.construct == fz.construct
            assert pz.top == fz.top
            assert pz.bottom == fz.bottom
            if fz.swept_idx is None or fz.swept_idx > t:
                assert pz.swept_idx is None
            else:
                assert pz.swept_idx == fz.swept_idx
                assert pz.state == fz.state


def test_zero_repainting_liq_heatmap() -> None:
    full = _make_synthetic_ohlcv(240, seed=11)
    fo = [(int(full.open_ts[30]), 50_000.0, "SELL"), (int(full.open_ts[110]), 120_000.0, "BUY")]
    full_res = compute_liq_heatmap(full, force_orders=fo)

    for t in (45, 90, 135, 180, 239):
        pref = full.slice_prefix(t + 1)
        pref_res = compute_liq_heatmap(pref, force_orders=fo)

        assert np.array_equal(pref_res.active_count, full_res.active_count[: t + 1])
        assert np.array_equal(pref_res.swept_count_at_bar, full_res.swept_count_at_bar[: t + 1])
        assert np.allclose(
            pref_res.max_active_intensity,
            full_res.max_active_intensity[: t + 1],
            rtol=0.0,
            atol=1e-12,
        )

        full_bands_t = [b for b in full_res.bands if b.start_idx <= t]
        assert len(pref_res.bands) == len(full_bands_t)
        for pb, fb in zip(pref_res.bands, full_bands_t, strict=True):
            assert pb.band_id == fb.band_id
            assert pb.tier == fb.tier
            if fb.superseded_idx is not None and fb.superseded_idx <= t:
                assert pb.state == "SUPERSEDED" and pb.superseded_idx == fb.superseded_idx
                assert pb.swept_idx is None
            elif fb.swept_idx is None or fb.swept_idx > t:
                assert pb.state == "ACTIVE"
                assert pb.swept_idx is None
            else:
                assert pb.state == "SWEPT"
                assert pb.swept_idx == fb.swept_idx


def test_zero_repainting_divergences() -> None:
    full = _make_synthetic_ohlcv(240, seed=19)
    full_res = compute_divergences(full)

    for t in (50, 100, 150, 200, 239):
        pref = full.slice_prefix(t + 1)
        pref_res = compute_divergences(pref)

        assert np.array_equal(pref_res.bull_signal, full_res.bull_signal[: t + 1])
        assert np.array_equal(pref_res.bear_signal, full_res.bear_signal[: t + 1])
        assert np.allclose(pref_res.rsi, full_res.rsi[: t + 1], rtol=0.0, atol=1e-12)
        assert np.allclose(pref_res.cvd, full_res.cvd[: t + 1], rtol=0.0, atol=1e-12)

        full_sigs_t = [s for s in full_res.signals if s.confirmed_idx <= t]
        assert pref_res.signals == tuple(full_sigs_t)
        for s in pref_res.signals:
            assert s.confirmed_idx == s.pivot2_idx + 3


def test_liquidity_detector_methodology_lifecycle_and_pp() -> None:
    # Build deterministic sequence:
    # 0..19: warmup around 100
    # 20..29: 10-bar tight base [99.2 .. 100.8] with 4+ touches
    # 30: strong bullish displacement breakout to 105.0 (creates BULL BASE)
    # 35: shallow retest dipping into [99.2 .. 100.8] closing at 102.0 -> MITIGATED
    n = 60
    tf_ms = TF_MS["1h"]
    open_ts = 1_700_000_000_000 + np.arange(n, dtype=np.int64) * tf_ms
    o = np.full(n, 100.0, dtype=np.float64)
    h = np.full(n, 100.6, dtype=np.float64)
    lo = np.full(n, 99.4, dtype=np.float64)
    c = np.full(n, 100.1, dtype=np.float64)
    v = np.full(n, 1000.0, dtype=np.float64)

    # 4+ touches inside base 20..29
    for idx in (20, 22, 25, 27):
        h[idx] = 100.8
    for idx in (21, 24, 26, 28):
        lo[idx] = 99.2

    # Bar 30: displacement breakout up
    o[30], h[30], lo[30], c[30], v[30] = 100.4, 105.2, 100.2, 104.8, 5000.0
    for idx in range(31, 35):
        o[idx], h[idx], lo[idx], c[idx] = 104.5, 105.0, 103.5, 104.0

    # Bar 35: first touch into [99.2, 100.8] with bullish reaction close
    o[35], h[35], lo[35], c[35] = 103.0, 103.2, 100.3, 102.5
    for idx in range(36, 45):
        o[idx], h[idx], lo[idx], c[idx] = 103.0, 103.5, 102.5, 103.2

    # Extreme upper wick at bar 48 + two bearish bodies do not break a confirmed swing
    o[48], h[48], lo[48], c[48] = 103.2, 108.0, 103.0, 103.6
    o[49], h[49], lo[49], c[49] = 103.4, 103.5, 101.8, 102.0
    o[50], h[50], lo[50], c[50] = 102.0, 102.1, 100.5, 100.8

    ohlcv = OHLCVArrays(
        open_ts=open_ts,
        open=o,
        high=h,
        low=lo,
        close=c,
        volume=v,
        quote_volume=v * c,
        taker_buy_quote_volume=v * c * 0.55,
    )
    res = compute_liquidity_detector(ohlcv)

    bull_bases = [z for z in res.zones if z.kind == "BASE" and z.direction == "BULL"]
    assert len(bull_bases) >= 1
    b = bull_bases[0]
    assert b.confirmed_idx == 30
    assert b.touches >= 4
    assert b.state == "MITIGATED"
    assert b.swept_idx == 35
    assert bool(res.mitigated_signal[35]) is True

    pp_zones = [z for z in res.zones if z.kind == "PP" and z.direction == "BEAR"]
    # One failed high after a range cannot establish a prior HH + HL trend.
    assert not pp_zones
    assert not res.pp_signal.any()
    assert not any(z.kind == "WICK_REJECTION" for z in res.zones)
    assert int(res.pp_signal[50]) == 0


def test_heatmap_swept_cutoff_and_divergence_ray_cleanliness() -> None:
    # Heatmap SWEPT check: sharp swing low at bar 20, confirmed at 24, swept at bar 40
    n = 60
    tf_ms = TF_MS["1h"]
    open_ts = 1_700_000_000_000 + np.arange(n, dtype=np.int64) * tf_ms
    c = np.full(n, 100.0, dtype=np.float64)
    o = np.full(n, 100.0, dtype=np.float64)
    h = np.full(n, 100.8, dtype=np.float64)
    lo = np.full(n, 99.4, dtype=np.float64)
    v = np.full(n, 1000.0, dtype=np.float64)

    # Clear swing low at bar 20
    lo[20] = 95.0
    c[20] = 96.0
    v[20] = 8000.0
    # Bars 21..39 stay above 96.0 so 10x/25x long liq levels remain unswept
    for idx in range(21, 40):
        lo[idx] = 97.5
        h[idx] = 100.5
    # Bar 40 crashes through 85.0 -> sweeps ALL long liq levels projected from 95.0
    lo[40] = 80.0
    c[40] = 84.0

    ohlcv = OHLCVArrays(
        open_ts=open_ts,
        open=o,
        high=h,
        low=lo,
        close=c,
        volume=v,
        quote_volume=v * c,
        taker_buy_quote_volume=v * c * 0.5,
    )
    hm = compute_liq_heatmap(ohlcv)
    long_bands = [b for b in hm.bands if b.side == "LONG_LIQ" and b.start_idx == 24]
    assert len(long_bands) >= 1
    assert all(b.state == "SWEPT" and b.swept_idx == 40 for b in long_bands)

    from dataclasses import replace

    starts = open_ts[0] + np.arange(n, dtype=np.int64) * TF_MS["4h"]
    four = replace(ohlcv, open_ts=starts, close_ts=starts + TF_MS["4h"] - 1)
    early = (int(starts[24]) + 1_800_000, long_bands[0].price, "SELL")
    bands = compute_liq_heatmap(four, force_orders=[early]).bands
    assert any(b.start_idx == 24 and b.cascade_validated for b in bands)

    # Divergence test: confirm causal ray cleanliness and distance [8..60]
    div_ohlcv = _make_synthetic_ohlcv(260, seed=101)
    div_res = compute_divergences(div_ohlcv)
    for sig in div_res.signals:
        assert 8 <= sig.pivot2_idx - sig.pivot1_idx <= 60
        assert sig.confirmed_idx == sig.pivot2_idx + 3


def test_liq_heatmap_force_order_side_validation() -> None:
    from dataclasses import replace

    # Build a synthetic sequence with both a confirmed swing low (LONG_LIQ) and high (SHORT_LIQ)
    ohlcv = _make_synthetic_ohlcv(120, seed=17)
    starts = ohlcv.open_ts[0] + np.arange(len(ohlcv), dtype=np.int64) * TF_MS["4h"]
    four = replace(ohlcv, open_ts=starts, close_ts=starts + TF_MS["4h"] - 1)
    base_res = compute_liq_heatmap(four)
    long_band = next(b for b in base_res.bands if b.side == "LONG_LIQ")
    short_band = next(b for b in base_res.bands if b.side == "SHORT_LIQ")

    long_fo_ts = int(starts[long_band.start_idx]) + 1_800_000
    short_fo_ts = int(starts[short_band.start_idx]) + 1_800_000

    # Opposite sides must NOT validate cascades
    wrong_sides = compute_liq_heatmap(
        four,
        force_orders=[
            (long_fo_ts, long_band.price, "BUY"),
            (short_fo_ts, short_band.price, "SELL"),
        ],
    )
    assert not any(
        b.side == "LONG_LIQ" and b.start_idx == long_band.start_idx and b.cascade_validated
        for b in wrong_sides.bands
    )
    assert not any(
        b.side == "SHORT_LIQ" and b.start_idx == short_band.start_idx and b.cascade_validated
        for b in wrong_sides.bands
    )

    # Matching sides (LONG_LIQ <-> SELL, SHORT_LIQ <-> BUY) MUST validate cascades
    right_sides = compute_liq_heatmap(
        four,
        force_orders=[
            (long_fo_ts, long_band.price, "SELL"),
            (short_fo_ts, short_band.price, "BUY"),
        ],
    )
    assert any(
        b.side == "LONG_LIQ" and b.start_idx == long_band.start_idx and b.cascade_validated
        for b in right_sides.bands
    )
    assert any(
        b.side == "SHORT_LIQ" and b.start_idx == short_band.start_idx and b.cascade_validated
        for b in right_sides.bands
    )


def test_benchmark_450_symbols_x_500_bars() -> None:
    sample = _make_synthetic_ohlcv(500, seed=33)
    t0 = time.perf_counter()
    for _ in range(450):
        compute_liquidity_detector(sample)
        compute_liq_heatmap(sample)
        compute_divergences(sample)
    elapsed = time.perf_counter() - t0
    # Must comfortably fit 2-core budget (< 7.5s for 450x500)
    assert elapsed < 7.5, f"Benchmark too slow: {elapsed:.2f}s for 450x500"
