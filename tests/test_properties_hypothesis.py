"""Closed-bar properties for the indicator, strategy and risk boundaries."""

import math
from dataclasses import fields, replace
from typing import Any

import numpy as np
import pytest
from hypothesis import example, given, settings
from hypothesis import strategies as st

from pt_platform.config import ExecutionConfig
from pt_platform.core.json_codec import dumps_str, loads
from pt_platform.core.types import TF_MS
from pt_platform.execution.risk import BingXQuote, evaluate_pre_trade_risk
from pt_platform.indicators.accumulation import Accumulation, fixed_range_profile
from pt_platform.indicators.common import OHLCVArrays, atr_wilder
from pt_platform.indicators.disbalance_zones import compute_disbalance_zones
from pt_platform.indicators.divergences import compute_divergences
from pt_platform.indicators.liq_heatmap import compute_liq_heatmap
from pt_platform.indicators.liquidity_detector import compute_liquidity_detector
from pt_platform.indicators.neon_channel import compute_neon_channel
from pt_platform.indicators.peak_dump import compute_peak_dump
from pt_platform.indicators.profile_context import course_factors
from pt_platform.indicators.reversal_zones import compute_reversal_zones
from pt_platform.indicators.swing_breaks import confirmed_breaks
from pt_platform.strategies.common import build_indicator_facts_and_metrics
from pt_platform.strategies.higher_timeframes import Context, frame
from pt_platform.strategies.profile_strategy import evaluate_profile_strategy_detailed
from tests.test_profile_execution import _plan
from tests.test_structures import Bar, bars

_LENGTHS = (0, 1, 2, 3, 14, 25, 60, 250)
_WARMUP = {
    "macd": 25,
    "macd_signal": 33,
    "ma200": 199,
    "ema200": 199,
    "upper": 19,
    "lower": 19,
    "width": 19,
    "width_percentile": 118,
}


def _series(n: int, price: float, pattern: str, valid: bool, cycle: list[int]) -> OHLCVArrays:
    ts = np.arange(1, n + 1, dtype=np.int64) * TF_MS["1h"]
    end = ts + TF_MS["1h"] - 1
    close = np.full(n, price, dtype=float)
    if pattern != "flat":
        close *= 1 + np.resize(cycle, n) / 100
    if pattern == "shock" and n >= 3:
        close[n // 2] *= 100
        close[n // 2 + 1 :] *= 0.0001
    opens = np.roll(close, 1)
    opens[:1] = close[:1]
    volume = np.zeros(n) if pattern == "flat" else np.arange(n, dtype=float) % 7
    quote = close * volume
    return OHLCVArrays(
        ts,
        opens,
        np.maximum(opens, close),
        np.minimum(opens, close),
        close,
        volume,
        quote,
        quote * 0.4,
        open_interest=np.resize([0.0, np.nan, 100.0, 90.0], n),
        close_ts=end,
        oi_ts_ms=end,
        oi_valid=np.full(n, valid),
    )


def _outputs(data: OHLCVArrays) -> dict[str, Any]:
    return dict(
        liq=compute_liquidity_detector(data, symbol="X", tf="1h"),
        hm=compute_liq_heatmap(data),
        div=compute_divergences(data),
        disb=compute_disbalance_zones(data),
        neon=compute_neon_channel(data),
        pd_res=compute_peak_dump(data),
        rev=compute_reversal_zones(data),
    )


def _assert_series(name: str, full: Any, prefix: Any, n: int, cut: int) -> None:
    assert full.shape == (n,)
    start = _WARMUP.get(name, 0)
    assert np.isnan(full[:start]).all()
    assert np.isfinite(full[start:]).all()
    np.testing.assert_array_equal(prefix, full[:cut], err_msg=name)


@pytest.mark.parametrize("n", _LENGTHS)
@settings(max_examples=8, deadline=None)
@example(price=1e5, pattern="shock", valid=True, cycle=[0], split=17)
@example(price=1e-8, pattern="flat", valid=False, cycle=[0], split=1)
@given(
    price=st.one_of(st.floats(1e-8, 1e-6), st.floats(1.0, 1e5)),
    pattern=st.sampled_from(["flat", "shock", "trend"]),
    valid=st.booleans(),
    cycle=st.lists(st.integers(-20, 20), min_size=1, max_size=17),
    split=st.integers(0, 249),
)
def test_closed_bar_properties(
    n: int, price: float, pattern: str, valid: bool, cycle: list[int], split: int
) -> None:
    data = _series(n, price, pattern, valid, cycle)
    cut = (1 + split % (n - 1)) if n > 1 else n
    short = data.slice_prefix(cut)
    full, prefix = _outputs(data), _outputs(short)
    assert loads(dumps_str(full)).keys() == full.keys()
    for key, dto in full.items():
        for field in fields(dto):
            value = getattr(dto, field.name)
            if isinstance(value, np.ndarray):
                _assert_series(field.name, value, getattr(prefix[key], field.name), n, cut)
            elif isinstance(value, float):
                assert math.isfinite(value)
    factors, early = course_factors(data.close), course_factors(short.close)
    for name in factors._fields:
        _assert_series(name, getattr(factors, name), getattr(early, name), n, cut)
    assert (factors.lower[19:] >= 0).all()
    for band in full["hm"].bands:
        assert 0 <= band.price_low <= band.price <= band.price_high
    for zone in full["liq"].zones:
        assert 0 <= zone.bottom <= zone.poc <= zone.top
    neon, peak = full["neon"], full["pd_res"]
    assert (neon.lower_outer >= 0).all() and (full["rev"].macro_floor >= 0).all()
    assert 0 <= peak.threshold_star_low <= peak.interest_zone <= peak.overheat_zone
    assert prefix["pd_res"].events == tuple(e for e in peak.events if e.bar_idx < cut)
    assert prefix["div"].signals == tuple(s for s in full["div"].signals if s.confirmed_idx < cut)
    assert list(confirmed_breaks(short)) == [(i, b) for i, b in confirmed_breaks(data) if i < cut]
    if pattern == "flat":
        assert not atr_wilder(data.high, data.low, data.close).any()
        assert not peak.events and not full["liq"].zones
    result = evaluate_profile_strategy_detailed(
        symbol="X", tf="1h", ohlcv=data, now_ms=1, volume_24h_usdt=1e8, precomputed_liq=full["liq"]
    )
    assert loads(dumps_str(result))["status"] == result.status
    if not n:
        assert result.reason_code == "INSUFFICIENT_BARS"
        return
    context = Context(frames=(frame("X", "1h", data, full["liq"]),))
    assert "map" in loads(dumps_str(context.summary(float(data.close[-1]))))
    facts, metrics = build_indicator_facts_and_metrics(
        ohlcv=data, tf="1h", oi_valid_last=valid, **full
    )
    assert loads(dumps_str([facts, metrics])) == [facts, metrics]
    box = Accumulation(0, cut - 1, float(short.low.min()), float(short.high.max()), 3)
    profile = fixed_range_profile(data, box)
    assert profile == fixed_range_profile(short, box)
    if profile:
        assert box.bottom <= profile.val <= profile.poc <= profile.vah <= box.top
    else:
        assert not short.volume.any()


@given(skew=st.integers(-1100, 0), meta=st.sampled_from(["", "null", "{}", "valid"]))
@example(skew=-1000, meta="valid")
@example(skew=-1001, meta="valid")
def test_risk_clock_and_metadata(skew: int, meta: str) -> None:
    plan = _plan()
    now = 100_000
    result = evaluate_pre_trade_risk(
        plan=plan if meta == "valid" else replace(plan, meta_json=meta),
        quote=BingXQuote(100.2, 100.3, 100.25, now - skew, now - skew),
        free_balance_usdt=1000.0,
        open_positions_count=0,
        open_exposure_usdt=0.0,
        has_symbol_position=False,
        min_qty=0.01,
        min_notional=5.0,
        cfg=ExecutionConfig(kill_switch=False),
        tradable_on_bingx=True,
        now_ms=now,
        live_volume_24h_usdt=30_000_000.0,
        live_ticker_ts_ms=now,
    )
    assert result.approved == (meta == "valid" and skew >= -1000)
    assert loads(dumps_str(result))["amount"] == result.amount
    if meta != "valid":
        assert result.reason == "INVALID_PROFILE_METADATA"
    elif skew < -1000:
        assert result.reason == "STALE_BINGX_QUOTE"


@pytest.mark.parametrize("mirror", [False, True])
@pytest.mark.parametrize("origin_low", [92.0, 95.0])
def test_swing_break_strict_edge_and_invalid_wick(mirror: bool, origin_low: float) -> None:
    # L, H, HL, HH. A bad origin with its body below the low cannot arm protection.
    seq: list[Bar] = [(100, 101, 99, 100.5)] * 19
    seq[3] = (96, 100, 90, 94)
    seq[7] = (102, 105, 100, 104)
    seq[11] = (97, 100, origin_low, 94)
    seq[15] = (102, 108, 100, 104)
    seq.extend([(92, 93, 89, 91), (91, 93, 89, 90), (90, 91, 88, 89), (89, 90, 87, 88)])
    if mirror:
        seq = [(200 - o, 200 - low, 200 - h, 200 - c) for o, h, low, c in seq]
    events = list(confirmed_breaks(bars(seq)))
    if origin_low > 94:
        assert not events
    else:
        assert [(t, e.pivot, e.bull, e.early) for t, e in events] == [(21, 11, mirror, False)]
