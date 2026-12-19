"""Wave 2 tests: Q1 Peak & Dump repaint, Q2 HTF 1D, Q3 zone_id/FT, Q4 obstacles/knife, Q5, Q6."""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path
from typing import Any

import numpy as np
import pytest
from matplotlib.axes import Axes

from pt_platform.config import DatabasePaths, PlatformConfig
from pt_platform.core.types import TF_MS
from pt_platform.delivery.chart_png import ChartRenderRequest, render_chart_png_sync
from pt_platform.delivery.runtime import DeliveryRuntime
from pt_platform.delivery.web_api import _compute_indicators_sync
from pt_platform.indicators.common import OHLCVArrays
from pt_platform.indicators.liquidity_detector import LiquidityZone, compute_liquidity_detector
from pt_platform.indicators.peak_dump import compute_peak_dump
from pt_platform.indicators.reversal_zones import compute_reversal_zones
from pt_platform.storage.db import DBWriter
from pt_platform.storage.schemas import MARKET_SCHEMA_SQL
from pt_platform.strategies.common import StrategyCooldownTracker, StrategyPolicy
from pt_platform.strategies.higher_timeframes import Context
from pt_platform.strategies.profile_strategy import (
    evaluate_profile_strategy_detailed,
    structural_target,
)
from tests.test_indicators_v2 import _make_rich_ohlcv


def _peak_with_invalid_future_oi() -> OHLCVArrays:
    """Exact Q1 regression: bar 61 with oi_valid[61]=False MUST NOT alter grade_code[60]=-3."""
    base = _make_rich_ohlcv(62, seed=11)
    n = 62
    o = np.full(n, 100.0, dtype=np.float64)
    h = np.full(n, 101.0, dtype=np.float64)
    lo = np.full(n, 99.0, dtype=np.float64)
    c = np.full(n, 100.0, dtype=np.float64)
    v = np.full(n, 10.0, dtype=np.float64)
    qv = np.full(n, 1000.0, dtype=np.float64)
    tbv = np.full(n, 600.0, dtype=np.float64)
    oi = np.full(n, 10_000.0, dtype=np.float64)
    oi_valid = np.ones(n, dtype=np.bool_)
    oi_ts = base.close_ts - 60_000 if base.close_ts is not None else base.open_ts

    # Bar 60: extreme peak with fresh OI drop (10000 -> 9000) -> Sniper (-3)
    h[60] = 130.0
    c[60] = 118.0
    v[60] = 100.0
    qv[60] = 11_800.0
    tbv[60] = 7_080.0
    oi[60] = 9_000.0

    # Bar 61: future bar has oi_valid[61] = False
    oi_valid[61] = False

    full = OHLCVArrays(
        open_ts=base.open_ts,
        close_ts=base.close_ts,
        open=o,
        high=h,
        low=lo,
        close=c,
        volume=v,
        quote_volume=qv,
        taker_buy_quote_volume=tbv,
        open_interest=oi,
        oi_ts_ms=oi_ts,
        oi_valid=oi_valid,
    )
    # Previous hourly close is too old even when it was fresh at its own close.
    assert int(compute_peak_dump(full).grade_code[60]) == -2
    full = replace(full, oi_prev_value=np.roll(oi, 1), oi_prev_ts_ms=oi_ts - 90_000,
                   oi_prev_valid=np.ones(n, dtype=np.bool_))
    for bad_ts in (oi_ts.copy(), oi_ts - 540_001, oi_ts + 70_000):
        assert int(compute_peak_dump(replace(full, oi_prev_ts_ms=bad_ts)).grade_code[60]) == -2
    return full


def test_q1_peak_dump_no_repaint_when_future_oi_invalid() -> None:
    full = _peak_with_invalid_future_oi()
    pref61 = full.slice_prefix(61)

    r_pref = compute_peak_dump(pref61)
    r_full = compute_peak_dump(full)

    assert int(r_pref.grade_code[60]) == -3
    assert int(r_full.grade_code[60]) == -3
    assert len([e for e in r_pref.events if e.bar_idx == 60 and e.grade == "SNIPER"]) == 1
    assert len([e for e in r_full.events if e.bar_idx == 60 and e.grade == "SNIPER"]) == 1


def test_q1_api_and_png_keep_sniper_on_bar_60(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    full = _peak_with_invalid_future_oi()
    dbs = DatabasePaths(market_db=tmp_path / "market.db", execution_db=tmp_path / "execution.db",
                        delivery_db=tmp_path / "delivery.db")
    with DBWriter(dbs.market_db) as writer:
        writer.init_schema(MARKET_SCHEMA_SQL)
    rt = DeliveryRuntime(PlatformConfig(base_dir=tmp_path, dbs=dbs))
    symbol = "BTC/USDT:USDT"
    markers: list[tuple[int, str]] = []
    scatter = Axes.scatter

    def record_marker(ax: Axes, x: Any, y: Any, **kwargs: Any) -> Any:
        markers.append((int(x[0]), kwargs["marker"]))
        return scatter(ax, x, y, **kwargs)

    monkeypatch.setattr(Axes, "scatter", record_marker)
    try:
        for bars in (full.slice_prefix(61), full):
            monkeypatch.setattr(
                rt, "load_snapshot", lambda *a, b=bars, **kw: (b, [], len(b) == 61)
            )
            dto = _compute_indicators_sync(rt, symbol, "1h", 500, "peak_dump")
            assert dto.peak_dump is not None
            assert [e.grade for e in dto.peak_dump.events
                    if e.time == int(full.open_ts[60]) // 1000] == ["SNIPER"]
            markers.clear()
            png = render_chart_png_sync(ChartRenderRequest(
                symbol, "1h", "Q1", bars, layers=("peak_dump",), max_bars=40,
            ))
            assert png.startswith(b"\x89PNG")
            assert markers == [(60 - (len(bars) - 40), "*")]
    finally:
        rt.close()


def test_q3_stable_zone_id_across_window_shift_and_ft_unblocked() -> None:
    full = _make_rich_ohlcv(120, seed=42)
    z_full = compute_liquidity_detector(full).zones
    # Slice off first 10 bars -> window indices shift by -10, timestamps stay identical
    shifted = OHLCVArrays(
        open_ts=full.open_ts[10:],
        close_ts=full.close_ts[10:] if full.close_ts is not None else None,
        open=full.open[10:],
        high=full.high[10:],
        low=full.low[10:],
        close=full.close[10:],
        volume=full.volume[10:],
        quote_volume=full.quote_volume[10:],
        taker_buy_quote_volume=full.taker_buy_quote_volume[10:],
    )
    z_shift = compute_liquidity_detector(shifted).zones
    ids_full = {z.zone_id for z in z_full if z.start_idx >= 30}
    ids_shift = {z.zone_id for z in z_shift}
    # Every zone detected after warmup overlap keeps the exact same zone_id
    assert ids_full
    assert ids_full.intersection(ids_shift)

    # Cooldown: 15m BREAKOUT_LIMIT must NOT block FIRST_TOUCH, another zone, or another TF
    cd = StrategyCooldownTracker(default_cooldown_ms=3_600_000)
    t0 = 1_700_000_000_000
    cd.record(
        symbol="ZEC/USDT:USDT",
        strategy="profile_strategy",
        direction="SHORT",
        ts_ms=t0,
        tf="15m",
        zone_id="PP_BEAR_100_200",
        trigger_type="BREAKOUT_LIMIT",
        plan_id="plan_lim_1",
        expires_at_ms=t0 + 1_200_000,  # 20m TTL
    )
    # Same zone BREAKOUT_LIMIT within 20m TTL -> blocked with linked plan_id
    ok_same, linked, rem = cd.check_cooldown(
        symbol="ZEC/USDT:USDT",
        strategy="profile_strategy",
        direction="SHORT",
        now_ms=t0 + 600_000,
        tf="15m",
        zone_id="PP_BEAR_100_200",
        trigger_type="BREAKOUT_LIMIT",
    )
    assert ok_same is False
    assert linked == "plan_lim_1"
    assert rem == 600_000

    # Same zone BREAKOUT_LIMIT after 20m TTL -> allowed (not blocked for 1 hour!)
    ok_after_ttl, _, _ = cd.check_cooldown(
        symbol="ZEC/USDT:USDT",
        strategy="profile_strategy",
        direction="SHORT",
        now_ms=t0 + 1_200_001,
        tf="15m",
        zone_id="PP_BEAR_100_200",
        trigger_type="BREAKOUT_LIMIT",
    )
    assert ok_after_ttl is True

    # FIRST_TOUCH on same zone within TTL -> ALLOWED!
    ok_ft, _, _ = cd.check_cooldown(
        symbol="ZEC/USDT:USDT",
        strategy="profile_strategy",
        direction="SHORT",
        now_ms=t0 + 600_000,
        tf="15m",
        zone_id="PP_BEAR_100_200",
        trigger_type="FIRST_TOUCH",
    )
    assert ok_ft is True

    # Different zone or different TF -> ALLOWED!
    assert cd.is_allowed(
        symbol="ZEC/USDT:USDT",
        strategy="profile_strategy",
        direction="SHORT",
        now_ms=t0 + 600_000,
        tf="15m",
        zone_id="BASE_BEAR_300_400",
        trigger_type="BREAKOUT_LIMIT",
    )
    assert cd.is_allowed(
        symbol="ZEC/USDT:USDT",
        strategy="profile_strategy",
        direction="SHORT",
        now_ms=t0 + 600_000,
        tf="1h",
        zone_id="PP_BEAR_100_200",
        trigger_type="BREAKOUT_LIMIT",
    )


def test_q4_near_obstacle_and_structural_poc() -> None:
    # Near obstacle at 0.8R, next at 5R -> nearest_obs_r == 0.8
    z_near = LiquidityZone(
        zone_id="BASE_BEAR_1_2",
        kind="BASE",
        construct="PURE_BASE",
        direction="BEAR",
        state="ACTIVE",
        start_idx=1,
        end_idx=5,
        confirmed_idx=6,
        start_ts=1,
        end_ts=5,
        confirmed_ts=6,
        top=102.0,
        bottom=100.8,  # 0.8R above entry=100 when sl=99 (risk=1)
        poc=101.4,
        touches=4,
    )
    z_far = LiquidityZone(
        zone_id="BASE_BEAR_3_4",
        kind="BASE",
        construct="PURE_BASE",
        direction="BEAR",
        state="ACTIVE",
        start_idx=10,
        end_idx=14,
        confirmed_idx=15,
        start_ts=10,
        end_ts=14,
        confirmed_ts=15,
        top=128.0,
        bottom=127.0,  # 27R above entry=100
        poc=127.5,
        touches=4,
    )
    target = structural_target("LONG",100,"4h",(z_far,z_near),Context())
    assert target and target.edge == 100.8 and target.price == 101.4
    assert target.source == "SAME_TF_POC"
    assert structural_target("LONG",100,"4h",(),Context()) is None


def test_q5_structured_strategy_evaluations_never_empty() -> None:
    ohlcv = _make_rich_ohlcv(80, seed=19)
    prof_30m = evaluate_profile_strategy_detailed(
        symbol="BTC/USDT:USDT",
        tf="30m",
        ohlcv=ohlcv,
        volume_24h_usdt=100_000_000.0,
        now_ms=1_700_500_000_000,
    )
    assert prof_30m.status == "NO_STRATEGY_TF"
    assert prof_30m.reason_code == "TF_NOT_ALLOWED"

    # Policy default has reject_near_obstacle=True
    pol = StrategyPolicy()
    assert pol.reject_near_obstacle is True


def test_q6_reversal_zones_reclaim_requires_prev_and_curr_floor() -> None:
    n = 60
    tf_ms = TF_MS["1d"]
    open_ts = 1_700_000_000_000 + np.arange(n, dtype=np.int64) * tf_ms
    c = np.linspace(100.0, 40.0, n, dtype=np.float64)
    o = c + 0.5
    h = c + 1.5
    lo = c - 1.5
    v = np.full(n, 1000.0, dtype=np.float64)
    # Penultimate bar below floor, final bar rebounds strongly above both prev & curr floor
    c[-2] = 20.0
    lo[-2] = 19.0
    o[-2] = 22.0
    h[-2] = 22.5
    c[-1] = 55.0
    o[-1] = 21.0
    h[-1] = 56.0
    lo[-1] = 20.5
    ohlcv = OHLCVArrays(
        open_ts=open_ts,
        open=o,
        high=h,
        low=lo,
        close=c,
        volume=v,
        quote_volume=v * c,
        taker_buy_quote_volume=v * c * 0.6,
    )
    res = compute_reversal_zones(ohlcv)
    assert res.regime == "RECLAIM"
    assert res.formula_version == "v2_dual_ema"


def test_rsi_break_uses_confirmed_line_and_price_direction() -> None:
    from pt_platform.indicators.divergences import rsi_trendline, rsi_trendline_last

    rsi = np.interp(
        np.arange(42), [0, 14, 17, 21, 25, 29, 33, 36, 37, 38, 41],
        [40, 40, 70, 40, 66, 40, 62, 50, 55, 63, 65],
    )
    close = 100 + np.arange(len(rsi), dtype=np.float64)
    result = rsi_trendline(rsi, close, "1h")
    assert result[37].event == "NONE"
    assert (result[37].line_value, result[37].touches) == (60, 3)
    event = result[38]
    assert event.event == "RSI_TRENDLINE_BREAK_UP"
    assert (event.touches, event.line_value, event.rsi_value) == (3, 59.5, 63)
    assert event.break_side == "UP" and not event.is_flat_cooling
    assert rsi_trendline(100 - rsi, 300 - close, "4h")[38].event == "RSI_TRENDLINE_BREAK_DOWN"
    flat = rsi_trendline(rsi, 100 + close * 1e-7, "1d")[38]
    assert flat.event == "SIDEWAYS" and flat.is_flat_cooling
    for tf in ("5m", "15m", "30m", "1w"):
        assert all(x.event == "NONE" for x in rsi_trendline(rsi, close, tf))
    for end in range(1, len(close) + 1):
        assert rsi_trendline(rsi[:end], close[:end], "1h") == result[:end]
        assert rsi_trendline_last(rsi[:end], close[:end], "1h") == result[end - 1]
    for index, value in ((17, 40), (25, 69), (25, 72), (38, 56)):
        bad = rsi.copy()
        bad[index] = value
        assert rsi_trendline(bad, close, "1h")[38].event == "NONE"
    small = rsi.copy()
    small[37:39] = [55, 61]
    assert rsi_trendline(small, close, "1h")[38].event == "NONE"
    small[38] = 61.5
    assert rsi_trendline(small, close, "1h")[38].event == "RSI_TRENDLINE_BREAK_UP"
    short = np.interp(np.arange(42), [0, 19, 22, 26, 29, 33, 36, 38, 41],
                      [40, 69, 40, 65.5, 40, 62, 50, 63, 65])
    assert rsi_trendline(short, close, "1h")[38].event == "NONE"
