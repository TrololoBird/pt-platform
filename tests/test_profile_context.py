"""Closed-bar profile context and higher timeframe boundaries."""

from pathlib import Path

import numpy as np

from pt_platform.core.types import TF_MS
from pt_platform.indicators.divergences import compute_divergences
from pt_platform.indicators.profile_context import closed_weeks, course_factors
from tests.test_indicators_v2 import _make_rich_ohlcv


def test_factors_and_macd_are_prefix_invariant() -> None:
    bars = _make_rich_ohlcv(500, seed=42)
    full = course_factors(bars.close)
    signals = compute_divergences(bars).signals
    assert any(s.metric == "MACD" for s in signals)
    for end in (1, 19, 20, 60, 120, 199, 200, 310, 453):
        prefix = course_factors(bars.close[:end])
        for x, y in zip(prefix, full, strict=True):
            np.testing.assert_equal(x[-1], y[end - 1])
        assert compute_divergences(bars.slice_prefix(end)).signals == tuple(
            s for s in signals if s.confirmed_idx < end
        )
    assert np.isnan(full.ma200[198]) and np.isfinite(full.ema200[199])
    assert np.isnan(full.width_percentile[:118]).all() and not full.squeeze[:118].any()
    for t in (118, 152, 399):
        window = bars.close[t - 19 : t + 1]
        np.testing.assert_allclose(full.width[t], 4 * np.std(window) / window.mean())
        rank = np.count_nonzero(full.width[t - 99 : t + 1] <= full.width[t])
        assert full.width_percentile[t] == rank
        assert full.squeeze[t] == (rank <= 20)
    assert course_factors(np.r_[np.arange(100.0, 230), np.full(24, 230.0)]).squeeze[-1]


def test_ma_confluence_requires_warmup_and_at_most_half_atr() -> None:
    from pt_platform.indicators.profile_context import ma_confluence

    factors = course_factors(np.full(200, 100.0))
    assert ma_confluence(factors, 198, 100, 101, None, 2) == ()
    assert ma_confluence(factors, 199, 101, 102, None, 2) == ("MA200", "EMA200")
    assert ma_confluence(factors, 199, 103, 104, 99, 2) == ("MA200", "EMA200")
    assert ma_confluence(factors, 199, 103, 104, 98.99, 2) == ()


def test_week_requires_seven_contiguous_closed_utc_days() -> None:
    bars = _make_rich_ohlcv(21)
    day = TF_MS["1d"]
    bars.open_ts[:] = (4 + np.arange(21)) * day
    assert bars.close_ts is not None
    bars.close_ts[:] = bars.open_ts + day - 1
    assert not len(closed_weeks(bars.slice_prefix(6)))
    weeks = closed_weeks(bars.slice_prefix(20))
    assert len(weeks) == 2 and weeks.high[0] == max(bars.high[:7])
    assert weeks.close[1] == bars.close[13] and weeks.volume[0] == sum(bars.volume[:7])
    bars.open_ts[8] += day
    assert len(closed_weeks(bars)) == 2


def test_outer_stops_and_range_middle() -> None:
    from dataclasses import replace

    from pt_platform.indicators.liquidity_detector import LiquidityZone
    from pt_platform.strategies.profile_strategy import (
        evaluate_profile_strategy_detailed,
        structural_stop,
    )
    from tests.test_strategies_v2 import _context, _make_base_breakout_and_retest

    zone = LiquidityZone(
        "x",
        "BASE",
        "BASE_IN_BASE",
        "BULL",
        "ACTIVE",
        1,
        5,
        6,
        1,
        5,
        6,
        101,
        99,
        100,
        5,
        structure_low=96,
        structure_high=104,
    )
    assert structural_stop(zone) == 94.8
    assert structural_stop(replace(zone, direction="BEAR")) == 105.2
    bars = _make_base_breakout_and_retest().slice_prefix(30)
    result = evaluate_profile_strategy_detailed(
        symbol="X", tf="15m", ohlcv=bars, volume_24h_usdt=1e8, now_ms=1, context=_context()
    )
    assert result.plan is None and result.reason_code == "RANGE_MIDDLE"


def test_context_rejects_future_or_missing_higher_bars(tmp_path: Path) -> None:
    from pt_platform.core.types import Candle, Timeframe
    from pt_platform.storage.db import DBWriter
    from pt_platform.storage.market_store import write_candles
    from pt_platform.storage.schemas import MARKET_SCHEMA_SQL
    from pt_platform.strategies.higher_timeframes import HigherTimeframes

    end = 70 * TF_MS["1d"] - 1
    with DBWriter(tmp_path / "market.db") as writer:
        writer.init_schema(MARKET_SCHEMA_SQL)
        cache = HigherTimeframes(writer)
        assert cache.load("X", "15m", end).missing == ("1d", "4h", "1h")
        frames: tuple[Timeframe, ...] = ("1d", "4h", "1h")
        for tf in frames:
            step = TF_MS[tf]
            for i in range(50, -1, -1):
                start = end + 1 - step * i
                high = 200 if i == 0 else 101
                write_candles(
                    writer,
                    [Candle("X", tf, start, start + step - 1, 100, high, 99, high, 1, 100, 50, 5)],
                )
        result = cache.load("X", "15m", end)
        assert not result.missing
        assert [f.tf for f in result.frames] == ["1w", "1d", "4h", "1h"]
        assert all(f.close_ms <= end for f in result.frames)
        assert cache.load("X", "15m", end + TF_MS["1h"]).frames[-1].close_ms == end + TF_MS["1h"]
        assert cache.load("X", "15m", end) == result


def test_trace_facts_use_instrument_precision_and_correct_russian() -> None:
    from pt_platform.delivery.decision_trace import _parse_facts
    from pt_platform.strategies.common import zone_count

    assert [zone_count(i) for i in (1, 2, 5, 11, 21)] == [
        "1 нерасторгованная",
        "2 нерасторгованные",
        "5 нерасторгованных",
        "11 нерасторгованных",
        "21 нерасторгованная",
    ]
    archived = _parse_facts('[{"module":"Liquidity","detail":"1 нерасторгованных"}]', 4)
    assert archived[0].detail == "1 нерасторгованная"
    facts = _parse_facts(
        '[{"module":"BB(20,2)","detail":"0.3182237 – 0.4332663"},'
        '{"module":"MA / EMA 200","detail":"0.368891 / 0.3923987"}]',
        4,
    )
    assert [f.detail for f in facts] == ["0.3182 – 0.4333", "0.3689 / 0.3924"]


def test_macd_zero_cross_uses_segment_scale_and_15m_rsi_trendline_enabled() -> None:
    from pt_platform.indicators.divergences import (
        _check_osc_and_emit,
        rsi_trendline,
        rsi_trendline_last,
    )

    # Zero-cross from +0.0001 to -0.0001 inside a 0.5-scale swing must stay small, not 100.0.
    osc = [-0.1] * 30
    osc[10] = 0.0001
    osc[15] = -0.5
    osc[22] = -0.0001
    sig = _check_osc_and_emit(
        metric="MACD",
        p_val1=100.0,
        p_val2=100.5,
        price_pct=0.005,
        osc_list=osc,
        open_ts=list(range(30)),
        p1=10,
        p2=22,
        confirm_t=25,
        is_high=True,
        min_osc_diff=0.0,
    )
    assert sig is None

    # Symmetrical cross (+0.5 -> -0.5) must bound osc_pct <= 1.0 (strength <= 50 + price_pct*100).
    osc2 = [-0.5] * 30
    osc2[10] = 0.5
    osc2[15] = -0.5
    osc2[22] = -0.5
    sig2 = _check_osc_and_emit(
        metric="MACD",
        p_val1=100.0,
        p_val2=100.5,
        price_pct=0.005,
        osc_list=osc2,
        open_ts=list(range(30)),
        p1=10,
        p2=22,
        confirm_t=25,
        is_high=True,
        min_osc_diff=0.0,
    )
    assert sig2 is not None and sig2.strength == 50.5

    # 15m RSI trendline is enabled alongside 1h/4h/1d, while 5m/30m/1w remain NONE.
    rsi = np.interp(
        np.arange(42),
        [0, 14, 17, 21, 25, 29, 33, 36, 37, 38, 41],
        [40, 40, 70, 40, 66, 40, 62, 50, 55, 63, 65],
    )
    close = 100 + np.arange(len(rsi), dtype=np.float64)
    res_15m = rsi_trendline(rsi, close, "15m")
    assert res_15m[38].event == "RSI_TRENDLINE_BREAK_UP"
    assert rsi_trendline_last(rsi[:39], close[:39], "15m") == res_15m[38]
    for inactive_tf in ("5m", "30m", "1w"):
        assert all(ev.event == "NONE" for ev in rsi_trendline(rsi, close, inactive_tf))
