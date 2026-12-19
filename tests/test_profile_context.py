"""Closed-bar profile context and higher timeframe boundaries."""

from pathlib import Path

import numpy as np

from pt_platform.core.types import TF_MS
from pt_platform.indicators.divergences import compute_divergences
from pt_platform.indicators.profile_context import closed_weeks, course_factors, successive_lows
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
        window = bars.close[t - 19:t + 1]
        np.testing.assert_allclose(full.width[t], 4 * np.std(window) / window.mean())
        rank = np.count_nonzero(full.width[t - 99:t + 1] <= full.width[t])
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
    assert successive_lows(np.array([10.0, 9.0, 8.0, 7.0]))
    assert not successive_lows(np.array([5.0, 9.0, 8.0, 7.0]))


def test_wld_like_short_blocked_by_each_independent_factor() -> None:
    from dataclasses import replace

    from pt_platform.indicators.divergences import DivergenceSignal
    from pt_platform.strategies.higher_timeframes import Context, Frame, frame
    from pt_platform.strategies.profile_strategy import _trend_block

    bars = _make_rich_ohlcv(50)
    bars.close[-3:] = [115, 122, 135]
    bars.high[-3:] = [117, 124, 137]
    impulse = frame("WLD/USDT:USDT", "1h", bars)
    assert impulse.trend == 1
    div = replace(compute_divergences(bars), signals=())
    assert _trend_block("SHORT", "15m", Context(), div, bars) is None
    block = _trend_block("SHORT", "15m", Context((impulse,)), div, bars)
    assert block and block[0] == "HTF_COUNTER_IMPULSE"
    signal = DivergenceSignal("HIDDEN_BULL", "CVD", 10, 45, 48, 10, 45, 48, 90, 99, 120, 80, 65)
    block = _trend_block(
        "SHORT", "15m", Context(), replace(div, signals=(signal,)), bars
    )
    assert block and block[0] == "HIDDEN_DIVERGENCE"
    macro = Context((replace(impulse, tf="1d"), replace(impulse, tf="1w")))
    assert _trend_block("SHORT", "15m", macro, div, bars) is None
    daily = Context((Frame("1d", 1, 0, new_lows=True),))
    block = _trend_block("LONG", "4h", daily, div, bars)
    assert block and block[0] == "ATL_FALLING_KNIFE"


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
        assert all(f.close_ms <= end and f.trend == 0 for f in result.frames)
        assert cache.load("X", "15m", end + TF_MS["1h"]).frames[-1].trend == 1
        assert cache.load("X", "15m", end) == result
