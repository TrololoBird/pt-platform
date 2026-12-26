from dataclasses import replace
from pathlib import Path

import numpy as np
import pytest

from pt_platform.core.types import TF_MS, Candle, MarketSnapshot
from pt_platform.indicators.common import (
    OHLCVArrays,
    atr_wilder,
    cumulative_delta,
    ema,
    rolling_mean,
    rsi_wilder,
)
from pt_platform.indicators.swing_breaks import confirmed_breaks
from pt_platform.storage.db import DBWriter, ReadOnlyPool
from pt_platform.storage.market_store import load_market_snapshot, write_candles
from pt_platform.storage.schemas import MARKET_SCHEMA_SQL
from pt_platform.strategies.common import round_tick, stop_too_few_ticks
from pt_platform.strategies.higher_timeframes import (
    HigherTimeframes,
    HTFContextCache,
    cached_summary,
    frame,
)
from tests.test_structures import BASE, BREAK, Bar, bars


def test_rsi_scale_invariant() -> None:
    x = np.array([1.0, 1.001, 1.0005, 1.0012, 1.0007, 1.002])
    np.testing.assert_allclose(rsi_wilder(x), rsi_wilder(x * 1e-10), rtol=1e-10)


def test_invalid_indicator_windows() -> None:
    x = np.array([1.0])
    with pytest.raises(ValueError):
        ema(x, 0)
    with pytest.raises(ValueError):
        rolling_mean(x, -1)
    with pytest.raises(ValueError):
        atr_wilder(x, x, x, 0)


def test_delta_clips_inconsistent_buy_volume_and_nan() -> None:
    qv = np.array([10.0, 10.0, np.nan, 5.0])
    buy = np.array([20.0, -1.0, 5.0, np.nan])
    np.testing.assert_equal(cumulative_delta(qv, buy), [10.0, 0.0, 0.0, -5.0])


def test_round_tick_direction_and_minimum() -> None:
    assert round_tick(1.235, 0.01) == 1.24
    assert round_tick(1.235, 0.01, mode="floor") == 1.23
    assert round_tick(1.235, 0.01, mode="ceil") == 1.24
    assert round_tick(0.001, 0.01) == 0.01
    with pytest.raises(ValueError):
        round_tick(float("nan"), 0.01)
    with pytest.raises(ValueError):
        round_tick(1.0, float("inf"))
    assert stop_too_few_ticks(float("nan"), 0.01)
    assert stop_too_few_ticks(0.0, 0.0)


@pytest.mark.parametrize("mirror", [False, True])
def test_protected_break_wins_simultaneous_early_break(mirror: bool) -> None:
    seq: list[Bar] = [(100, 101, 99, 100.5)] * 34
    seq[3] = (96, 100, 90, 94)
    seq[7] = (102, 105, 100, 104)
    seq[11] = (97, 100, 92, 94)
    seq[15] = (102, 108, 100, 104)
    seq[19] = (99, 100, 96, 98)
    seq[23] = (101, 106, 100, 102)
    seq[27:29] = [(91, 91.5, 90, 90.5), (90.5, 91, 89, 90)]
    if mirror:
        seq = [(200 - o, 200 - low, 200 - h, 200 - c) for o, h, low, c in seq]
    events = list(confirmed_breaks(bars(seq)))
    assert [(t, e.early) for t, e in events] == [(28, False)]


def test_htf_cache_hit_preserves_next_prefix_and_accepts_one_bar_lag(tmp_path: Path) -> None:
    step = TF_MS["1h"]
    values = [*BASE, BREAK]
    candles = [
        Candle("X", "1h", i * step, (i + 1) * step - 1, o, h, low, c, 1.0, 100.0, 50.0, 5)
        for i, (o, h, low, c) in enumerate(values)
    ]
    end = len(candles) * step - 1
    with DBWriter(tmp_path / "market.db") as db:
        db.init_schema(MARKET_SCHEMA_SQL)
        write_candles(db, candles)
        htf = HigherTimeframes(db)
        snap = load_market_snapshot(db, "X", "1h")
        assert snap is not None
        data = OHLCVArrays.from_snapshot(snap)
        result = htf.native_liquidity("X", "1h", data)
        assert result.zones
        htf.prepare_next("X", "1h")
        prefix = htf._prefix["X", "1h"]
        assert htf.native_liquidity("X", "1h", data) is result
        assert htf._prefix["X", "1h"] is prefix
        assert htf.intermediate("X", "5m", end) == ()
        assert htf.intermediate("X", "4h", end + step) == result.zones
        assert htf.intermediate("X", "4h", end + 2 * step) == ()
        # A genuinely new, valid closed snapshot must consume the exact prepared prefix.
        write_candles(
            db, [Candle("X", "1h", end + 1, end + step, 103, 104, 102, 103, 1, 100, 50, 5)]
        )
        new = load_market_snapshot(db, "X", "1h")
        assert new is not None
        incomplete = replace(OHLCVArrays.from_snapshot(new), close_ts=new.close_ts - 1)
        htf.native_liquidity("X", "1h", incomplete)
        assert htf._prefix["X", "1h"] is prefix
        htf.load("X", "15m", end + step)
        assert ("X", "1h") not in htf._prefix


def test_empty_htf_frame_rejected() -> None:
    empty = bars(BASE).slice_prefix(0)
    with pytest.raises(ValueError):
        frame("X", "1h", empty)
    with pytest.raises(ValueError):
        HTFContextCache().compute("X", "1h", empty)


def test_corrupt_cached_summary_is_reported_missing(tmp_path: Path) -> None:
    with DBWriter(tmp_path / "market.db") as db:
        db.init_schema(MARKET_SCHEMA_SQL)
        db.execute("INSERT INTO htf_cache VALUES ('X','1h',999,'{broken')")
        db.execute("INSERT INTO htf_cache VALUES ('X','4h',999,'{}')")
        with ReadOnlyPool(db.path, pool_size=1) as pool:
            result = cached_summary(pool, "X", "15m", 999, 100.0)
            assert result["map"] == {}
            assert result["missing"] == ["1d", "4h", "1h"]


def test_oi_predecessors_absent_without_current_valid_oi() -> None:
    data = np.arange(1, 4, dtype=np.float64)
    times = np.arange(3, dtype=np.int64) * 60000
    snap = MarketSnapshot(
        symbol="X",
        tf="1m",
        open_ts=times,
        close_ts=times + 59999,
        open=data,
        high=data + 1,
        low=data - 0.5,
        close=data,
        volume=data,
        quote_volume=data * 100,
        taker_buy_quote_volume=data * 50,
        oi_value=np.full(3, np.nan),
        oi_ts_ms=np.zeros(3, dtype=np.int64),
        oi_valid=np.zeros(3, dtype=np.bool_),
        oi_prev_value=data,
        oi_prev_ts_ms=times,
        oi_prev_valid=np.ones(3, dtype=np.bool_),
    )
    converted = OHLCVArrays.from_snapshot(snap)
    assert converted.open_interest is None
    assert converted.oi_prev_value is None
    assert converted.oi_prev_ts_ms is None
    assert converted.oi_prev_valid is None
    current = OHLCVArrays.from_snapshot(
        replace(snap, oi_value=data, oi_valid=np.ones(3, dtype=np.bool_))
    )
    assert current.oi_prev_value is data


def test_facts_handle_empty_and_nonfinite_values() -> None:
    from pt_platform.indicators.disbalance_zones import compute_disbalance_zones
    from pt_platform.indicators.divergences import compute_divergences
    from pt_platform.indicators.liq_heatmap import compute_liq_heatmap
    from pt_platform.indicators.liquidity_detector import compute_liquidity_detector
    from pt_platform.indicators.neon_channel import compute_neon_channel
    from pt_platform.indicators.peak_dump import compute_peak_dump
    from pt_platform.strategies.common import build_indicator_facts_and_metrics

    data = bars(BASE * 10)
    liq = compute_liquidity_detector(data)
    hm = compute_liq_heatmap(data)
    neon = compute_neon_channel(data)
    disb = compute_disbalance_zones(data)
    div = compute_divergences(data)
    pd_res = compute_peak_dump(data)
    disb.score[-1] = np.nan
    div.rsi[-1] = np.inf
    facts, metrics = build_indicator_facts_and_metrics(
        ohlcv=data,
        liq=liq,
        hm=hm,
        neon=neon,
        disb=disb,
        div=div,
        pd_res=pd_res,
        oi_valid_last=False,
        tf="1h",
    )
    assert "nan" not in str(facts).lower() and "inf" not in str(facts).lower()
    assert metrics["disbalance"] is None and metrics["rsi"] is None
    assert metrics["rsi_trendline"]["rsi_value"] is None
    assert build_indicator_facts_and_metrics(
        ohlcv=data.slice_prefix(0),
        liq=liq,
        hm=hm,
        neon=neon,
        disb=disb,
        div=div,
        pd_res=pd_res,
        oi_valid_last=False,
        tf="1h",
    ) == ([], {})


def test_htf_cache_invalidates_after_mid_window_heal(tmp_path: Path) -> None:
    step = TF_MS["4h"]
    # 35 bars so the hole at index 5 is > 20 bars behind the latest bar (last_open_ts unchanged)
    raw = [*BASE, BREAK] + [(103.0, 104.0, 102.0, 103.0)] * 29
    candles = [
        Candle("BTC", "4h", i * step, (i + 1) * step - 1, o, h, low, c, 10.0, 100.0, 50.0, 5)
        for i, (o, h, low, c) in enumerate(raw)
    ]
    missing_bar = candles[2]
    gapped = [c for idx, c in enumerate(candles) if idx != 2]
    last_close_ms = candles[-1].close_ts

    with DBWriter(tmp_path / "market.db") as db:
        db.init_schema(MARKET_SCHEMA_SQL)
        write_candles(db, gapped)

        htf = HigherTimeframes(db)
        before = htf.load("BTC", "15m", last_close_ms)
        before_4h = next(f for f in before.frames if f.tf == "4h")

        # Heal the missing candle in the middle of the window without advancing last_open_ts
        write_candles(db, [missing_bar])
        htf.invalidate("BTC", "4h")
        after = htf.load("BTC", "15m", last_close_ms)
        after_4h = next(f for f in after.frames if f.tf == "4h")

        clean = HigherTimeframes(db).load("BTC", "15m", last_close_ms)
        clean_4h = next(f for f in clean.frames if f.tf == "4h")

        assert after_4h == clean_4h
        assert after_4h.zones != before_4h.zones

        # Also verify HTFContextCache.compute directly detects changed count on identical open_ts
        cache = HTFContextCache()
        snap_full = load_market_snapshot(
            db, "BTC", "4h", include_oi=False, include_force_orders=False
        )
        assert snap_full is not None
        full_bars = OHLCVArrays.from_snapshot(snap_full, include_oi=False)
        gapped_bars = OHLCVArrays(
            open_ts=np.delete(full_bars.open_ts, 2),
            open=np.delete(full_bars.open, 2),
            high=np.delete(full_bars.high, 2),
            low=np.delete(full_bars.low, 2),
            close=np.delete(full_bars.close, 2),
            volume=np.delete(full_bars.volume, 2),
            quote_volume=np.delete(full_bars.quote_volume, 2),
            taker_buy_quote_volume=np.delete(full_bars.taker_buy_quote_volume, 2),
            close_ts=np.delete(full_bars.close_ts, 2) if full_bars.close_ts is not None else None,
        )
        c1 = cache.compute("BTC", "4h", gapped_bars)
        c2 = cache.compute("BTC", "4h", full_bars)
        assert c2.native == clean_4h and c2.native.zones != c1.native.zones
        corrected = replace(full_bars, low=full_bars.low.copy())
        corrected.low[-1] = 100.
        assert cache.compute("BTC", "4h", corrected).liquidity.mitigated_signal[-1]
        assert htf.native_liquidity("BTC", "4h", corrected).mitigated_signal[-1]
