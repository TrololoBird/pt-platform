"""Track 1 Red-Team regression tests: tracker handover, obstacles, traps, cache, and live WS."""

from __future__ import annotations

import asyncio
import logging
import sqlite3
from dataclasses import replace
from pathlib import Path

import aiohttp
import numpy as np
import pytest
import uvicorn

from pt_platform.collector.signal_tracker import track_signals
from pt_platform.config import DatabasePaths, PlatformConfig
from pt_platform.core.json_codec import loads
from pt_platform.core.types import TF_MS, Candle, Timeframe
from pt_platform.delivery.runtime import DeliveryRuntime
from pt_platform.delivery.web_api import create_app
from pt_platform.indicators.common import OHLCVArrays
from pt_platform.indicators.liquidity_detector import LiquidityZone, compute_liquidity_detector
from pt_platform.indicators.profile_context import course_factors
from pt_platform.storage.db import DBWriter
from pt_platform.storage.market_store import (
    prune_candles_for_tf,
    seed_signal_outcomes,
    write_candles,
)
from pt_platform.storage.outcome_context import _reconstruct_excursions
from pt_platform.storage.schemas import MARKET_SCHEMA_SQL
from pt_platform.strategies.common import StrategyPolicy
from pt_platform.strategies.higher_timeframes import Context, Frame, frame
from pt_platform.strategies.profile_strategy import (
    _local_obstacles,
    evaluate_profile_strategy_detailed,
    structural_stop,
)
from tests.test_delivery_api import _free_port, _seed_market_db
from tests.test_strategies import _context, _make_base_breakout_and_retest
from tests.test_structures import BASE, BREAK, Bar, bars

M5 = TF_MS["5m"]
H1 = TF_MS["1h"]


def _plan(
    db: DBWriter, pid: str, tf: str = "1h", created_ms: int = H1 - 1, meta_json: str = "{}"
) -> None:
    db.execute(
        """INSERT INTO trade_plans VALUES
           (?, ?, ?, 'profile_strategy', 0, 'LONG', 'POST_ONLY',
            100.0, 98.0, 110.0, ?, 0, 1.0, 'reason', ?)""",
        (pid, pid, tf, created_ms, meta_json),
    )
    with db.transaction() as conn:
        seed_signal_outcomes(conn, created_ms, pid)


def _bar(
    symbol: str,
    start: int,
    low: float,
    high: float,
    close: float,
    tf: Timeframe = "5m",
    opening: float | None = None,
) -> Candle:
    op = close if opening is None else opening
    return Candle(
        symbol, tf, start, start + TF_MS[tf] - 1, op, high, low, close, 1.0, 1.0, 1.0, 1, True
    )


def test_prune_5m_aligns_to_utc_day_preventing_unaligned_handover(tmp_path: Path) -> None:
    day_ms = TF_MS["1d"]
    base_day = 1_700_006_400_000  # Exact 00:00 UTC boundary
    assert base_day % day_ms == 0
    with DBWriter(tmp_path / "market.db") as db:
        db.init_schema(MARKET_SCHEMA_SQL)
        # Write 2 days + 7 hours (660 5m bars) so unaligned limit=576 would land at 07:00 UTC
        bars_5m = [
            _bar("P1", base_day + i * M5, 101.5, 103.0, 102.0, tf="5m") for i in range(660)
        ]
        # Native 1h bar at [base_day, base_day + H1) hits Entry (100) and SL (98)
        write_candles(db, [_bar("P1", base_day, 95.0, 103.0, 101.0, tf="1h"), *bars_5m])
        prune_candles_for_tf(db, "5m", 576)
        min_row = db.fetchone("SELECT MIN(open_ts), COUNT(*) FROM candles WHERE tf='5m'")
        assert min_row is not None
        min_5m, count_5m = int(min_row[0]), int(min_row[1])
        assert min_5m % day_ms == 0
        assert count_5m >= 576
        # Verify 1d plan handover across the aligned boundary does not skip the native bar
        _plan(db, "P1", tf="1d", created_ms=base_day - 1)
        write_candles(db, [_bar("P1", base_day - day_ms, 95.0, 103.0, 101.0, tf="1d")])
        # Replace created_at_ms so native 1d bar before min_5m is consumed cleanly
        old_ms = base_day - day_ms - 1
        db.execute("UPDATE trade_plans SET created_at_ms=? WHERE plan_id='P1'", (old_ms,))
        db.execute("UPDATE signal_outcomes SET created_at_ms=? WHERE plan_id='P1'", (old_ms,))
        track_signals(db, StrategyPolicy(), now_ms=base_day + 660 * M5, catch_up=True)
        row = db.fetchone("SELECT status, resolution_tf FROM signal_outcomes WHERE plan_id='P1'")
        assert row is not None
        assert row["status"] == "HIT_SL"
        assert row["resolution_tf"] == "1d"
        # Also verify excursion reconstruction across the aligned native->5m boundary
        _plan(db, "P_EXC", tf="1h", created_ms=base_day - day_ms - 1)
        write_candles(
            db,
            [
                _bar("P_EXC", base_day - 2 * H1, 99.0, 104.0, 101.0, tf="1h"),
                _bar("P_EXC", base_day - H1, 97.0, 106.0, 102.0, tf="1h"),
                _bar("P_EXC", base_day, 99.0, 108.0, 103.0, tf="5m"),
            ],
        )
        with db.transaction() as conn:
            rebuilt = _reconstruct_excursions(
                conn,
                symbol="P_EXC",
                tf="1h",
                direction="LONG",
                entry=100.0,
                sl=98.0,
                start=base_day - 2 * H1,
                fill=base_day - H1 - 1,
                end=base_day + M5 - 1,
                resolution="1h",
            )
        assert rebuilt == pytest.approx((4.0, 1.5))


def test_signal_tracker_missing_last_5m_bar_does_not_deadlock_pending(tmp_path: Path) -> None:
    with DBWriter(tmp_path / "market.db") as db:
        db.init_schema(MARKET_SCHEMA_SQL)
        _plan(db, "DEADLOCK", tf="1h", created_ms=H1 - 1, meta_json='{"zone_id":"z1"}')
        write_candles(db, [_bar("DEADLOCK", H1, 99.5, 103.0, 102.0, tf="1h")])
        # 5m bars 0..10 stay above entry; bar 11 is missing (gap).
        bars_5m = [_bar("DEADLOCK", H1 + i * M5, 101.5, 103.0, 102.0, tf="5m") for i in range(11)]
        # Later hour 5m bars fill entry and reach TP.
        bars_5m.append(_bar("DEADLOCK", 2 * H1, 99.5, 101.0, 100.5, tf="5m"))
        bars_5m.append(_bar("DEADLOCK", 2 * H1 + M5, 100.5, 111.0, 110.5, tf="5m"))
        write_candles(db, bars_5m)
        track_signals(db, StrategyPolicy(), now_ms=3 * H1, catch_up=False)
        row = db.fetchone("SELECT status FROM signal_outcomes WHERE plan_id='DEADLOCK'")
        assert row is not None
        assert row["status"] == "HIT_TP"


def test_local_obstacles_keeps_inside_chopped_zone_and_close_at_obstacle() -> None:
    data = bars([(100.0, 101.0, 99.0, 100.0)] * 40)
    data.close[18:21] = [110.5, 111.0, 110.8]
    data.close[21:] = 100.0
    chopped_bear = LiquidityZone(
        zone_id="cb",
        kind="BASE",
        construct="PURE_BASE",
        direction="BEAR",
        state="CHOPPED",
        start_idx=5,
        end_idx=10,
        confirmed_idx=11,
        start_ts=5,
        end_ts=10,
        confirmed_ts=11,
        top=112.0,
        bottom=110.0,
        poc=111.0,
        touches=4,
        swept_idx=20,
        swept_ts=20,
    )
    obstacles = _local_obstacles(data, (chopped_bear,), None, sign=1)
    assert (110.0, "CHOPPED") in obstacles

    # Chopped opposing zone strictly ahead of close must reject via NEAR_OBSTACLE
    eval_data = _make_base_breakout_and_retest().slice_prefix(31)
    eval_data.close[25:28] = [103.5, 104.0, 103.8]
    eval_data.close[28:] = 102.0
    liq = compute_liquidity_detector(eval_data)
    entry = replace(
        liq.zones[0],
        bottom=98.8,
        top=100.5,
        poc=100.0,
        state="ACTIVE",
        direction="BULL",
        first_touch_idx=None,
        confirmed_idx=30,
        history=None,
    )
    chopped_ahead = replace(
        chopped_bear,
        zone_id="cb_ahead",
        bottom=103.0,
        top=105.0,
        poc=104.0,
        confirmed_idx=15,
        swept_idx=27,
        swept_ts=27,
    )
    assert eval_data.close_ts is not None
    ts = int(eval_data.close_ts[-1])
    target = replace(
        _context().frames[0].zones[0],
        bottom=119.0,
        top=121.0,
        poc=120.0,
        confirmed_ts=ts - H1,
    )
    result = evaluate_profile_strategy_detailed(
        symbol="X",
        tf="15m",
        ohlcv=eval_data,
        volume_24h_usdt=1e8,
        now_ms=ts,
        context=Context((Frame("1h", ts, (target,)),)),
        precomputed_liq=replace(liq, zones=(entry, chopped_ahead)),
    )
    assert result.reason_code == "NEAR_OBSTACLE"
    assert result.nearest_obstacle_price == 103.0


def test_flipped_trap_clears_opposite_parent_structure_bounds() -> None:
    parent: list[Bar] = [
        (95.0, 110.0, 90.0, 100.0),
        *[(100.0, 108.0, 92.0, 100.0)] * 4,
    ]
    base_data = bars(
        [*BASE, BREAK, *[(103.0, 104.0, 102.0, 103.0)] * 10, (103.0, 104.0, 95.0, 96.0)]
    )
    _ = parent
    liq = compute_liquidity_detector(base_data, tf="15m")
    # Inject parent bounds on an active zone prior to flip by constructing via real flip bar
    bull_in_base = replace(
        liq.zones[0],
        state="ACTIVE",
        direction="BULL",
        bottom=102.0,
        top=104.0,
        poc=103.0,
        val=102.2,
        vah=103.8,
        structure_low=90.0,
        structure_high=110.0,
        confirmed_idx=10,
        first_touch_idx=None,
        trap_idx=None,
    )
    from pt_platform.indicators.liquidity_detector import _advance

    flipped, _ = _advance(
        bull_in_base, 15, 15, 104.5, 104.6, 101.2, 101.5, [103.0] * 16, atr=1.0
    )
    assert flipped.state == "TRAP"
    assert flipped.direction == "BEAR"
    assert flipped.structure_low is None
    assert flipped.structure_high is None
    assert structural_stop(flipped) == pytest.approx(104.3)


def test_double_trap_in_new_direction_within_two_bars_of_trap() -> None:
    # BASE spans [99.0, 101.0]; upper = BASE + 8 spans [107.0, 109.0] (BEAR after downward break).
    # Impulsive drop below 99.0 flips lower BULL base to BEAR TRAP; 1 bar later a wick up into
    # [107.0, 109.0] closing back <= 99.0 triggers 1-bar DOUBLE_TRAP in the new BEAR direction.
    upper = [(o + 8, h + 8, low + 8, c + 8) for o, h, low, c in BASE]
    upper_break: Bar = (109.0, 109.5, 105.0, 105.5)
    near_flip: Bar = (102.0, 102.0, 97.5, 97.8)
    squeeze_up: Bar = (97.8, 108.0, 97.5, 98.0)
    series = bars([*upper, upper_break, *BASE, BREAK, near_flip, squeeze_up])
    result = compute_liquidity_detector(series, tf="15m")
    traps = [z for z in result.zones if z.bottom < 106.0 and z.kind != "PP"]
    assert traps
    assert traps[-1].state == "MITIGATED"
    assert traps[-1].direction == "BULL"
    assert not traps[-1].entry_fresh


def test_consumed_trap_restores_original_direction_on_mitigation() -> None:
    # Mirror of 2-bar DOUBLE_TRAP where deep zone flipped to TRAP on bar 1 and is consumed on bar 2
    from pt_platform.indicators.liquidity_detector import _squeeze_target

    near = LiquidityZone(
        zone_id="near",
        kind="BASE",
        construct="PURE_BASE",
        direction="BEAR",
        state="TRAP",
        start_idx=1,
        end_idx=5,
        confirmed_idx=6,
        start_ts=1,
        end_ts=5,
        confirmed_ts=6,
        top=106.0,
        bottom=104.0,
        poc=105.0,
        touches=4,
        trap_idx=10,
        original_direction="BULL",
        flipped_direction="BEAR",
        impulsive_break=True,
    )
    deep = replace(
        near,
        zone_id="deep",
        top=102.0,
        bottom=100.0,
        poc=101.0,
    )
    # Verify _squeeze_target returns (1, True) for returning BULL squeeze
    res = _squeeze_target(near, [near, deep], 11, 103.0, 107.0, 101.0, 106.5)
    assert res == (1, True)

    # Full run via compute_liquidity_detector: 2-bar squeeze consumes deep zone which had flipped
    upper = [(o + 4, h + 4, low + 4, c + 4) for o, h, low, c in BASE]
    bar1: Bar = (108.0, 108.2, 99.0, 99.5)  # Impulsive break through both upper & lower -> TRAPs
    bar2: Bar = (99.5, 108.5, 99.4, 108.2)  # Return close above upper -> double trap
    series = bars([*BASE, BREAK, *upper, (104.0, 108.0, 104.0, 107.0), bar1, bar2])
    liq = compute_liquidity_detector(series, tf="15m")
    deep_zone, near_zone = liq.zones[0], liq.zones[1]
    assert near_zone.state == "MITIGATED"
    assert not near_zone.entry_fresh
    assert deep_zone.state == "MITIGATED"
    assert deep_zone.direction == deep_zone.original_direction


def test_profile_strategy_nonfinite_price_and_entry_safe() -> None:
    data = _make_base_breakout_and_retest().slice_prefix(31)
    assert data.close_ts is not None
    ts = int(data.close_ts[-1])
    liq = compute_liquidity_detector(data)
    good_zone = replace(liq.zones[0], bottom=98.8, top=100.5, poc=100.0, confirmed_idx=30)
    nan_zone = replace(good_zone, zone_id="nan_z", poc=float("nan"))

    # NaN zone POC must NOT crash round_tick with ValueError
    res_nan_zone = evaluate_profile_strategy_detailed(
        symbol="X",
        tf="15m",
        ohlcv=data,
        volume_24h_usdt=1e8,
        now_ms=ts,
        context=Context(),
        precomputed_liq=replace(liq, zones=(nan_zone,)),
    )
    assert res_nan_zone.plan is None

    # NaN closing bar must return INVALID_PRICE (not ZONE_USED)
    bad_close = data.slice_prefix(31)
    bad_close.close[-1] = np.nan
    res_nan_close = evaluate_profile_strategy_detailed(
        symbol="X",
        tf="15m",
        ohlcv=bad_close,
        volume_24h_usdt=1e8,
        now_ms=ts,
        context=Context(),
        precomputed_liq=replace(liq, zones=(good_zone,)),
    )
    assert res_nan_close.reason_code == "INVALID_PRICE"
    assert res_nan_close.status == "NO_SETUP"


def test_indicator_cache_key_distinguishes_partial_pre_backfill_snapshot(tmp_path: Path) -> None:
    dbs = DatabasePaths(tmp_path / "market.db", tmp_path / "exec.db", tmp_path / "delivery.db")
    base_ts = 1_700_000_000_000 - (1_700_000_000_000 % H1)
    with DBWriter(dbs.market_db) as writer:
        writer.init_schema(MARKET_SCHEMA_SQL)
        writer.execute(
            """INSERT INTO instruments (symbol, exchange_id, base, quote, tick_size, step_size,
               min_qty, min_notional, price_precision, amount_precision, volume_24h_usdt,
               tradable_on_bingx, is_active, updated_at_ms)
               VALUES ('BTC/USDT:USDT', 'BTCUSDT', 'BTC', 'USDT', 0.1, 0.001, 0.001, 5.0,
               2, 3, 1e9, 1, 1, ?)""",
            (base_ts,),
        )
        tail_40 = [
            _bar("BTC/USDT:USDT", base_ts + i * H1, 99.0, 101.0, 100.0, tf="1h")
            for i in range(60, 100)
        ]
        write_candles(writer, tail_40)

    rt = DeliveryRuntime(PlatformConfig(base_dir=tmp_path, dbs=dbs))
    try:
        first = rt.get_or_compute_indicators("BTC/USDT:USDT", "1h", limit=500)
        assert len(first.ohlcv) == 40
        with DBWriter(dbs.market_db) as writer:
            head_60 = [
                _bar("BTC/USDT:USDT", base_ts + i * H1, 98.0, 102.0, 100.0, tf="1h")
                for i in range(60)
            ]
            write_candles(writer, head_60)
        second = rt.get_or_compute_indicators("BTC/USDT:USDT", "1h", limit=500)
        assert len(second.ohlcv) == 100
    finally:
        rt.close()


def test_ws_live_emits_first_bar_closed_after_empty_startup(tmp_path: Path) -> None:
    dbs = DatabasePaths(tmp_path / "market.db", tmp_path / "exec.db", tmp_path / "delivery.db")
    _seed_market_db(dbs.market_db)
    app = create_app(PlatformConfig(base_dir=tmp_path, dbs=dbs))
    port = _free_port()

    async def exercise() -> None:
        server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error"))
        task = asyncio.create_task(server.serve())
        try:
            async with asyncio.timeout(5):
                while not server.started:
                    if task.done():
                        await task
                    await asyncio.sleep(0.02)
            async with (
                aiohttp.ClientSession() as session,
                session.ws_connect(f"http://127.0.0.1:{port}/ws/live") as ws,
                asyncio.timeout(5),
            ):
                _ = await ws.receive_json()
                with DBWriter(dbs.market_db) as writer:
                    writer.execute(
                        """INSERT OR REPLACE INTO collector_health (id, updated_at_ms,
                           symbols_total, symbols_bingx, ws_shards_connected, ws_shards_total,
                           candles_written, force_orders_written, oi_points_written,
                           cpu_pct, loop_lag_p95_ms, backfill_complete, tf_last_close_json)
                           VALUES (1, 1000, 1, 1, 1, 1, 1, 0, 0, 1.0, 1.0, 1,
                           '{"15m": 1700000900000}')"""
                    )
                event = await ws.receive_json()
                assert event["event"] == "bar_closed"
                assert event["tf"] == "15m"
                assert event["bar_close_ts"] == 1_700_000_900_000
        finally:
            server.should_exit = True
            await task

    asyncio.run(exercise())


def test_collector_telemetry_rejects_bool_clock_skew_and_logs_exec_status_err(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    dbs = DatabasePaths(tmp_path / "market.db", tmp_path / "exec.db", tmp_path / "delivery.db")
    _seed_market_db(dbs.market_db)
    with DBWriter(dbs.market_db) as writer:
        writer.execute(
            """INSERT OR REPLACE INTO collector_health (id, updated_at_ms,
               symbols_total, symbols_bingx, ws_shards_connected, ws_shards_total,
               candles_written, force_orders_written, oi_points_written,
               cpu_pct, loop_lag_p95_ms, backfill_complete, channel_ages_json)
               VALUES (1, 1000, 1, 1, 1, 1, 1, 0, 0, 1.0, 1.0, 1,
               '{"clock_skew_ms": true}')"""
        )
    # Create corrupt/empty execution.db missing consumed_plans table to force sqlite3.Error
    with DBWriter(dbs.execution_db) as ew:
        ew.execute("PRAGMA user_version = 5")
    rt = DeliveryRuntime(PlatformConfig(base_dir=tmp_path, dbs=dbs))
    try:
        tel = rt.load_collector_telemetry()
        assert tel.clock_skew_ms is None
        with caplog.at_level(logging.WARNING, logger="pt_platform.delivery.runtime"):
            res = rt.get_plans_execution_statuses(["p1"])
        assert res == {"p1": ("UNAVAILABLE", 0.0)}
        assert any(rec.exc_info is not None or "Cannot read plan" in rec.message
                   for rec in caplog.records)
        _ = sqlite3.Error
    finally:
        rt.close()


def test_consumed_standing_bull_trap_keeps_bull_direction_on_bull_squeeze() -> None:
    # Lower BEAR base [99, 101] flips upward into a standing BULL TRAP (original_direction="BEAR").
    # Later an upper BULL base [104, 106] squeezes down into [99, 101] and closes above 106.
    # The consumed BULL TRAP shares the squeeze direction and MUST keep direction="BULL".
    down_break: Bar = (100.0, 100.1, 96.0, 97.0)
    flip_up: Bar = (98.5, 103.5, 98.4, 103.0)
    hover: list[Bar] = [(103.0, 103.8, 102.5, 103.2)] * 3
    upper = [(o + 5, h + 5, low + 5, c + 5) for o, h, low, c in BASE]
    upper_break: Bar = (105.0, 109.0, 104.9, 108.0)
    squeeze: Bar = (107.0, 108.0, 99.5, 107.5)
    series = bars([*BASE, down_break, flip_up, *hover, *upper, upper_break, squeeze])
    liq = compute_liquidity_detector(series, tf="15m")
    base_zones = [z for z in liq.zones if z.kind != "PP"]
    lower_zone = next(z for z in base_zones if z.bottom < 102.0)
    upper_zone = next(z for z in base_zones if z.bottom >= 104.0)
    assert upper_zone.state == "MITIGATED"
    assert not upper_zone.entry_fresh
    assert upper_zone.direction == "BULL"
    assert lower_zone.state == "MITIGATED"
    assert lower_zone.original_direction == "BEAR"
    assert lower_zone.direction == "BULL"


def test_htf_1d_bb_squeeze_populated_for_ltf_and_1d_plans() -> None:
    day_ms = TF_MS["1d"]
    n_short = 40
    t0 = 1_700_000_000_000 - (1_700_000_000_000 % day_ms)
    open_ts_short = t0 + np.arange(n_short, dtype=np.int64) * day_ms
    c_short = np.full(n_short, 100.0, dtype=np.float64)
    v_short = np.full(n_short, 100.0, dtype=np.float64)
    bars_short = OHLCVArrays(
        open_ts=open_ts_short,
        open=c_short,
        high=c_short + 0.5,
        low=c_short - 0.5,
        close=c_short,
        volume=v_short,
        quote_volume=v_short * c_short,
        taker_buy_quote_volume=v_short * c_short * 0.55,
        close_ts=open_ts_short + day_ms - 1,
    )
    assert frame("BTC/USDT:USDT", "1d", bars_short).bb_squeeze is None

    # 130 daily bars: wide swings in 0..89, transition in 90..98, then exact 31-bar base+breakout.
    base_31 = _make_base_breakout_and_retest().slice_prefix(31)
    base_31.low[9] = 99.15
    n_prefix = 99
    n_long = n_prefix + len(base_31)
    open_ts_1d = t0 + np.arange(n_long, dtype=np.int64) * day_ms
    t_idx = np.arange(n_prefix, dtype=np.float64)
    c_pre = 92.0 + 6.0 * np.sin(t_idx * 0.4)
    c_pre[85:] = np.linspace(float(c_pre[84]), 100.0, n_prefix - 85)
    o_pre = np.r_[c_pre[0], c_pre[:-1]]
    h_pre = np.maximum(o_pre, c_pre) + 1.5
    l_pre = np.minimum(o_pre, c_pre) - 1.5
    o_1d = np.r_[o_pre, base_31.open]
    h_1d = np.r_[h_pre, base_31.high]
    l_1d = np.r_[l_pre, base_31.low]
    c_1d = np.r_[c_pre, base_31.close]
    v_1d = np.full(n_long, 100.0, dtype=np.float64)
    bars_1d = OHLCVArrays(
        open_ts=open_ts_1d,
        open=o_1d,
        high=h_1d,
        low=l_1d,
        close=c_1d,
        volume=v_1d,
        quote_volume=v_1d * c_1d,
        taker_buy_quote_volume=v_1d * c_1d * 0.55,
        close_ts=open_ts_1d + day_ms - 1,
    )
    expected_1d_squeeze = bool(course_factors(bars_1d.close).squeeze[-1])
    day_frame = frame("BTC/USDT:USDT", "1d", bars_1d)
    assert day_frame.bb_squeeze is expected_1d_squeeze

    # LTF 1h plan reads 1d squeeze from ctx.display even if ctx.frames omits 1d
    full_1h = _make_base_breakout_and_retest().slice_prefix(31)
    full_1h.low[9] = 99.15
    now_1h = int(full_1h.open_ts[-1]) + H1
    base_ctx = _context()
    res_1h = evaluate_profile_strategy_detailed(
        symbol="BTC/USDT:USDT",
        tf="1h",
        ohlcv=full_1h,
        volume_24h_usdt=5e8,
        now_ms=now_1h,
        context=Context(
            frames=base_ctx.frames,
            display=(*base_ctx.frames, Frame("1d", now_1h - 1, (), bb_squeeze=True)),
        ),
    )
    assert res_1h.plan is not None
    assert loads(res_1h.plan.meta_json)["htf_1d_bb_squeeze"] is True

    # 1d plan uses native bb_squeeze even though 1d is not in ctx.frames
    now_1d = int(bars_1d.open_ts[-1]) + day_ms
    week_target = replace(
        base_ctx.frames[0].zones[0], zone_id="1w-target", bottom=110.0, top=112.0, poc=111.0
    )
    res_1d = evaluate_profile_strategy_detailed(
        symbol="BTC/USDT:USDT",
        tf="1d",
        ohlcv=bars_1d,
        volume_24h_usdt=5e8,
        now_ms=now_1d,
        context=Context(
            frames=(Frame("1w", now_1d - 1, (week_target,)),),
            display=(Frame("1w", now_1d - 1, (week_target,)), day_frame),
        ),
    )
    assert res_1d.plan is not None
    meta_1d = loads(res_1d.plan.meta_json)
    assert meta_1d["bb_squeeze"] is expected_1d_squeeze
    assert meta_1d["htf_1d_bb_squeeze"] is expected_1d_squeeze
