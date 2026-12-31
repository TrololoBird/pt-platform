"""Profile risk geometry and reuse of closed native liquidity calculations."""

from dataclasses import replace
from pathlib import Path

import pytest

from pt_platform.config import ExecutionConfig
from pt_platform.core.types import TF_MS, Timeframe
from pt_platform.execution.risk import BingXQuote, evaluate_pre_trade_risk
from pt_platform.storage.db import DBWriter
from pt_platform.storage.schemas import MARKET_SCHEMA_SQL
from pt_platform.strategies.higher_timeframes import HigherTimeframes
from pt_platform.strategies.profile_strategy import evaluate_profile_strategy_detailed
from tests.test_profile_execution import _plan
from tests.test_strategies import _context, _make_base_breakout_and_retest


@pytest.mark.parametrize(
    ("tf", "stop", "reason"),
    [
        ("15m", 99.96, "STOP_TOO_FEW_TICKS"),
        ("15m", 99.95, "STOP_BELOW_FEE_FLOOR"),
        ("15m", 99.82, "STOP_TOO_TIGHT"),
        ("15m", 99.0, "OK"),
        ("15m", 99.4, "OK"),
        ("15m", 99.45, "OK"),
        ("15m", 99.251, "OK"),
        ("15m", 99.351, "OK"),
        ("15m", 99.304, "OK"),
        ("15m", 94.99, "OK"),
        ("1h", 99.051, "OK"),
        ("1h", 92.99, "OK"),
        ("4h", 92.501, "OK"),
        ("4h", 91.99, "OK"),
        ("1d", 92.50, "OK"),
        ("1d", 89.99, "STOP_TOO_WIDE"),
    ],
)
def test_rounded_profile_stop(tf: Timeframe, stop: float, reason: str) -> None:
    now = 100_000
    result = evaluate_pre_trade_risk(
        plan=replace(_plan(tf), sl_price=stop, tp_price=125),
        quote=BingXQuote(100.2, 100.3, 100.25, now, now),
        free_balance_usdt=1000,
        open_positions_count=0,
        open_exposure_usdt=0,
        has_symbol_position=False,
        min_qty=0.01,
        min_notional=5,
        cfg=ExecutionConfig(kill_switch=False),
        tradable_on_bingx=True,
        now_ms=now,
        live_volume_24h_usdt=30_000_000.0,
        live_ticker_ts_ms=now,
        tick_size=0.01,
    )
    assert result.reason.split("(")[0] == reason
    assert result.approved == (reason == "OK")


def test_wide_base_uses_real_poc_without_artificial_rr_ceiling() -> None:
    bars = _make_base_breakout_and_retest().slice_prefix(31)
    bars.low[9] = 99.15
    ctx = _context()
    higher = ctx.frames[0]
    zone = replace(higher.zones[0], bottom=102.7, top=121, poc=114)
    result = evaluate_profile_strategy_detailed(
        symbol="X",
        tf="1h",
        ohlcv=bars,
        volume_24h_usdt=1e8,
        now_ms=1,
        context=replace(ctx, frames=(replace(higher, zones=(zone,)),)),
    )
    assert result.plan and result.plan.tp_price == 114
    assert result.nearest_obstacle_price == 114
    assert result.observed["net_rr"] > 8


def test_native_liquidity_shared_with_htf_until_next_closed_bar(tmp_path: Path) -> None:
    bars = _make_base_breakout_and_retest()
    bars.open_ts[:] -= bars.open_ts[0] % TF_MS["1h"]
    assert bars.close_ts is not None
    bars.close_ts[:] = bars.open_ts + TF_MS["1h"] - 1
    with DBWriter(tmp_path / "market.db") as writer:
        writer.init_schema(MARKET_SCHEMA_SQL)
        higher = HigherTimeframes(writer)
        first = higher.native_liquidity("X", "1h", bars.slice_prefix(34))
        end = int(bars.close_ts[-2])
        initial = higher.load("X", "15m", end).frames[-1]
        assert initial.tf == "1h" and initial.close_ms == end
        assert higher.load("X", "15m", end + TF_MS["15m"]).frames[-1] is initial
        assert higher.native_liquidity("X", "1h", bars.slice_prefix(34)) is first
        assert higher.native_liquidity("Y", "1h", bars.slice_prefix(34)) is not first
        incomplete = replace(bars, close_ts=bars.close_ts - 1)
        higher.native_liquidity("X", "1h", incomplete)
        assert higher.native_liquidity("X", "1h", bars.slice_prefix(34)) is first
        latest = higher.native_liquidity("X", "1h", bars)
        assert latest is not first
        assert higher.load("X", "15m", int(bars.close_ts[-1])).frames[-1] is not initial
        higher.native_liquidity("X", "1h", bars.slice_prefix(34))
        assert higher.native_liquidity("X", "1h", bars) is latest


def test_warm_uses_only_complete_frames_and_shares_native_result(tmp_path: Path) -> None:
    from pt_platform.core.types import Candle
    from pt_platform.indicators.common import OHLCVArrays
    from pt_platform.storage.market_store import load_market_snapshot, write_candles

    step = TF_MS["1h"]
    end = 40 * step - 1
    with DBWriter(tmp_path / "market.db") as writer:
        writer.init_schema(MARKET_SCHEMA_SQL)
        higher = HigherTimeframes(writer)
        assert higher.warm("X", end).missing == ("1d", "4h", "1h")
        write_candles(
            writer,
            [
                Candle("X", "1h", t, t + step - 1, 100, 101, 99, 100, 1, 100, 50, 5)
                for t in range(step, 41 * step, step)
            ],
        )
        warmed = higher.warm("X", end + step // 2)
        assert warmed.missing == ("1d", "4h")
        assert warmed.frames[-1].close_ms == end
        assert higher.load("X", "15m", end).frames[-1] is warmed.frames[-1]
        cached = higher.cache.get("X", "1h", end + 1 - step)
        assert cached is not None
        snap = load_market_snapshot(writer, "X", "1h", as_of_open_ts=end + 1 - step)
        assert snap is not None
        assert (
            higher.native_liquidity("X", "1h", OHLCVArrays.from_snapshot(snap)) is cached.liquidity
        )


@pytest.mark.parametrize(
    ("volume", "age", "reason", "live"),
    [
        (1, 600001, "OK", True),
        (24999999, 1, "SHORT_LOW_VOLUME", False),
        (25000000, 600000, "OK", False),
        (25000000, 600001, "STALE_MARKET_DATA", False),
        (25000000, -200, "OK", False),
        (25000000, -1001, "STALE_MARKET_DATA", False),
    ],
)
def test_only_executor_checks_short_turnover(
    volume: int,
    age: int,
    reason: str,
    live: bool,
) -> None:
    from pt_platform.core.json_codec import dumps_str, loads

    now = 1_000_000
    base = _plan()
    meta = dict(loads(base.meta_json), volume_24h_usdt=volume, ticker_ts_ms=now - age)
    plan = replace(base, direction="SHORT", sl_price=102, tp_price=93, meta_json=dumps_str(meta))
    result = evaluate_pre_trade_risk(
        plan=plan,
        quote=BingXQuote(99, 99.1, 99, now, now),
        live_volume_24h_usdt=3e7 if live else None,
        live_ticker_ts_ms=now if live else None,
        now_ms=now,
        free_balance_usdt=1000,
        open_positions_count=0,
        open_exposure_usdt=0,
        has_symbol_position=False,
        min_qty=0.01,
        min_notional=5,
        cfg=ExecutionConfig(kill_switch=False),
        tradable_on_bingx=True,
        tick_size=0.01,
    )
    assert result.reason == reason


def test_daily_tick_geometry_published_to_stats(tmp_path: Path) -> None:
    from decimal import Decimal

    from pt_platform.core.json_codec import loads
    from pt_platform.core.types import DecisionTraceRecord
    from pt_platform.delivery.signal_stats import load_signal_stats
    from pt_platform.indicators.liquidity_detector import compute_liquidity_detector
    from pt_platform.storage.db import ReadOnlyPool
    from pt_platform.strategies.common import publish_trade_plan_and_alert
    from pt_platform.strategies.higher_timeframes import Context, Frame

    bars = _make_base_breakout_and_retest().slice_prefix(31)
    assert bars.close_ts is not None
    bars.open_ts[:] = [i * TF_MS["1d"] for i in range(len(bars))]
    bars.close_ts[:] = bars.open_ts + TF_MS["1d"] - 1
    now = int(bars.close_ts[-1]) + 1
    liq = compute_liquidity_detector(bars, symbol="BTC", tf="1d")
    target = replace(
        _context().frames[0].zones[0],
        bottom=105.037,
        poc=118.017,
        top=120,
        confirmed_ts=now - 7 * TF_MS["1d"],
    )
    result = evaluate_profile_strategy_detailed(
        symbol="BTC",
        tf="1d",
        ohlcv=bars,
        volume_24h_usdt=0,
        now_ms=now,
        context=Context((Frame("1w", now - 1, (target,)),)),
        precomputed_liq=liq,
        tick_size=0.05,
    )
    plan = result.plan
    assert plan and plan.entry_mode == "POST_ONLY"
    meta = loads(plan.meta_json)
    e, s, t = plan.entry_price, plan.sl_price, plan.tp_price
    assert meta["tp1_price"] == 105.05
    for p in (e, s, t, meta["tp1_price"]):
        assert Decimal(str(p)) % Decimal("0.05") == 0
    assert meta["stop_pct"] == abs(e - s) / e * 100
    rr = (t - e - e * 0.0004 - t * 0.0005) / (e - s + e * 0.0004 + s * 0.0005)
    assert meta["planned_net_rr"] == pytest.approx(rr) and rr > 8
    ts = plan.strategy_bar_ts
    trace = DecisionTraceRecord(
        DecisionTraceRecord.make_trace_id(symbol="BTC", market="futures", tf="1d", bar_open_ts=ts),
        "BTC",
        "futures",
        "1d",
        ts,
        now - 1,
        now,
        "PLAN_FORMED",
        plan.plan_id,
        plan.expires_at_ms,
        "[]",
        "[]",
        "{}",
    )
    path = tmp_path / "market.db"
    with DBWriter(path) as writer:
        writer.init_schema(MARKET_SCHEMA_SQL)
        assert publish_trade_plan_and_alert(writer, plan, title="BTC", trace=trace) == (
            True,
            True,
        )
        row = writer.fetchone("SELECT * FROM signal_outcomes")
        assert row and row["planned_net_rr"] == meta["planned_net_rr"]
        assert (row["entry_price"], row["sl_price"], row["tp1_price"], row["tp_price"]) == (
            e,
            s,
            105.05,
            t,
        )
        writer.execute("UPDATE signal_outcomes SET status='CANCELLED_BEFORE_FILL'")
    with ReadOnlyPool(path) as pool:
        stats = load_signal_stats(pool, since_ms=0, tf="1d", bingx_only=False, limit=10)
        assert stats.by_tf[0].key == "1d"
        assert stats.summary.cancelled_before_fill_count == 1
        assert stats.summary.expired_no_fill_count == stats.summary.filled_count == 0


def test_traps_in_cached_map(tmp_path: Path) -> None:
    from pt_platform.core.json_codec import dumps_str
    from pt_platform.storage.db import ReadOnlyPool
    from pt_platform.strategies.higher_timeframes import Frame, _levels, cached_summary

    zone = _context().frames[0].zones[0]
    points = _levels(
        Frame(
            "4h",
            999,
            (
                replace(zone, state="ACTIVE", poc=90),
                replace(zone, state="TRAP", poc=110),
                replace(zone, state="DOUBLE_TRAP", poc=120),
            ),
        )
    )
    assert len(points) == 2
    assert all(p[1] != 120 for p in points)
    with DBWriter(tmp_path / "market.db") as db:
        db.init_schema(MARKET_SCHEMA_SQL)
        db.execute(
            "INSERT INTO htf_cache VALUES ('X','4h',999,?)", (dumps_str({"points": points}),)
        )
        with ReadOnlyPool(db.path, pool_size=1) as pool:
            levels = cached_summary(pool, "X", "15m", 999, 100)["map"]
            assert levels["above"]["price"] == 110 and levels["below"]["price"] == 90
            assert cached_summary(pool, "X", "15m", 999, 0)["map"] == {}
            assert cached_summary(pool, "X", "15m", 999, 100)["missing"] == ["1d", "1h"]


def test_intermediate_preserves_prepared_native_prefix(tmp_path: Path) -> None:
    from pt_platform.core.types import Candle
    from pt_platform.indicators.common import OHLCVArrays
    from pt_platform.storage.market_store import load_market_snapshot, write_candles

    step = TF_MS["15m"]
    candles = [
        Candle("X", "15m", t, t + step - 1, 100, 101, 99, 100, 1, 100, 50, 5)
        for t in range(step, 41 * step, step)
    ]
    with DBWriter(tmp_path / "market.db") as writer:
        writer.init_schema(MARKET_SCHEMA_SQL)
        higher = HigherTimeframes(writer)
        write_candles(writer, candles[:-1])
        higher.prepare_next("X", "15m")
        prefix = higher._prefix["X", "15m"]
        write_candles(writer, candles[-1:])
        higher.intermediate("X", "1h", 41 * step - 1)
        assert higher._prefix["X", "15m"] is prefix
        snap = load_market_snapshot(writer, "X", "15m")
        assert snap is not None
        higher.native_liquidity("X", "15m", OHLCVArrays.from_snapshot(snap))
        assert ("X", "15m") not in higher._prefix
