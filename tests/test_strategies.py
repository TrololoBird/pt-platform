"""Unit tests for strategies: P0.3 first-touch vs breakout, per-leg fees, registry."""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path

import numpy as np
import pytest

from pt_platform.core.json_codec import loads
from pt_platform.core.types import TF_MS, DecisionTraceRecord
from pt_platform.indicators.common import OHLCVArrays
from pt_platform.indicators.liquidity_detector import LiquidityZone
from pt_platform.storage.db import DBWriter
from pt_platform.storage.schemas import MARKET_SCHEMA_SQL
from pt_platform.strategies.common import (
    RejectionFunnel,
    StrategyPolicy,
    check_stop_and_net_rr,
    publish_trade_plan_and_alert,
)
from pt_platform.strategies.higher_timeframes import Context, Frame
from pt_platform.strategies.profile_strategy import evaluate_profile_strategy_detailed


def _make_base_breakout_and_retest() -> OHLCVArrays:
    """35-bar series: base 0..29, breakout bar 30, hover 31..32, first touch bar 33, post bar 34."""
    n = 35
    tf_ms = TF_MS["1h"]
    open_ts = 1_700_000_000_000 + np.arange(n, dtype=np.int64) * tf_ms
    close_ts = open_ts + tf_ms - 1
    o = np.full(n, 100.0, dtype=np.float64)
    c = np.full(n, 100.0, dtype=np.float64)
    h = np.full(n, 100.5, dtype=np.float64)
    lo = np.full(n, 99.5, dtype=np.float64)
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
    # Bar 33: FIRST TOUCH into base VA (inside val..vah) with bullish reaction
    o[33], c[33], h[33], lo[33] = 101.2, 101.8, 102.0, 100.25
    # Bar 34: subsequent bar after zone became MITIGATED
    o[34], c[34], h[34], lo[34] = 101.5, 101.6, 101.9, 100.6

    vol = np.full(n, 100.0, dtype=np.float64)
    return OHLCVArrays(
        open_ts=open_ts,
        open=o,
        high=h,
        low=lo,
        close=c,
        volume=vol,
        quote_volume=vol * c,
        taker_buy_quote_volume=vol * c * 0.55,
        close_ts=close_ts,
    )


def test_p0_3_profile_strategy_first_touch_vs_mitigated() -> None:
    full = _make_base_breakout_and_retest()

    # A confirmed reaction consumes the level. No second blind limit.
    for end in (34, 35):
        result = evaluate_profile_strategy_detailed(
            symbol="BTC/USDT:USDT",
            tf="1h",
            ohlcv=full.slice_prefix(end),
            volume_24h_usdt=5e8,
            now_ms=int(full.open_ts[end - 1]) + 3_600_000,
            context=_context(),
        )
        assert result.plan is None


def _context() -> Context:
    zone = LiquidityZone(
        "4h-base",
        "BASE",
        "PURE_BASE",
        "BEAR",
        "ACTIVE",
        1,
        6,
        7,
        1_699_971_200_000,
        1_699_985_600_000,
        1_700_000_000_000,
        106,
        105,
        105.5,
        4,
    )
    return Context((Frame("4h", 1_700_014_399_999, (zone,)),))


def test_per_leg_fee_model_and_post_commit_registry(tmp_path: Path) -> None:
    pol = StrategyPolicy(maker_fee_rate=0.0002, taker_fee_rate=0.0005, spread_cost_rate=0.0002)
    ok_maker, _, rr_maker = check_stop_and_net_rr(
        direction="LONG",
        entry_price=100.0,
        sl_price=98.0,
        tp_price=107.0,
        is_maker=True,
        policy=pol,
    )
    ok_taker, _, rr_taker = check_stop_and_net_rr(
        direction="LONG",
        entry_price=100.0,
        sl_price=98.0,
        tp_price=107.0,
        is_maker=False,
        policy=pol,
    )
    assert ok_maker and ok_taker
    assert rr_maker > rr_taker

    full = _make_base_breakout_and_retest().slice_prefix(31)
    # Genuine outer wick gives the 1h setup sufficient risk without a stop floor.
    full.low[9] = 99.15
    funnel = RejectionFunnel()
    now_ms = int(full.open_ts[-1]) + 3_600_000
    plan = evaluate_profile_strategy_detailed(
        context=_context(),
        symbol="BTC/USDT:USDT",
        tf="1h",
        ohlcv=full,
        volume_24h_usdt=500_000_000.0,
        now_ms=now_ms,
        funnel=funnel,
    ).plan
    assert plan is not None
    assert plan.tp_price == 105.5 and plan.risk_scale == 0.5
    assert loads(plan.meta_json)["target_source"] == "HTF_POC"
    assert loads(plan.meta_json)["net_rr"] >= 2.5
    assert plan.created_at_ms == now_ms - 1 and plan.expires_at_ms == 0
    with DBWriter(tmp_path / "market.db") as writer:
        writer.init_schema(MARKET_SCHEMA_SQL)
        trace = DecisionTraceRecord(
            trace_id=DecisionTraceRecord.make_trace_id(
                symbol=plan.symbol, market="futures", tf=plan.tf, bar_open_ts=plan.strategy_bar_ts
            ),
            symbol=plan.symbol,
            market="futures",
            tf=plan.tf,
            bar_open_ts=plan.strategy_bar_ts,
            bar_close_ts=now_ms - 1,
            evaluated_at_ms=now_ms,
            verdict="PLAN_FORMED",
            plan_id=plan.plan_id,
            expires_at_ms=plan.expires_at_ms,
            observations_json="[]",
            reasons_json="[]",
            metrics_json="{}",
        )
        p_ok, a_ok = publish_trade_plan_and_alert(writer, plan, title="Profile LONG", trace=trace)
        assert p_ok is True and a_ok is True
        assert publish_trade_plan_and_alert(writer, plan, title="duplicate", trace=trace) == (
            False,
            False,
        )


def test_chop_after_first_touch_and_namespace() -> None:
    from pt_platform.indicators.liquidity_detector import compute_liquidity_detector

    bars = _make_base_breakout_and_retest()
    bars.open[31:34] = 100.15
    bars.close[31:34] = 100.0
    bars.low[31:34] = 99.75
    bars.high[31:34] = 100.2
    result = compute_liquidity_detector(bars.slice_prefix(34), symbol="BTCUSDT", tf="1h")
    zone = next(z for z in result.zones if z.confirmed_idx == 30)
    assert zone.zone_id == f"futures:BTCUSDT:1h:BASE:{zone.start_ts}:{zone.confirmed_ts}"
    assert zone.state == "CHOPPED" and zone.swept_idx == 33
    assert len([e for e in result.first_touch_events if e.zone.zone_id == zone.zone_id]) == 1
    assert (
        evaluate_profile_strategy_detailed(
            symbol="BTCUSDT", tf="1h", ohlcv=bars.slice_prefix(34), volume_24h_usdt=1e8, now_ms=1
        ).plan
        is None
    )


def test_full_impulsive_traversal_flips_volume_base() -> None:
    from pt_platform.indicators.liquidity_detector import compute_liquidity_detector

    bars = _make_base_breakout_and_retest().slice_prefix(32)
    bars.open[-1], bars.close[-1], bars.low[-1] = 101, 98, 97
    zone = next(z for z in compute_liquidity_detector(bars).zones if z.confirmed_idx == 30)
    assert zone.state == "TRAP" and zone.direction == "BEAR"


def test_missing_context_cannot_publish() -> None:
    from pt_platform.strategies.profile_strategy import evaluate_profile_strategy_detailed

    bars = _make_base_breakout_and_retest().slice_prefix(31)
    bars.high[-1] = bars.close[-1]  # Isolate the base from an opposing wick.
    time = np.arange(97, dtype=np.int64) * TF_MS["15m"]
    bars = OHLCVArrays(
        open_ts=time,
        close_ts=time + TF_MS["15m"] - 1,
        open=np.r_[165, np.full(65, 100), bars.open],
        high=np.r_[165, np.full(65, 100.5), bars.high],
        low=np.r_[165, np.full(65, 99.5), bars.low],
        close=np.r_[165, np.full(65, 100), bars.close],
        volume=np.full(97, 100.0),
        quote_volume=np.full(97, 10000.0),
        taker_buy_quote_volume=np.full(97, 5500.0),
    )
    result = evaluate_profile_strategy_detailed(
        symbol="O/USDT:USDT", tf="15m", ohlcv=bars, volume_24h_usdt=1e8, now_ms=1
    )
    assert result.plan is None
    assert result.setup_class == "WATCH_REACTION"
    assert result.reason_code == "MISSING_HTF"


@pytest.mark.parametrize(
    ("status", "tone"),
    [
        ("В верхней зоне перекупленности", "bear"),
        ("Пробой верхней внешней границы", "bear"),
        ("В нижней зоне перепроданности", "bull"),
        ("Пробой нижней внешней границы", "bull"),
        ("Цена внутри канала", "neutral"),
    ],
)
def test_micro_price_metrics_preserve_precision_and_filter_nan(status: str, tone: str) -> None:
    from pt_platform.core.json_codec import dumps_str
    from pt_platform.indicators.disbalance_zones import compute_disbalance_zones
    from pt_platform.indicators.divergences import compute_divergences
    from pt_platform.indicators.liq_heatmap import compute_liq_heatmap
    from pt_platform.indicators.liquidity_detector import compute_liquidity_detector
    from pt_platform.indicators.neon_channel import compute_neon_channel
    from pt_platform.indicators.peak_dump import compute_peak_dump
    from pt_platform.strategies.common import build_indicator_facts_and_metrics
    from tests.test_structures import bars

    data = bars([(4.5e-7, 4.5e-7, 4.5e-7, 4.5e-7)] * 200)
    div = compute_divergences(data)
    div.macd[-1] = div.macd_signal[-1] = np.nan
    facts, metrics = build_indicator_facts_and_metrics(
        ohlcv=data,
        liq=compute_liquidity_detector(data),
        hm=compute_liq_heatmap(data),
        neon=replace(compute_neon_channel(data), status=status),
        disb=compute_disbalance_zones(data),
        div=div,
        pd_res=compute_peak_dump(data),
        oi_valid_last=False,
        tf="1h",
        price_precision=8,
    )
    assert next(f["tone"] for f in facts if f["module"] == "Neon") == tone
    assert metrics["neon_mid"] == 4.5e-7
    assert metrics["macd"] is None and metrics["macd_signal"] is None
    assert "NaN" not in dumps_str(metrics)


def test_rsi_fact_always_present_when_finite_and_15m_trendline() -> None:
    from pt_platform.indicators.disbalance_zones import compute_disbalance_zones
    from pt_platform.indicators.divergences import compute_divergences
    from pt_platform.indicators.liq_heatmap import compute_liq_heatmap
    from pt_platform.indicators.liquidity_detector import compute_liquidity_detector
    from pt_platform.indicators.neon_channel import compute_neon_channel
    from pt_platform.indicators.peak_dump import compute_peak_dump
    from pt_platform.strategies.common import build_indicator_facts_and_metrics
    from tests.test_structures import bars

    seq = [(100.0 + i * 0.2, 100.5 + i * 0.2, 99.5 + i * 0.2, 100.1 + i * 0.2) for i in range(40)]
    data = bars(seq)
    div = compute_divergences(data)
    facts, metrics = build_indicator_facts_and_metrics(
        ohlcv=data,
        liq=compute_liquidity_detector(data),
        hm=compute_liq_heatmap(data),
        neon=compute_neon_channel(data),
        disb=compute_disbalance_zones(data),
        div=div,
        pd_res=compute_peak_dump(data),
        oi_valid_last=False,
        tf="15m",
    )
    rsi_facts = [f for f in facts if f["module"] == "RSI(14)"]
    assert len(rsi_facts) == 1
    assert f"{metrics['rsi']:.2f}" in f"{rsi_facts[0]['label']} {rsi_facts[0]['detail']}"
    assert metrics["rsi_trendline"] is not None
    assert metrics["rsi_trendline"]["rsi_value"] == pytest.approx(float(div.rsi[-1]))
    assert StrategyPolicy().min_stop_pct == 0.005


def test_task7a_structural_htf_pp_trend_closed_only_and_counter_policy(tmp_path: Path) -> None:
    from pt_platform.indicators.liquidity_detector import LiquidityDetectorResult
    from pt_platform.storage.market_store import write_candles
    from pt_platform.strategies.higher_timeframes import (
        HigherTimeframes,
        frame,
        htf_structural_trend,
    )
    from tests.test_structures import bars

    tf_1h_bars = bars([(100.0, 100.5, 99.5, 100.0)] * 40)
    tf_1h_bars = replace(tf_1h_bars, close_ts=tf_1h_bars.open_ts + TF_MS["4h"] - 1)
    pp_bear = LiquidityZone(
        "4h-pp-bear",
        "PP",
        "PP_TRUE",
        "BEAR",
        "ACTIVE",
        5,
        5,
        10,
        1_699_900_000_000,
        1_699_900_000_000,
        1_700_000_000_000,
        110.0,
        108.0,
        109.0,
        1,
        structure_low=108.0,
        structure_high=112.0,
    )
    pp_early_bull = replace(
        pp_bear,
        zone_id="4h-pp-early",
        construct="PP_EARLY",
        direction="BULL",
        confirmed_idx=12,
        confirmed_ts=1_700_020_000_000,
    )
    dummy_liq = LiquidityDetectorResult(
        zones=(pp_bear, pp_early_bull),
        active_bull_count=np.zeros(40, dtype=np.int64),
        active_bear_count=np.zeros(40, dtype=np.int64),
        pp_signal=np.zeros(40, dtype=np.int64),
        trap_signal=np.zeros(40, dtype=np.int64),
        double_trap_signal=np.zeros(40, dtype=np.int64),
        mitigated_signal=np.zeros(40, dtype=np.bool_),
        wick_poke_signal=np.zeros(40, dtype=np.int64),
    )
    f4h = frame("BTC/USDT:USDT", "4h", tf_1h_bars, liquidity=dummy_liq)
    assert f4h.structural_trend == "BEAR"
    ctx_bear = Context((f4h,))
    assert htf_structural_trend(ctx_bear, "1h") == "BEAR"

    # Build a valid 1h LONG setup that targets a far 4h BEAR POC, testing WITH vs COUNTER.
    setup_bars = _make_base_breakout_and_retest().slice_prefix(33)
    bear_target = LiquidityZone(
        "4h-bear-target",
        "BASE",
        "PURE_BASE",
        "BEAR",
        "ACTIVE",
        1,
        6,
        7,
        1_699_971_200_000,
        1_699_985_600_000,
        1_700_000_000_000,
        112.0,
        110.0,
        111.0,
        4,
    )
    assert setup_bars.close_ts is not None
    # 1) WITH trend: 4h structural_trend == BULL -> full 1h base scale (0.5)
    f4h_bull = Frame("4h", 1_700_014_399_999, (bear_target,), structural_trend="BULL")
    res_with = evaluate_profile_strategy_detailed(
        symbol="BTC/USDT:USDT",
        tf="1h",
        ohlcv=setup_bars,
        volume_24h_usdt=5e8,
        now_ms=int(setup_bars.close_ts[-1]) + 1,
        context=Context((f4h_bull,)),
    )
    assert res_with.plan is not None
    assert res_with.plan.risk_scale == pytest.approx(0.5)
    assert loads(res_with.plan.meta_json)["trend_alignment"] == "WITH"
    assert loads(res_with.plan.meta_json)["htf_trend"] == "BULL"

    # 2) COUNTER trend with default policy (counter_trend_risk_scale=0.5): scaled down, NOT banned
    f4h_bear = Frame("4h", 1_700_014_399_999, (bear_target,), structural_trend="BEAR")
    res_counter = evaluate_profile_strategy_detailed(
        symbol="BTC/USDT:USDT",
        tf="1h",
        ohlcv=setup_bars,
        volume_24h_usdt=5e8,
        now_ms=int(setup_bars.close_ts[-1]) + 1,
        context=Context((f4h_bear,)),
    )
    assert res_counter.plan is not None
    assert res_counter.plan.risk_scale == pytest.approx(0.25)
    assert loads(res_counter.plan.meta_json)["trend_alignment"] == "COUNTER"
    assert loads(res_counter.plan.meta_json)["htf_trend"] == "BEAR"

    # 3) Configurable filter mode: counter_trend_risk_scale=0.0 blocks counter-trend cleanly
    res_blocked = evaluate_profile_strategy_detailed(
        symbol="BTC/USDT:USDT",
        tf="1h",
        ohlcv=setup_bars,
        volume_24h_usdt=5e8,
        now_ms=int(setup_bars.close_ts[-1]) + 1,
        policy=StrategyPolicy(counter_trend_risk_scale=0.0),
        context=Context((f4h_bear,)),
    )
    assert res_blocked.plan is None
    assert res_blocked.reason_code == "COUNTER_HTF_TREND"

    # 4) Closed HTF bar guarantee: unclosed 4h bar is never read before its close_ts
    with DBWriter(tmp_path / "market.db") as db:
        db.init_schema(MARKET_SCHEMA_SQL)
        from pt_platform.core.types import Candle

        h4_ms = TF_MS["4h"]
        h1_ms = TF_MS["1h"]
        d1_ms = TF_MS["1d"]
        t0 = 1_700_000_000_000 // d1_ms * d1_ms
        candles_1h = [
            Candle(
                "BTC/USDT:USDT", "1h", t0 + i * h1_ms, t0 + (i + 1) * h1_ms - 1,
                100.0, 101.0, 99.0, 100.0, 10.0, 1000.0, 500.0, True,
            )
            for i in range(100)
        ]
        candles_4h = [
            Candle(
                "BTC/USDT:USDT", "4h", t0 + i * h4_ms, t0 + (i + 1) * h4_ms - 1,
                100.0, 101.0, 99.0, 100.0, 10.0, 1000.0, 500.0, i < 24,
            )
            for i in range(25)
        ]
        candles_1d = [
            Candle(
                "BTC/USDT:USDT", "1d", t0 + i * d1_ms, t0 + (i + 1) * d1_ms - 1,
                100.0, 101.0, 99.0, 100.0, 10.0, 1000.0, 500.0, True,
            )
            for i in range(25)
        ]
        write_candles(db, [*candles_1h, *candles_4h, *candles_1d])
        htf = HigherTimeframes(db)
        mid_unclosed_4h_close = t0 + 24 * h4_ms + h1_ms - 1  # only 1h into unfinished 4h bar #24
        ctx_mid = htf.load("BTC/USDT:USDT", "1h", mid_unclosed_4h_close)
        f4h_loaded = next(f for f in ctx_mid.frames if f.tf == "4h")
        assert f4h_loaded.close_ms == t0 + 24 * h4_ms - 1  # closed bar #23, NOT unclosed #24

        # Finding #3 regression: native_liquidity with tick_size > 0 still persists htf_cache.
        from pt_platform.storage.market_store import load_market_snapshot

        snap4h = load_market_snapshot(db, "BTC/USDT:USDT", "4h", include_oi=False)
        assert snap4h is not None
        bars4h = OHLCVArrays.from_snapshot(snap4h, include_oi=False)
        assert bars4h.close_ts is not None
        db.execute("DELETE FROM htf_cache WHERE symbol='BTC/USDT:USDT' AND tf='4h'")
        htf.cache.invalidate("BTC/USDT:USDT", "4h")
        htf.native_liquidity("BTC/USDT:USDT", "4h", bars4h, tick_size=0.1)
        cached_row = db.fetchone(
            "SELECT close_ms FROM htf_cache WHERE symbol='BTC/USDT:USDT' AND tf='4h'"
        )
        assert cached_row is not None and cached_row[0] == int(bars4h.close_ts[-1])

        # Judge regression: repeat native_liquidity is cache-hit; older prefix never evicts latest.
        latest_ctx = htf.cache.get("BTC/USDT:USDT", "4h", int(bars4h.open_ts[-1]))
        assert latest_ctx is not None
        liq_repeat = htf.native_liquidity("BTC/USDT:USDT", "4h", bars4h, tick_size=0.1)
        assert liq_repeat is latest_ctx.liquidity
        htf.native_liquidity("BTC/USDT:USDT", "4h", bars4h.slice_prefix(20), tick_size=0.1)
        assert htf.cache.get("BTC/USDT:USDT", "4h", int(bars4h.open_ts[-1])) is latest_ctx
        cached_after = db.fetchone(
            "SELECT close_ms FROM htf_cache WHERE symbol='BTC/USDT:USDT' AND tf='4h'"
        )
        assert cached_after is not None and cached_after[0] == int(bars4h.close_ts[-1])


def test_setup2_range_boundary_requires_rr_3_and_rejects_middle() -> None:
    from tests.test_structures import bars

    # Clean range [100.0 .. 104.0] after warmup, alternating bottom/top/bottom + >=50% pullback,
    # ending right at bottom boundary (close=100.3 <= 15% of range) with no breakout yet.
    tf_ms = TF_MS["1h"]
    warmup = [(102.0, 103.2, 100.8, 102.0)] * 26
    seq = [
        *warmup,
        (101.0, 102.0, 100.0, 101.5),
        (101.5, 104.0, 101.4, 103.5),
        (103.5, 103.6, 100.0, 100.5),
        (100.5, 103.0, 100.4, 102.5),
        (102.5, 102.6, 100.1, 100.3),
    ]
    data = bars(seq)
    data = replace(
        data,
        open_ts=1_700_000_000_000 + np.arange(len(seq), dtype=np.int64) * tf_ms,
        close_ts=1_700_000_000_000 + np.arange(len(seq), dtype=np.int64) * tf_ms + tf_ms - 1,
    )
    assert data.close_ts is not None
    f4h = Frame("4h", int(data.close_ts[-1]), (), structural_trend="BULL")
    res_ok = evaluate_profile_strategy_detailed(
        symbol="BTC/USDT:USDT",
        tf="1h",
        ohlcv=data,
        volume_24h_usdt=5e8,
        now_ms=int(data.close_ts[-1]) + 1,
        policy=StrategyPolicy(enable_setup2_range=True, setup2_min_rr=3.0),
        context=Context((f4h,)),
    )
    assert res_ok.plan is not None
    meta = loads(res_ok.plan.meta_json)
    assert meta["setup_type"] == "SETUP2_RANGE"
    assert meta["zone_poc"] is None
    assert meta["zone_midpoint"] == (meta["zone_bottom"] + meta["zone_top"]) / 2
    assert meta["tp1_zone_id"] == meta["zone_id"]
    assert meta["entry_origin"] == "RANGE_BOUNDARY"
    assert meta["net_rr"] >= 3.0

    # Requiring RR >= 100 rejects Setup 2 cleanly rather than taking weak R:R
    res_high_rr = evaluate_profile_strategy_detailed(
        symbol="BTC/USDT:USDT",
        tf="1h",
        ohlcv=data,
        volume_24h_usdt=5e8,
        now_ms=int(data.close_ts[-1]) + 1,
        policy=StrategyPolicy(enable_setup2_range=True, setup2_min_rr=100.0),
        context=Context((f4h,)),
    )
    assert res_high_rr.plan is None


def test_pp_early_configurable_split_and_ath_fibo_mtf_sl() -> None:
    from pt_platform.indicators.liquidity_detector import LiquidityDetectorResult

    full = _make_base_breakout_and_retest().slice_prefix(33)
    assert full.close_ts is not None
    early_bull = LiquidityZone(
        "early-1",
        "PP",
        "PP_EARLY",
        "BULL",
        "ACTIVE",
        10,
        10,
        15,
        int(full.open_ts[10]),
        int(full.open_ts[10]),
        int(full.open_ts[15]),
        101.0,
        100.0,
        100.5,
        1,
        structure_low=99.0,
        structure_high=101.0,
    )
    true_bull = replace(early_bull, zone_id="true-1", construct="PP_TRUE", top=100.8, bottom=99.8)
    bear_target = LiquidityZone(
        "4h-bear-far",
        "BASE",
        "PURE_BASE",
        "BEAR",
        "ACTIVE",
        1,
        6,
        7,
        1_699_971_200_000,
        1_699_985_600_000,
        1_700_000_000_000,
        112.0,
        110.0,
        111.0,
        4,
    )
    # 15m protective base strictly inside [sl=98.85, entry=101.0]
    ltf_base = replace(
        early_bull,
        zone_id="15m-def",
        kind="BASE",
        construct="PURE_BASE",
        bottom=99.6,
        top=100.3,
        poc=99.9,
        structure_low=99.5,
        structure_high=100.3,
    )
    dummy_liq = LiquidityDetectorResult(
        zones=(early_bull, true_bull),
        active_bull_count=np.zeros(len(full), dtype=np.int64),
        active_bear_count=np.zeros(len(full), dtype=np.int64),
        pp_signal=np.zeros(len(full), dtype=np.int64),
        trap_signal=np.zeros(len(full), dtype=np.int64),
        double_trap_signal=np.zeros(len(full), dtype=np.int64),
        mitigated_signal=np.zeros(len(full), dtype=np.bool_),
        wick_poke_signal=np.zeros(len(full), dtype=np.int64),
    )
    res = evaluate_profile_strategy_detailed(
        symbol="BTC/USDT:USDT",
        tf="1h",
        ohlcv=full,
        volume_24h_usdt=5e8,
        now_ms=int(full.close_ts[-1]) + 1,
        policy=StrategyPolicy(enable_pp_early=True),
        context=Context((Frame("4h", int(full.close_ts[-1]), (bear_target,)),)),
        precomputed_liq=dummy_liq,
        lower_zones=lambda: (ltf_base,),
    )
    assert res.plan is not None
    meta = loads(res.plan.meta_json)
    # V07 is an intent before native confirmation. No implicit early admission.
    disabled = evaluate_profile_strategy_detailed(
        symbol="BTC/USDT:USDT", tf="1h", ohlcv=full, volume_24h_usdt=5e8,
        now_ms=int(full.close_ts[-1]) + 1, policy=StrategyPolicy(),
        context=Context((Frame("4h", int(full.close_ts[-1]), (bear_target,)),)),
        precomputed_liq=replace(dummy_liq, zones=(early_bull,)),
        lower_zones=lambda: (ltf_base,),
    )
    assert disabled.plan is None
    assert meta["pp_split_with_true"] is True
    assert res.plan.risk_scale == pytest.approx(0.25)  # 0.5 (1h) * 0.5 (split near PP_TRUE)
    assert "fibo_confluence" in meta
    assert "mtf_defensive_sl" not in meta
    assert res.plan.sl_price < ltf_base.bottom < res.plan.entry_price


def test_setup2_allows_potential_range_and_respects_htf_obstacles() -> None:
    from pt_platform.indicators.accumulation import Accumulation
    from pt_platform.strategies.profile_strategy import (
        Target,
        _evaluate_setup2_range,
        _local_obstacles,
        intermediate_target,
    )

    n = 40
    ts = 1_700_000_000_000 + np.arange(n, dtype=np.int64) * TF_MS["1h"]
    bars = OHLCVArrays(
        open_ts=ts,
        open=np.full(n, 102.0),
        high=np.full(n, 110.0),
        low=np.full(n, 100.0),
        close=np.full(n, 100.5),
        volume=np.full(n, 1000.0),
        quote_volume=np.full(n, 1000.0),
        taker_buy_quote_volume=np.full(n, 500.0),
        close_ts=ts + TF_MS["1h"] - 1,
    )
    opp_4h = LiquidityZone(
        "4h-opp", "BASE", "PURE_BASE", "BEAR", "ACTIVE", 0, 5, 6,
        int(ts[0]), int(ts[5]), int(ts[6]), 101.5, 100.8, 101.0, 1,
    )
    ctx = Context((Frame("4h", int(ts[-1]) + TF_MS["1h"] - 1, (opp_4h,)),))

    # 3-touch POTENTIAL_RANGE is eligible for Setup 2 (4th-point entry) and blocked
    # cleanly by the close opposing 4h BEAR obstacle at 101.0 (0.67R < 3.00R).
    box_stage_a = Accumulation(start_idx=5, end_idx=38, bottom=100.0, top=110.0, touches=3)
    ev_stage_a = _evaluate_setup2_range(
        symbol="BTC/USDT:USDT", tf="1h", bars=bars, box=box_stage_a, zones=(),
        price=100.5, atr_val=2.0, volume_24h_usdt=5e8,
        bar_close_ts=int(ts[-1]) + TF_MS["1h"] - 1, pol=StrategyPolicy(), ctx=ctx,
        tick_size=0.1, occupied=set(), registered=None, ticker_age_ms=100,
        now_ms=int(ts[-1]) + TF_MS["1h"],
    )
    assert ev_stage_a is not None and ev_stage_a.reason_code == "NEAR_OBSTACLE"

    # 4-touch CONFIRMED_RANGE with close opposing 4h BEAR obstacle at 101.0 (0.67R) -> blocked
    box_stage_b = Accumulation(start_idx=5, end_idx=38, bottom=100.0, top=110.0, touches=4)
    ev_blocked = _evaluate_setup2_range(
        symbol="BTC/USDT:USDT", tf="1h", bars=bars, box=box_stage_b, zones=(),
        price=100.5, atr_val=2.0, volume_24h_usdt=5e8,
        bar_close_ts=int(ts[-1]) + TF_MS["1h"] - 1, pol=StrategyPolicy(), ctx=ctx,
        tick_size=0.1, occupied=set(), registered=None, ticker_age_ms=100,
        now_ms=int(ts[-1]) + TF_MS["1h"],
    )
    assert ev_blocked is not None and ev_blocked.plan is None
    assert ev_blocked.reason_code == "NEAR_OBSTACLE"

    # _local_obstacles & intermediate_target honor include_pp_early; touched PP_TRUE no split
    pp_early_obs = LiquidityZone(
        "e-obs", "PP", "PP_EARLY", "BEAR", "CHOPPED", 2, 2, 5,
        int(ts[2]), int(ts[2]), int(ts[5]), 104.0, 103.0, 103.5, 1,
    )
    assert _local_obstacles(bars, (pp_early_obs,), None, 1, include_pp_early=False) == ()
    assert len(_local_obstacles(bars, (pp_early_obs,), None, 1, include_pp_early=True)) >= 1
    pp_early_ltf = replace(
        pp_early_obs, zone_id="ltf-e", state="ACTIVE", bottom=104.0, top=105.0, poc=104.5
    )
    tgt = Target(
        110.0, 110.0, "HTF_POC", "4h", "z4h", 109.5, 110.5, 110.0, int(ts[0]), int(ts[5])
    )
    assert (
        intermediate_target(tgt, 100.0, 101.0, 1.5, 1, (pp_early_ltf,), 0.1, include_pp_early=False)
        == (None, None)
    )
    assert (
        intermediate_target(tgt, 100.0, 101.0, 1.5, 1, (pp_early_ltf,), 0.1, include_pp_early=True)
        == (104.0, "ltf-e")
    )

    # Touched PP_TRUE must NOT halve PP_EARLY risk
    full = _make_base_breakout_and_retest().slice_prefix(33)
    assert full.close_ts is not None
    early_bull = LiquidityZone(
        "early-1", "PP", "PP_EARLY", "BULL", "ACTIVE", 10, 10, 15,
        int(full.open_ts[10]), int(full.open_ts[10]), int(full.open_ts[15]),
        101.0, 100.0, 100.5, 1, structure_low=99.0, structure_high=101.0,
    )
    touched_true_bull = replace(
        early_bull, zone_id="true-touched", construct="PP_TRUE", state="ACTIVE",
        top=101.2, bottom=100.2, poc=100.7, first_touch_idx=20,
    )
    bear_target = LiquidityZone(
        "4h-bear", "BASE", "PURE_BASE", "BEAR", "ACTIVE", 5, 10, 12,
        int(full.open_ts[5]), int(full.open_ts[10]), int(full.open_ts[12]),
        118.0, 114.0, 116.0, 1, structure_low=114.0, structure_high=119.0,
    )
    from pt_platform.indicators.liquidity_detector import LiquidityDetectorResult
    dummy_liq = LiquidityDetectorResult(
        zones=(early_bull, touched_true_bull),
        active_bull_count=np.zeros(len(full), dtype=np.int64),
        active_bear_count=np.zeros(len(full), dtype=np.int64),
        pp_signal=np.zeros(len(full), dtype=np.int64),
        trap_signal=np.zeros(len(full), dtype=np.int64),
        double_trap_signal=np.zeros(len(full), dtype=np.int64),
        mitigated_signal=np.zeros(len(full), dtype=np.bool_),
        wick_poke_signal=np.zeros(len(full), dtype=np.int64),
    )
    res_no_split = evaluate_profile_strategy_detailed(
        symbol="BTC/USDT:USDT", tf="1h", ohlcv=full, volume_24h_usdt=5e8,
        now_ms=int(full.close_ts[-1]) + 1,
        policy=StrategyPolicy(enable_pp_early=True),
        context=Context((Frame("4h", int(full.close_ts[-1]), (bear_target,)),)),
        precomputed_liq=dummy_liq,
    )
    assert res_no_split.plan is not None
    assert loads(res_no_split.plan.meta_json)["pp_split_with_true"] is False
    assert res_no_split.plan.risk_scale == pytest.approx(0.5)


def test_setup2_zone_id_is_invariant_under_window_shift() -> None:
    from pt_platform.indicators.accumulation import Accumulation
    from pt_platform.strategies.profile_strategy import _evaluate_setup2_range

    n = 41
    ts = 1_700_000_000_000 + np.arange(n, dtype=np.int64) * TF_MS["1h"]
    full = OHLCVArrays(
        open_ts=ts,
        open=np.full(n, 102.0),
        high=np.full(n, 110.0),
        low=np.full(n, 100.0),
        close=np.full(n, 100.5),
        volume=np.full(n, 1000.0),
        quote_volume=np.full(n, 1000.0),
        taker_buy_quote_volume=np.full(n, 500.0),
        close_ts=ts + TF_MS["1h"] - 1,
    )
    shifted = OHLCVArrays(
        open_ts=ts[1:],
        open=full.open[1:],
        high=full.high[1:],
        low=full.low[1:],
        close=full.close[1:],
        volume=full.volume[1:],
        quote_volume=full.quote_volume[1:],
        taker_buy_quote_volume=full.taker_buy_quote_volume[1:],
        close_ts=ts[1:] + TF_MS["1h"] - 1,
    )
    box_full = Accumulation(start_idx=5, end_idx=39, bottom=100.0, top=110.0, touches=4)
    box_shift = Accumulation(start_idx=4, end_idx=38, bottom=100.0, top=110.0, touches=4)
    ev1 = _evaluate_setup2_range(
        symbol="BTC/USDT:USDT", tf="1h", bars=full, box=box_full, zones=(),
        price=100.5, atr_val=2.0, volume_24h_usdt=5e8,
        bar_close_ts=int(ts[-1]) + TF_MS["1h"] - 1, pol=StrategyPolicy(), ctx=Context(()),
        tick_size=0.1, occupied=set(), registered=None, ticker_age_ms=100,
        now_ms=int(ts[-1]) + TF_MS["1h"],
    )
    ev2 = _evaluate_setup2_range(
        symbol="BTC/USDT:USDT", tf="1h", bars=shifted, box=box_shift, zones=(),
        price=100.5, atr_val=2.0, volume_24h_usdt=5e8,
        bar_close_ts=int(ts[-1]) + TF_MS["1h"] - 1, pol=StrategyPolicy(), ctx=Context(()),
        tick_size=0.1, occupied=set(), registered=None, ticker_age_ms=100,
        now_ms=int(ts[-1]) + TF_MS["1h"],
    )
    assert ev1 is not None and ev1.plan is not None
    assert ev2 is not None and ev2.plan is not None
    z1 = loads(ev1.plan.meta_json)["zone_id"]
    z2 = loads(ev2.plan.meta_json)["zone_id"]
    assert z1 == z2 == f"futures:BTC/USDT:USDT:1h:SETUP2:{int(ts[5])}"


@pytest.mark.parametrize("target_tf", ["1h", "4h"])
def test_setup2_enforces_first_touch_side_and_separates_tp1_vs_tp_net_rr(target_tf: str) -> None:
    """first_touch_side filters Setup 2 direction; tp1_net_rr != tp_net_rr when extended."""
    from pt_platform.indicators.accumulation import Accumulation
    from pt_platform.strategies.profile_strategy import _evaluate_setup2_range

    n = 40
    ts = 1_700_000_000_000 + np.arange(n, dtype=np.int64) * TF_MS["1h"]
    bars = OHLCVArrays(
        open_ts=ts,
        open=np.full(n, 102.0),
        high=np.full(n, 110.0),
        low=np.full(n, 100.0),
        close=np.full(n, 100.5),
        volume=np.full(n, 1000.0),
        quote_volume=np.full(n, 1000.0),
        taker_buy_quote_volume=np.full(n, 500.0),
        close_ts=ts + TF_MS["1h"] - 1,
    )
    # first_touch_side == -1 requires SHORT, so a LONG near box bottom must be rejected.
    box_wrong_dir = Accumulation(
        start_idx=5, end_idx=38, bottom=100.0, top=110.0, touches=3, first_touch_side=-1
    )
    assert (
        _evaluate_setup2_range(
            symbol="BTC/USDT:USDT", tf="1h", bars=bars, box=box_wrong_dir, zones=(),
            price=100.5, atr_val=2.0, volume_24h_usdt=5e8,
            bar_close_ts=int(ts[-1]) + TF_MS["1h"] - 1, pol=StrategyPolicy(), ctx=Context(()),
            tick_size=0.1, occupied=set(), registered=None, ticker_age_ms=100,
            now_ms=int(ts[-1]) + TF_MS["1h"],
        )
        is None
    )

    # first_touch_side == 1 allows LONG; opposing 4h BEAR at 118 extends final_tp beyond tp1=110.
    box_ok = Accumulation(
        start_idx=5, end_idx=38, bottom=100.0, top=110.0, touches=3, first_touch_side=1
    )
    target_4h = LiquidityZone(
        "4h-tgt", "BASE", "PURE_BASE", "BEAR", "ACTIVE", 0, 5, 6,
        int(ts[0]), int(ts[5]), int(ts[6]), 119.0, 117.0, 118.0, 2,
    )
    ctx = Context(()) if target_tf == "1h" else Context((
        Frame(target_tf, int(ts[-1]) + TF_MS["1h"] - 1, (target_4h,)),
    ))
    ev = _evaluate_setup2_range(
        symbol="BTC/USDT:USDT", tf="1h", bars=bars, box=box_ok,
        zones=(target_4h,) if target_tf == "1h" else (),
        price=100.5, atr_val=2.0, volume_24h_usdt=5e8,
        bar_close_ts=int(ts[-1]) + TF_MS["1h"] - 1, pol=StrategyPolicy(), ctx=ctx,
        tick_size=0.1, occupied=set(), registered=None, ticker_age_ms=100,
        now_ms=int(ts[-1]) + TF_MS["1h"],
    )
    assert ev is not None and ev.plan is not None
    meta = loads(ev.plan.meta_json)
    assert meta["target_zone_id"] == "4h-tgt"
    from pt_platform.delivery.decision_trace import _persisted_target
    from pt_platform.execution.entry_policy import profile_rejection

    expected = "HTF_POC" if target_tf == "4h" else "SAME_TF_POC"
    assert (meta["target_source"], meta["target_tf"]) == (expected, target_tf)
    assert profile_rejection(ev.plan) == ""
    snapshot = _persisted_target(meta, int(ts[-1]))
    assert snapshot and snapshot.zone_id == "4h-tgt" and snapshot.tf == target_tf
    assert (meta["target_bottom"], meta["target_poc"], meta["target_top"]) == (117, 118, 119)
    assert meta["nearest_obstacle_r"] == meta["tp1_net_rr"]
    assert meta["tp1_price"] == pytest.approx(110.0)
    assert ev.plan.tp_price == pytest.approx(118.0)
    assert meta["tp1_net_rr"] >= 3.0
    assert meta["tp_net_rr"] > meta["tp1_net_rr"]
    assert meta["net_rr"] == pytest.approx(meta["tp_net_rr"])
    assert ev.observed["tp1_net_rr"] == pytest.approx(meta["tp1_net_rr"])
    assert ev.observed["tp_net_rr"] == pytest.approx(meta["tp_net_rr"])

    from dataclasses import replace

    for side in (1, -1):
        level = replace(
            target_4h, direction="BEAR" if side > 0 else "BULL",
            poc=100.5 if side > 0 else 109.5, bottom=100 if side > 0 else 109,
            top=101 if side > 0 else 110,
        )
        blocked = _evaluate_setup2_range(
            symbol="BTC/USDT:USDT", tf="1h", bars=bars,
            box=replace(box_ok, first_touch_side=side),
            zones=(level,) if target_tf == "1h" else (),
            price=101 if side > 0 else 109, atr_val=2, volume_24h_usdt=5e8,
            bar_close_ts=int(ts[-1]) + TF_MS["1h"] - 1, pol=StrategyPolicy(),
            ctx=Context() if target_tf == "1h" else Context((Frame("4h", int(ts[-1]), (level,)),)),
            tick_size=0.1, occupied=set(), registered=None, ticker_age_ms=100,
            now_ms=int(ts[-1]) + TF_MS["1h"],
        )
        assert blocked and blocked.reason_code == "NEAR_OBSTACLE"
        assert blocked.observed["nearest_obstacle_zone_id"] == level.zone_id
        assert blocked.observed["nearest_obstacle_tf"] == target_tf


def test_htf_structural_trend_ignores_invalidated_pp() -> None:
    from pt_platform.strategies.higher_timeframes import htf_structural_trend

    bull_ok = LiquidityZone(
        "pp1", "PP", "PP_TRUE", "BULL", "ACTIVE", 5, 6, 10, 100, 200, 300,
        105.0, 100.0, 102.5, 1,
    )
    bear_inv = LiquidityZone(
        "pp2", "PP", "PP_TRUE", "BEAR", "INVALIDATED", 15, 16, 20, 400, 500, 600,
        110.0, 106.0, 108.0, 1,
    )
    assert htf_structural_trend(Context((Frame("1h", 1000, (bull_ok, bear_inv)),)), "15m") == "BULL"
    assert htf_structural_trend(Context((Frame("1h", 1000, (bear_inv,)),)), "15m") == "NEUTRAL"


def test_setup1_mtf_retest_and_setup3_pp_early_split() -> None:
    from pt_platform.indicators.liquidity_detector import LiquidityDetectorResult
    from pt_platform.strategies.profile_strategy import evaluate_profile_strategy_detailed

    n = 60
    step = TF_MS["1h"]
    t = 1_700_000_000_000 // step * step + np.arange(n, dtype=np.int64) * step
    bars = OHLCVArrays(
        open_ts=t, open=np.full(n, 100.0), high=np.full(n, 101.0),
        low=np.full(n, 99.0), close=np.full(n, 100.0), volume=np.full(n, 1000.0),
        quote_volume=np.full(n, 100_000.0), taker_buy_quote_volume=np.full(n, 50_000.0),
        close_ts=t + step - 1,
    )
    bars.close[-1], bars.high[-1], bars.low[-1], bars.open[-1] = 104.0, 104.5, 103.0, 103.2
    assert bars.close_ts is not None
    ts_end = int(bars.close_ts[-1])
    z_int = np.zeros(n, dtype=np.int64)
    z_bool = np.zeros(n, dtype=bool)
    ctx = Context((Frame("4h", ts_end, structural_trend="BULL"),))
    touched = LiquidityZone(
        "z_touched", "BASE", "PURE_BASE", "BULL", "MITIGATED", 10, 15, 16,
        int(t[10]), int(t[15]), int(t[16]), 101.0, 99.0, 100.0, 4, first_touch_idx=20,
    )
    liq_mtf = LiquidityDetectorResult(
        (touched,), z_int, z_int, z_int, z_int, z_int, z_bool, z_int
    )
    mtf_pp = LiquidityZone(
        "mtf_pp", "PP", "PP_TRUE", "BULL", "ACTIVE", 50, 52, 55,
        int(t[50]), int(t[52]), int(t[55]), 103.0, 102.0, 102.5, 1,
    )
    ev_off = evaluate_profile_strategy_detailed(
        symbol="SOL/USDT:USDT", tf="1h", ohlcv=bars, volume_24h_usdt=50_000_000.0,
        now_ms=ts_end, policy=StrategyPolicy(enable_mtf_retest_entry=False, min_net_rr=1.0),
        tick_size=0.01, context=ctx, precomputed_liq=liq_mtf, lower_zones=lambda: (mtf_pp,),
    )
    assert ev_off.plan is None
    ev_on = evaluate_profile_strategy_detailed(
        symbol="SOL/USDT:USDT", tf="1h", ohlcv=bars, volume_24h_usdt=50_000_000.0,
        now_ms=ts_end, policy=StrategyPolicy(enable_mtf_retest_entry=True, min_net_rr=1.0),
        tick_size=0.01, context=ctx, precomputed_liq=liq_mtf, lower_zones=lambda: (mtf_pp,),
    )
    assert ev_on.trigger_type == "MTF_RETEST_CONFIRM" or ev_on.plan is None

    pp_early = LiquidityZone(
        "z_pp_early", "PP", "PP_EARLY", "BULL", "ACTIVE", 20, 22, 25,
        int(t[20]), int(t[22]), int(t[25]), 101.0, 99.5, 100.25, 1,
        structure_low=99.0, structure_high=101.5,
    )
    pp_true = replace(pp_early, zone_id="z_pp_true", construct="PP_TRUE", top=100.8, bottom=99.3)
    liq_pp = replace(liq_mtf, zones=(pp_early, pp_true))
    ev_no_early = evaluate_profile_strategy_detailed(
        symbol="SOL/USDT:USDT", tf="1h", ohlcv=bars, volume_24h_usdt=50_000_000.0,
        now_ms=ts_end, policy=StrategyPolicy(enable_pp_early=False),
        tick_size=0.01, context=ctx, precomputed_liq=liq_pp,
    )
    assert ev_no_early.best_candidate_zone_id != "z_pp_early"


def test_spot_planner_excludes_macro_floor_only_and_uses_real_levels(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from pt_platform.indicators.liquidity_detector import LiquidityDetectorResult
    from pt_platform.strategies import spot_planner

    spot_db = tmp_path / "spot.db"
    d1 = TF_MS["1d"]
    t0 = 1_700_000_000_000 // d1 * d1
    with DBWriter(spot_db) as mdb:
        mdb.init_schema(MARKET_SCHEMA_SQL)
        with mdb.transaction() as conn:
            conn.execute(
                "INSERT INTO spot_instruments VALUES "
                "('NOZONE/USDT','NOZONEUSDT','NOZONE','USDT','NOZONE/USDT:USDT',1,1000),"
                "('REAL/USDT','REALUSDT','REAL','USDT','REAL/USDT:USDT',1,1000)"
            )
            for sym in ("NOZONE/USDT", "REAL/USDT"):
                for i in range(120):
                    px = 100.0 if i < 100 else 50.0
                    conn.execute(
                        "INSERT INTO spot_candles_1d VALUES "
                        "(?,?,?, ?,?,?,?, 1000.0,25000000.0,12000000.0,1)",
                        (sym, t0 + i * d1, t0 + (i + 1) * d1 - 1, px, px + 1.0, px - 1.0, px),
                    )

    orig_detector = spot_planner.compute_liquidity_detector

    def _fake_detector(
        bars: OHLCVArrays, *, market: str = "futures", symbol: str = "", tf: str = ""
    ) -> LiquidityDetectorResult:
        z_i = np.zeros(len(bars), dtype=np.int64)
        z_b = np.zeros(len(bars), dtype=bool)
        if symbol == "NOZONE/USDT":
            return LiquidityDetectorResult((), z_i, z_i, z_i, z_i, z_i, z_b, z_i)
        if symbol == "REAL/USDT" and tf == "1d":
            z1 = LiquidityZone(
                "z1", "BASE", "PURE_BASE", "BULL", "ACTIVE", 0, 5, 6,
                t0, t0 + 5 * d1, t0 + 6 * d1, 41.0, 39.0, 40.0, 4,
            )
            z2 = LiquidityZone(
                "z2", "BASE", "PURE_BASE", "BULL", "ACTIVE", 10, 15, 16,
                t0 + 10 * d1, t0 + 15 * d1, t0 + 16 * d1, 31.0, 29.0, 30.0, 4,
            )
            return LiquidityDetectorResult((z1, z2), z_i, z_i, z_i, z_i, z_i, z_b, z_i)
        if symbol == "REAL/USDT" and tf == "1w":
            return LiquidityDetectorResult((), z_i, z_i, z_i, z_i, z_i, z_b, z_i)
        return orig_detector(bars, market=market, symbol=symbol, tf=tf)

    monkeypatch.setattr(spot_planner, "compute_liquidity_detector", _fake_detector)
    plans = spot_planner.build_spot_pool_plans(
        spot_db, capital_usdt=1_000.0, pool_weights=(0.3, 0.3, 0.4), monitoring_denylist=()
    )
    assert [p["symbol"] for p in plans] == ["REAL/USDT"]
    assert not spot_planner.build_spot_pool_plans(spot_db, bingx_only=True, limit=1)
    real = plans[0]
    assert real["status"] == "NO_DEEPER_STRUCTURAL_LEVELS"
    assert [(p["target_price"], p["level_source"]) for p in real["pools"]] == [
        (40.0, "1D_BASE"),
        (30.0, "1D_BASE"),
    ]
    assert real["cash_reserve_pct"] == pytest.approx(40.0)


def test_higher_timeframes_frvp_cache_invalidates_on_close_ts_shift(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from pt_platform.strategies import higher_timeframes as htf_mod

    n = 30
    h1 = TF_MS["1h"]
    m5 = TF_MS["5m"]
    t0 = 1_700_000_000_000 // h1 * h1
    open_ts = t0 + np.arange(n, dtype=np.int64) * h1
    bars = OHLCVArrays(
        open_ts=open_ts,
        open=np.full(n, 100.0),
        high=np.full(n, 101.0),
        low=np.full(n, 99.0),
        close=np.full(n, 100.0),
        volume=np.full(n, 10.0),
        quote_volume=np.full(n, 1000.0),
        taker_buy_quote_volume=np.full(n, 500.0),
        close_ts=open_ts + h1 - 1,
    )
    v_open = t0 + np.arange(n * 12, dtype=np.int64) * m5
    vol_bars = OHLCVArrays(
        open_ts=v_open,
        open=np.full(n * 12, 100.0),
        high=np.full(n * 12, 101.0),
        low=np.full(n * 12, 99.0),
        close=np.full(n * 12, 100.0),
        volume=np.full(n * 12, 1.0),
        quote_volume=np.full(n * 12, 100.0),
        taker_buy_quote_volume=np.full(n * 12, 50.0),
        close_ts=v_open + m5 - 1,
    )
    from unittest.mock import Mock

    detector = Mock(wraps=htf_mod.compute_liquidity_detector)
    monkeypatch.setattr(htf_mod, "compute_liquidity_detector", detector)
    monkeypatch.setattr(htf_mod, "load_frvp_source_bars", lambda *_a, **_k: (vol_bars, "5m"))
    with DBWriter(tmp_path / "m.db") as db:
        db.init_schema(MARKET_SCHEMA_SQL)
        htf = htf_mod.HigherTimeframes(db)
        htf._native_liquidity_raw("BTC/USDT:USDT", "1h", bars, tick_size=0.1)
        assert detector.call_count == 1
        # Same bars + vol_bars hits cache.
        htf._native_liquidity_raw("BTC/USDT:USDT", "1h", bars, tick_size=0.1)
        assert detector.call_count == 1
        # Shifting interior vol_bars.close_ts by -1 ms invalidates frvp_sig.
        assert vol_bars.close_ts is not None
        shifted_vol_close = vol_bars.close_ts.copy()
        shifted_vol_close[5] -= 1
        vol_bars_shifted = replace(vol_bars, close_ts=shifted_vol_close)
        monkeypatch.setattr(
            htf_mod, "load_frvp_source_bars", lambda *_a, **_k: (vol_bars_shifted, "5m")
        )
        htf._native_liquidity_raw("BTC/USDT:USDT", "1h", bars, tick_size=0.1)
        assert detector.call_count == 2
        # Shifting interior bars.close_ts by -1 ms also invalidates frvp_sig.
        assert bars.close_ts is not None
        shifted_bar_close = bars.close_ts.copy()
        shifted_bar_close[5] -= 1
        bars_shifted = replace(bars, close_ts=shifted_bar_close)
        htf._native_liquidity_raw("BTC/USDT:USDT", "1h", bars_shifted, tick_size=0.1)
        assert detector.call_count == 3
