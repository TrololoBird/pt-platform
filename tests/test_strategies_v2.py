"""Unit tests for Stage 3 v2 strategies: P0.3 first-touch vs breakout, per-leg fees, registry."""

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
    # Bar 33: FIRST TOUCH into base top (100.5) with bullish reaction
    o[33], c[33], h[33], lo[33] = 101.2, 101.8, 102.0, 100.4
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
