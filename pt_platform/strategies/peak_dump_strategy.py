"""Strategy 2 — «Peak & Dump» (`15m / 30m` mean-reversion exhaustion).

Rules (Wave 2 — Q1, Q5):
- Strictly causal per-bar OI freshness (scalar `oi_fresh` removed).
- Trades only GOLDEN (|grade|=2, 0.75R) and SNIPER (|grade|=3, 1.0R) signals.
- Always returns a structured `StrategyEvaluation` for transparent DecisionTrace.
"""

from __future__ import annotations

from pt_platform.core.json_codec import dumps_str
from pt_platform.core.types import Direction, Timeframe, TradePlan
from pt_platform.indicators.common import OHLCVArrays, atr_wilder
from pt_platform.indicators.liq_heatmap import HeatmapResult, compute_liq_heatmap
from pt_platform.indicators.liquidity_detector import (
    LiquidityDetectorResult,
    LiquidityZone,
    compute_liquidity_detector,
)
from pt_platform.indicators.peak_dump import PeakDumpResult, compute_peak_dump
from pt_platform.strategies.common import (
    RejectionFunnel,
    StrategyCooldownTracker,
    StrategyEvaluation,
    StrategyPolicy,
    causal_24h_return_pct,
    check_stop_and_net_rr,
    compute_expires_at_ms,
    is_direction_allowed,
    ordered_obstacles,
)

STRATEGY_NAME = "peak_dump_strategy"
ALLOWED_TFS: tuple[Timeframe, ...] = ("15m", "30m")

_MAX_STOP_PREV_ATR: dict[Timeframe, float] = {
    "15m": 2.2,
    "30m": 1.9,
}


def evaluate_peak_dump_strategy_detailed(
    *,
    symbol: str,
    tf: Timeframe,
    ohlcv: OHLCVArrays,
    volume_24h_usdt: float,
    now_ms: int,
    policy: StrategyPolicy | None = None,
    cooldown: StrategyCooldownTracker | None = None,
    funnel: RejectionFunnel | None = None,
    target_atr_mult: float = 2.0,
    precomputed_pd: PeakDumpResult | None = None,
    precomputed_liq: LiquidityDetectorResult | None = None,
    precomputed_hm: HeatmapResult | None = None,
    daily_zones: tuple[LiquidityZone, ...] = (),
) -> StrategyEvaluation:
    """Evaluate closed bar `n-1` of 15m/30m and ALWAYS return a structured StrategyEvaluation."""
    if tf not in ALLOWED_TFS:
        return StrategyEvaluation(
            strategy=STRATEGY_NAME,
            status="NO_STRATEGY_TF",
            reason_code="TF_NOT_ALLOWED",
            observed={"tf": tf},
            threshold={"allowed_tfs": list(ALLOWED_TFS)},
            detail=f"ТФ {tf} не используется стратегией ({'/'.join(ALLOWED_TFS)})",
        )
    if len(ohlcv) < 30:
        return StrategyEvaluation(
            strategy=STRATEGY_NAME,
            status="NO_SETUP",
            reason_code="INSUFFICIENT_BARS",
            observed={"bars": len(ohlcv)},
            threshold={"min_bars": 30},
            detail=f"Недостаточно истории: {len(ohlcv)}/30 баров",
        )

    pol = policy or StrategyPolicy()
    atr = atr_wilder(ohlcv.high, ohlcv.low, ohlcv.close, period=14)
    pd_res = precomputed_pd if precomputed_pd is not None else compute_peak_dump(ohlcv)

    last_idx = len(ohlcv) - 1
    code = int(pd_res.grade_code[last_idx])
    z_val = round(float(pd_res.z_dev[last_idx]), 2)
    v_val = round(float(pd_res.v_spike[last_idx]), 2)
    if code == 0:
        return StrategyEvaluation(
            strategy=STRATEGY_NAME,
            status="NO_SETUP",
            reason_code="NO_PEAK_DUMP_EVENT",
            observed={"z_dev": z_val, "v_spike": v_val},
            detail=f"Нет экстремума истощения (Z={z_val:+.2f}, V={v_val:.1f}x)",
        )
    direction: Direction = "LONG" if code > 0 else "SHORT"
    if abs(code) < 2:
        return StrategyEvaluation(
            strategy=STRATEGY_NAME,
            status="WATCH",
            reason_code="DIAMOND_ONLY",
            direction=direction,
            observed={"grade": "DIAMOND", "z_dev": z_val, "v_spike": v_val},
            threshold={"min_grade": "GOLDEN"},
            detail=f"Только грейд DIAMOND (Z={z_val:+.2f}, V={v_val:.1f}x); вход от GOLDEN",
        )

    if not is_direction_allowed(
        direction=direction,
        volume_24h_usdt=volume_24h_usdt,
        policy=pol,
    ):
        if funnel is not None:
            funnel.reject("SHORT_LOW_VOL")
        return StrategyEvaluation(
            strategy=STRATEGY_NAME,
            status="REJECTED",
            reason_code="SHORT_LOW_VOL",
            direction=direction,
            observed={"volume_24h_usdt": round(volume_24h_usdt, 2)},
            threshold={"min_short_volume_24h_usdt": pol.min_short_volume_24h_usdt},
            detail="SHORT заблокирован: объём 24ч ниже порога или устарел",
        )

    prev_atr = float(atr[last_idx - 1])
    atr_val = float(atr[last_idx])
    if prev_atr <= 1e-12 or atr_val <= 1e-12:
        return StrategyEvaluation(
            strategy=STRATEGY_NAME,
            status="NO_SETUP",
            reason_code="INVALID_ATR",
            detail="Нулевой ATR на закрытом баре",
        )

    bar_high = float(ohlcv.high[last_idx])
    bar_low = float(ohlcv.low[last_idx])
    bar_close = float(ohlcv.close[last_idx])
    bar_ts = int(ohlcv.open_ts[last_idx])
    bar_close_ts = int(ohlcv.close_ts[last_idx]) if ohlcv.close_ts is not None else None

    if direction == "LONG":
        entry_price = min(bar_close, bar_low + 0.35 * (bar_high - bar_low))
        sl_price = bar_low - 0.25 * prev_atr
        tp_price = entry_price + target_atr_mult * prev_atr
    else:
        entry_price = max(bar_close, bar_high - 0.35 * (bar_high - bar_low))
        sl_price = bar_high + 0.25 * prev_atr
        tp_price = entry_price - target_atr_mult * prev_atr

    max_mult = _MAX_STOP_PREV_ATR[tf]
    stop_atr = abs(entry_price - sl_price) / prev_atr
    if stop_atr >= max_mult:
        if funnel is not None:
            funnel.reject("WIDE_CANDLE")
        return StrategyEvaluation(
            strategy=STRATEGY_NAME,
            status="REJECTED",
            reason_code="WIDE_CANDLE",
            direction=direction,
            observed={"stop_atr": round(stop_atr, 2)},
            threshold={"max_stop_atr": max_mult},
            detail=f"Аномально широкая свеча: стоп {stop_atr:.2f} ATR >= {max_mult:.1f} ATR",
        )

    day_return = causal_24h_return_pct(ohlcv, tf)
    if (
        direction == "LONG"
        and day_return is not None
        and day_return <= -pol.max_countertrend_drop_pct
    ):
        held = all(
            ohlcv.close[i] > ohlcv.close[i - 1] and ohlcv.low[i] >= ohlcv.low[i - 1]
            for i in (-2, -1)
        )
        if not held:
            return StrategyEvaluation(
                strategy=STRATEGY_NAME,
                status="WATCH",
                reason_code="FALLING_KNIFE",
                direction=direction,
                observed={"return_24h_pct": day_return, "held": False},
                threshold={
                    "hold_bars": 2,
                    "max_countertrend_drop_pct": pol.max_countertrend_drop_pct,
                },
                detail="Нет двух подтверждённых свечей удержания после обвала",
            )
    liq = precomputed_liq or compute_liquidity_detector(ohlcv, symbol=symbol, tf=tf)
    hm = precomputed_hm or compute_liq_heatmap(ohlcv)
    obstacles = ordered_obstacles(
        direction=direction,
        entry_price=entry_price,
        risk=abs(entry_price - sl_price),
        zones=liq.zones + daily_zones,
        high_heatmap_prices=[b.price for b in hm.bands if b.state == "ACTIVE" and b.tier == "HIGH"],
    )
    nearest = obstacles[0][0] if obstacles else None
    distance = obstacles[0][2] if obstacles else None
    if nearest is not None and distance is not None:
        if (
            pol.reject_near_obstacle
            and not check_stop_and_net_rr(
                direction=direction,
                entry_price=entry_price,
                sl_price=sl_price,
                tp_price=nearest,
                is_maker=True,
                policy=pol,
            )[0]
            and pol.min_stop_pct <= abs(entry_price - sl_price) / entry_price <= pol.max_stop_pct
        ):
            if funnel is not None:
                funnel.reject("NEAR_OBSTACLE")
            return StrategyEvaluation(
                strategy=STRATEGY_NAME,
                status="REJECTED",
                reason_code="NEAR_OBSTACLE",
                direction=direction,
                nearest_obstacle_price=nearest,
                nearest_obstacle_r=distance,
                observed={"nearest_obstacle_price": nearest, "nearest_obstacle_r": distance},
                threshold={"min_net_rr": pol.min_net_rr},
                detail=f"Препятствие на {nearest:.8g} ({distance:.2f}R до комиссий)",
            )
        if abs(nearest - entry_price) < abs(tp_price - entry_price):
            tp_price = nearest

    ok, stop_pct, net_rr = check_stop_and_net_rr(
        direction=direction,
        entry_price=entry_price,
        sl_price=sl_price,
        tp_price=tp_price,
        is_maker=True,
        policy=pol,
    )
    if not ok:
        if funnel is not None:
            funnel.reject("STOP_OR_RR")
        return StrategyEvaluation(
            strategy=STRATEGY_NAME,
            status="REJECTED",
            reason_code="STOP_OR_RR",
            direction=direction,
            observed={"stop_pct": round(stop_pct * 100.0, 2), "net_rr": round(net_rr, 2)},
            threshold={
                "min_stop_pct": round(pol.min_stop_pct * 100.0, 2),
                "max_stop_pct": round(pol.max_stop_pct * 100.0, 2),
                "min_net_rr": pol.min_net_rr,
            },
            detail="Стоп-лосс вне [0.5%..7%] или чистый R:R ниже порога",
        )

    if cooldown is not None:
        cd_ok, linked_pid, rem_ms = cooldown.check_cooldown(
            symbol=symbol,
            strategy=STRATEGY_NAME,
            direction=direction,
            now_ms=now_ms,
            tf=tf,
            cooldown_ms=pol.cooldown_ms,
        )
        if not cd_ok:
            if funnel is not None:
                funnel.reject("COOLDOWN")
            return StrategyEvaluation(
                strategy=STRATEGY_NAME,
                status="COOLDOWN",
                reason_code="COOLDOWN",
                direction=direction,
                linked_plan_id=linked_pid,
                cooldown_remaining_ms=rem_ms,
                detail=f"Активен кулдаун Peak & Dump ({rem_ms // 60_000} мин.)",
            )

    grade_lbl = "SNIPER" if abs(code) == 3 else "GOLDEN"
    plan_id = TradePlan.make_plan_id(
        symbol=symbol,
        tf=tf,
        strategy=STRATEGY_NAME,
        strategy_bar_ts=bar_ts,
        direction=direction,
    )
    risk_scale = 1.0 if abs(code) == 3 else 0.75
    meta = {
        "grade": grade_lbl,
        "setup_class": "AUTO_LIMIT",
        "tp1_price": round(entry_price + (entry_price - sl_price), 8),
        "nearest_obstacle_price": nearest,
        "nearest_obstacle_r": distance,
        "far_cluster": nearest
        if distance is not None and distance > pol.max_far_target_r
        else None,
        "z_dev": z_val,
        "v_spike": v_val,
        "stop_pct": round(stop_pct * 100.0, 3),
        "net_rr": round(net_rr, 3),
    }
    reason = (
        f"Peak&Dump {grade_lbl} (Z={z_val:+.2f}, V={v_val:.1f}x) · "
        f"стоп {stop_pct * 100:.2f}%, чистый R:R {net_rr:.2f}"
    )
    plan = TradePlan(
        plan_id=plan_id,
        symbol=symbol,
        tf=tf,
        strategy=STRATEGY_NAME,
        strategy_bar_ts=bar_ts,
        direction=direction,
        entry_mode="POST_ONLY",
        entry_price=round(entry_price, 8),
        sl_price=round(sl_price, 8),
        tp_price=round(tp_price, 8),
        created_at_ms=now_ms,
        expires_at_ms=compute_expires_at_ms(bar_ts, tf, bar_close_ts=bar_close_ts),
        risk_scale=risk_scale,
        reason=reason,
        meta_json=dumps_str(meta),
    )
    return StrategyEvaluation(
        strategy=STRATEGY_NAME,
        status="PLAN_FORMED",
        reason_code="PLAN_FORMED",
        nearest_obstacle_price=nearest,
        nearest_obstacle_r=distance,
        direction=direction,
        observed={"grade": grade_lbl, "z_dev": z_val, "v_spike": v_val},
        linked_plan_id=plan_id,
        detail=reason,
        plan=plan,
    )


def evaluate_peak_dump_strategy(
    *,
    symbol: str,
    tf: Timeframe,
    ohlcv: OHLCVArrays,
    volume_24h_usdt: float,
    now_ms: int,
    policy: StrategyPolicy | None = None,
    cooldown: StrategyCooldownTracker | None = None,
    funnel: RejectionFunnel | None = None,
    target_atr_mult: float = 2.0,
    precomputed_pd: PeakDumpResult | None = None,
) -> TradePlan | None:
    """Evaluate closed bar `n-1` of 15m/30m for GOLDEN/SNIPER Peak & Dump TradePlan."""
    return evaluate_peak_dump_strategy_detailed(
        symbol=symbol,
        tf=tf,
        ohlcv=ohlcv,
        volume_24h_usdt=volume_24h_usdt,
        now_ms=now_ms,
        policy=policy,
        cooldown=cooldown,
        funnel=funnel,
        target_atr_mult=target_atr_mult,
        precomputed_pd=precomputed_pd,
    ).plan
