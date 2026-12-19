"""Closed-bar Profile entries. Other indicators never originate an order or a target."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from pt_platform.core.json_codec import dumps_str
from pt_platform.core.types import Direction, Timeframe, TradePlan
from pt_platform.indicators.common import OHLCVArrays
from pt_platform.indicators.divergences import DivergenceResult, compute_divergences, rsi_trendline
from pt_platform.indicators.liquidity_detector import (
    LiquidityDetectorResult,
    LiquidityZone,
    compute_liquidity_detector,
    current_accumulation,
)
from pt_platform.indicators.profile_context import course_factors, successive_lows
from pt_platform.strategies.common import (
    RejectionFunnel,
    StrategyCooldownTracker,
    StrategyEvaluation,
    StrategyPolicy,
    causal_24h_return_pct,
    check_stop_and_net_rr,
    compute_expires_at_ms,
    is_direction_allowed,
)
from pt_platform.strategies.higher_timeframes import Context

STRATEGY_NAME = "profile_strategy"
ALLOWED_TFS: tuple[Timeframe, ...] = ("15m", "1h", "4h", "1d")


@dataclass(frozen=True, slots=True)
class Target:
    price: float
    edge: float
    source: str
    tf: str
    zone_id: str


def structural_target(
    direction: Direction, entry: float, tf: str, zones: tuple[LiquidityZone, ...], context: Context
) -> Target | None:
    """Respect the first opposing structure, including its near edge before the POC."""
    sign = 1 if direction == "LONG" else -1
    targets: list[Target] = []
    for src, levels in [(tf, zones), *((f.tf, f.zones) for f in context.frames)]:
        for z in levels:
            if z.kind in ("WICK_REJECTION", "MICRO_BASE") or z.state not in (
                "ACTIVE",
                "TRAP",
                "DOUBLE_TRAP",
            ):
                continue
            if (z.direction == "BEAR") != (sign == 1):
                continue
            edge = z.bottom if sign == 1 else z.top
            if z.bottom <= entry <= z.top:
                edge = entry
            if sign * (edge - entry) < 0:
                continue
            source = "SAME_TF_POC" if src == tf else "HTF_POC"
            price = z.poc
            if z.kind == "PP":
                source, price = "PP", edge
            targets.append(Target(price, edge, source, src, z.zone_id))
    return min(targets, key=lambda t: (abs(t.edge - entry), abs(t.price - entry)), default=None)


def structural_stop(z: LiquidityZone, entry: float, policy: StrategyPolicy) -> float:
    bottom = min(z.bottom, z.structure_low if z.structure_low is not None else z.bottom)
    top = max(z.top, z.structure_high if z.structure_high is not None else z.top)
    buffer = 0.15 * (top - bottom)
    if z.direction == "BULL":
        return min(bottom - buffer, entry * (1 - policy.min_stop_pct))
    return max(top + buffer, entry * (1 + policy.min_stop_pct))


def _trend_block(
    direction: Direction,
    tf: Timeframe,
    ctx: Context,
    div: DivergenceResult,
    bars: OHLCVArrays,
    start: int,
    breaks: tuple[str, ...],
) -> tuple[str, str] | None:
    sign = 1 if direction == "LONG" else -1
    if ctx.missing:
        return "MISSING_HTF", "Нет закрытых свечей " + ", ".join(ctx.missing)
    if sign > 0 and (
        any(f.new_lows for f in ctx.frames) or (tf == "1d" and successive_lows(bars.low))
    ):
        return "DAILY_RECORD_LOW", "Два новых дневных минимума подряд в доступной истории"
    for f in ctx.frames:
        if f.trend == -sign:
            return "HTF_IMPULSE", f"Встречный импульс на {f.tf}"
    opposite = "HIDDEN_BULL" if sign < 0 else "HIDDEN_BEAR"
    if tf in ("15m", "1h") and any(
        s.kind == opposite and s.confirmed_idx >= len(bars) - 8 for s in div.signals
    ):
        return "HIDDEN_DIVERGENCE", "Встречная скрытая дивергенция на последних 8 свечах"
    last_break = next((v for v in reversed(breaks[start:]) if v.startswith("RSI_")), "")
    if last_break == ("RSI_TRENDLINE_BREAK_DOWN" if sign > 0 else "RSI_TRENDLINE_BREAK_UP"):
        return last_break, "Пробой трендовой RSI против входа после начала структуры"
    return None


def evaluate_profile_strategy_detailed(
    *,
    symbol: str,
    tf: Timeframe,
    ohlcv: OHLCVArrays,
    volume_24h_usdt: float,
    now_ms: int,
    policy: StrategyPolicy | None = None,
    cooldown: StrategyCooldownTracker | None = None,
    funnel: RejectionFunnel | None = None,
    context: Context | None = None,
    precomputed_liq: LiquidityDetectorResult | None = None,
    precomputed_div: DivergenceResult | None = None,
) -> StrategyEvaluation:
    def skip(code: str, detail: str, status: str = "WATCH", **kwargs: Any) -> StrategyEvaluation:
        if funnel and status in ("REJECTED", "COOLDOWN"):
            funnel.reject(code)
        return StrategyEvaluation(
            strategy=STRATEGY_NAME, status=status, reason_code=code, detail=detail, **kwargs
        )

    if tf not in ALLOWED_TFS:
        return skip("TF_NOT_ALLOWED", f"ТФ {tf} только для наблюдения", "NO_STRATEGY_TF")
    if len(ohlcv) < 30:
        return skip("INSUFFICIENT_BARS", "Недостаточно истории", "NO_SETUP")
    pol = policy or StrategyPolicy()
    liq = precomputed_liq or compute_liquidity_detector(ohlcv, symbol=symbol, tf=tf)
    div = precomputed_div or compute_divergences(ohlcv)
    ctx = context or Context(missing=("СТФ",))
    bars = ohlcv
    t = len(bars) - 1
    ts = int(bars.open_ts[t])
    close_ts = int(bars.close_ts[t]) if bars.close_ts is not None else None
    price = float(bars.close[t])
    move = causal_24h_return_pct(bars, tf)
    breaks = rsi_trendline(div.rsi, bars.close)
    box = current_accumulation(bars)
    candidates = [
        z
        for z in reversed(liq.zones)
        if z.state in ("ACTIVE", "DOUBLE_TRAP", "TRAP")
        and z.kind != "WICK_REJECTION"
        and z.first_touch_idx is None
        and (z.kind != "MICRO_BASE" or z.construct == "BASE_IN_BASE")
    ]
    range_target: Target | None = None
    if box and box.bottom <= price <= box.top:
        height = box.top - box.bottom
        pos = (price - box.bottom) / height
        if 0.2 < pos < 0.8:
            return skip(
                "RANGE_MIDDLE",
                "Цена в середине незавершённого накопления",
                observed={"position": pos},
                threshold={"edge": 0.2},
            )
        up = pos <= 0.2
        if not any(f.trend == (1 if up else -1) for f in ctx.frames):
            return skip("RANGE_NO_TREND", "Граница флэта без подтверждения тренда СТФ")
        if any(
            z.state == "CHOPPED"
            and (z.swept_idx or 0) >= box.start_idx
            and z.bottom <= box.top
            and z.top >= box.bottom
            for z in liq.zones
        ):
            return skip("CHOPPED", "Ждём выхода из нового накопления на распиленном уровне")
        start = int(bars.open_ts[box.start_idx])
        zone_id = f"futures:{symbol}:{tf}:RANGE:{start}:{'BULL' if up else 'BEAR'}"
        candidates = [
            LiquidityZone(
                zone_id,
                "RANGE",
                "RANGE_BOX",
                "BULL" if up else "BEAR",
                "ACTIVE",
                box.start_idx,
                t,
                t,
                start,
                ts,
                ts,
                box.top,
                box.bottom,
                box.bottom if up else box.top,
                box.touches,
            )
        ]
        opposite = box.top if up else box.bottom
        range_target = Target(opposite, opposite, "RANGE_EDGE", tf, zone_id)
    if not candidates:
        if any(ft.bar_idx == t for ft in liq.first_touch_events):
            return skip("FIRST_TOUCH", "Касание уже состоялось, повторно лимит не выставляем")
        return skip("NO_CANDIDATE_ZONES", "Нет свежей структуры", "NO_SETUP")
    best: StrategyEvaluation | None = None
    candidates.sort(key=lambda z: abs(price - z.poc))
    for z in candidates:
        direction: Direction = "LONG" if z.direction == "BULL" else "SHORT"
        sign = 1 if direction == "LONG" else -1
        entry = z.poc
        trigger = "RANGE_EDGE" if range_target else "BREAKOUT_LIMIT"
        fields: dict[str, Any] = dict(
            direction=direction, best_candidate_zone_id=z.zone_id, trigger_type=trigger
        )
        if not is_direction_allowed(
            direction=direction, volume_24h_usdt=volume_24h_usdt, policy=pol
        ):
            best = best or skip(
                "SHORT_LOW_VOL", "Недостаточный или устаревший объём за 24ч", "REJECTED", **fields
            )
            continue
        if (
            sign > 0
            and move is not None
            and move <= -pol.max_countertrend_drop_pct
            and not (t >= z.confirmed_idx + 2 and min(bars.close[-2:]) > z.top)
        ):
            best = best or skip("FALLING_KNIFE", "Нет удержания после обвала", **fields)
            continue
        block = _trend_block(direction, tf, ctx, div, bars, z.start_idx, breaks)
        if block:
            best = best or skip(*block, **fields)
            continue
        if not range_target:
            if (sign > 0 and price <= z.top) or (sign < 0 and price >= z.bottom):
                best = best or skip("INSIDE_STRUCTURE", "Нет выхода за границу структуры", **fields)
                continue
            if any(
                other.direction == z.direction
                and other.kind in ("BASE", "RANGE")
                and other.start_ts <= z.start_ts <= other.end_ts
                and other.bottom <= entry <= other.top
                for f in ctx.frames
                for other in f.zones
            ):
                best = best or skip(
                    "HTF_STRUCTURE", "Эта структура относится к старшему ТФ", **fields
                )
                continue
        if sign * (price - entry) <= 0 or abs(price - entry) > 2 * (z.top - z.bottom):
            best = best or skip("ZONE_TOO_FAR", "Ждём подхода к уровню", **fields)
            continue
        sl = structural_stop(z, entry, pol)
        if (sign > 0 and bars.low[t] <= sl) or (sign < 0 and bars.high[t] >= sl):
            best = best or skip(
                "INVALIDATED_WICK", "Свеча пробила уровень стопа", "REJECTED", **fields
            )
            continue
        target = structural_target(direction, entry, tf, liq.zones, ctx)
        if range_target and (
            not target or abs(target.edge - entry) > abs(range_target.edge - entry)
        ):
            target = range_target
        if not target:
            best = best or skip(
                "NO_STRUCTURE_TARGET", "Нет встречного структурного уровня", **fields
            )
            continue
        risk = abs(entry - sl)
        edge_r = abs(target.edge - entry) / risk
        fields.update(nearest_obstacle_price=target.edge, nearest_obstacle_r=edge_r)
        checks: dict[str, Any] = dict(
            direction=direction, entry_price=entry, sl_price=sl, is_maker=True, policy=pol
        )
        ok, stop, rr = check_stop_and_net_rr(tp_price=target.price, **checks)
        if not pol.min_stop_pct - 1e-12 <= stop <= pol.max_stop_pct:
            best = best or skip(
                "STOP_OR_RR",
                "Стоп за структурой вне допуска",
                "REJECTED",
                observed={"stop_pct": stop * 100},
                **fields,
            )
            continue
        if (
            pol.reject_near_obstacle
            and not check_stop_and_net_rr(tp_price=target.edge, **checks)[0]
        ):
            best = best or skip(
                "NEAR_OBSTACLE",
                "Встречная зона слишком близко",
                "REJECTED",
                threshold={"min_net_rr": pol.min_net_rr},
                **fields,
            )
            continue
        if (
            not ok
            or sign * (target.price - price) <= 0
            or abs(target.price - entry) > pol.max_far_target_r * risk
        ):
            best = best or skip(
                "TARGET_OUT_OF_RANGE",
                "Цель вне допустимого диапазона",
                observed={"net_rr": rr, "target": target.price},
                **fields,
            )
            continue
        if cooldown:
            allowed, linked, remaining = cooldown.check_cooldown(
                symbol=symbol,
                strategy=STRATEGY_NAME,
                direction=direction,
                now_ms=now_ms,
                tf=tf,
                zone_id=z.zone_id,
                trigger_type=trigger,
                cooldown_ms=pol.cooldown_ms,
            )
            if not allowed:
                return skip(
                    "COOLDOWN",
                    "Уровень уже в работе",
                    "COOLDOWN",
                    linked_plan_id=linked,
                    cooldown_remaining_ms=remaining,
                    **fields,
                )
        scale = 0.5 if tf in ("15m", "1h") else 1.0
        setup = (
            z.state
            if z.state in ("TRAP", "DOUBLE_TRAP")
            else ("PP" if z.kind == "PP" else "RANGE" if z.kind == "RANGE" else z.construct)
        )
        origin = "RANGE_EDGE" if range_target else "PP" if z.kind == "PP" else "FRVP_POC"
        ma = course_factors(bars.close)
        meta = dict(
            policy_version="profile-2026",
            setup_type=setup,
            entry_origin=origin,
            setup_class="AUTO_LIMIT",
            risk_scale=scale,
            zone_id=z.zone_id,
            kind=z.kind,
            structure=z.construct,
            state=z.state,
            trigger_type=trigger,
            tp_source=target.source,
            target_source=target.source,
            target_tf=target.tf,
            target_zone_id=target.zone_id,
            nearest_obstacle_price=target.edge,
            nearest_obstacle_r=edge_r,
            tp1_price=entry + sign * risk,
            net_rr=round(rr, 3),
            stop_pct=round(stop * 100, 3),
            bb_squeeze=bool(ma.squeeze[t]),
            ma_confluence=[
                name
                for name, value in (("MA200", ma.ma200[t]), ("EMA200", ma.ema200[t]))
                if z.bottom <= value <= z.top
            ],
        )
        reason = f"{origin} · {setup} · цель {target.tf} · стоп {stop * 100:.2f}% · R:R {rr:.2f}"
        pid = TradePlan.make_plan_id(
            symbol=symbol, tf=tf, strategy=STRATEGY_NAME, strategy_bar_ts=ts, direction=direction
        )
        plan = TradePlan(
            plan_id=pid,
            symbol=symbol,
            tf=tf,
            strategy=STRATEGY_NAME,
            strategy_bar_ts=ts,
            direction=direction,
            entry_mode="POST_ONLY",
            entry_price=entry,
            sl_price=sl,
            tp_price=target.price,
            created_at_ms=now_ms,
            expires_at_ms=compute_expires_at_ms(ts, tf, close_ts),
            risk_scale=scale,
            reason=reason,
            meta_json=dumps_str(meta),
        )
        return StrategyEvaluation(
            strategy=STRATEGY_NAME,
            status="PLAN_FORMED",
            reason_code="PLAN_FORMED",
            linked_plan_id=pid,
            detail=reason,
            plan=plan,
            observed={"stop_pct": stop * 100, "net_rr": rr},
            **fields,
        )
    assert best is not None
    return best
