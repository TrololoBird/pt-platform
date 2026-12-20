"""Closed-bar Profile entries. Other indicators never originate an order or a target."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, replace
from typing import Any

from pt_platform.core.json_codec import dumps_str
from pt_platform.core.types import Direction, Timeframe, TradePlan
from pt_platform.indicators.common import OHLCVArrays, atr_wilder
from pt_platform.indicators.divergences import DivergenceResult, compute_divergences
from pt_platform.indicators.liquidity_detector import (
    LiquidityDetectorResult,
    LiquidityZone,
    compute_liquidity_detector,
    current_accumulation,
)
from pt_platform.indicators.profile_context import course_factors, ma_confluence, successive_lows
from pt_platform.strategies.common import (
    RejectionFunnel,
    StrategyCooldownTracker,
    StrategyEvaluation,
    StrategyPolicy,
    causal_24h_return_pct,
    check_stop_and_net_rr,
    compute_expires_at_ms,
    is_direction_allowed,
    profile_policy,
    stop_too_few_ticks,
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
    direction: Direction,
    entry: float,
    tf: str,
    zones: tuple[LiquidityZone, ...],
    context: Context,
    *,
    stop: float | None = None,
    close: float | None = None,
    maker: bool = True,
    policy: StrategyPolicy | None = None,
) -> Target | None:
    """Rank actual exit prices. Keep the closest obstacle for diagnostics if none qualifies."""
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
            # A shallow edge test blocks a second entry, but an active base
            # can still offer an untouched POC. A PP targets its edge itself.
            if z.first_touch_idx is not None and (
                z.kind == "PP"
                or z.deepest_contact is None
                or sign * (z.poc - z.deepest_contact) <= 0
            ):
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
    targets.sort(key=lambda t: (abs(t.price - entry), abs(t.edge - entry)))
    if stop is not None and close is not None and policy is not None:
        for target in targets:
            if target.edge == entry or sign * (target.price - close) <= 0:
                continue
            if abs(target.price - entry) > policy.max_far_target_r * abs(entry - stop):
                continue
            ok, _, _ = check_stop_and_net_rr(
                direction=direction,
                entry_price=entry,
                sl_price=stop,
                tp_price=target.price,
                is_maker=maker,
                policy=policy,
            )
            if ok:
                return target
    return targets[0] if targets else None


def structural_stop(z: LiquidityZone) -> float:
    bottom = min(z.bottom, z.structure_low if z.structure_low is not None else z.bottom)
    top = max(z.top, z.structure_high if z.structure_high is not None else z.top)
    buffer = 0.15 * (top - bottom)
    return bottom - buffer if z.direction == "BULL" else top + buffer


def _protected_zone(
    zone: LiquidityZone,
    entry: float,
    ceiling: float,
    zones: tuple[LiquidityZone, ...],
    ctx: Context,
    price_precision: int = 8,
) -> tuple[LiquidityZone, str | None]:
    """Keep the native POC and size the stop from the enclosing or adjacent structure."""
    bull = zone.direction == "BULL"
    active = [
        (src, other)
        for src, levels in [("", zones), *((f.tf, f.zones) for f in ctx.frames)]
        for other in levels
        if other.zone_id != zone.zone_id
        and other.direction == zone.direction
        and other.kind in ("BASE", "RANGE", "PP")
        and other.state in ("ACTIVE", "DOUBLE_TRAP", "TRAP")
    ]
    parent = min(
        (
            (src, other)
            for src, other in active
            if src and other.kind != "PP" and other.bottom <= zone.bottom and zone.top <= other.top
        ),
        key=lambda pair: (pair[0] != "1h", pair[1].top - pair[1].bottom),
        default=None,
    )
    outer = zone
    label = None
    if parent:
        tf, level = parent
        label = f"{tf} POC {level.poc:.{price_precision}f}"
        outer = replace(
            zone,
            structure_low=min(
                zone.structure_low or zone.bottom, level.structure_low or level.bottom
            ),
            structure_high=max(zone.structure_high or zone.top, level.structure_high or level.top),
        )
    if zone.construct == "BASE_PLUS_BASE":
        guards = [
            other
            for _, other in active
            if other.first_touch_idx is None
            and (other.top <= zone.bottom if bull else other.bottom >= zone.top)
        ]
        guards.sort(key=lambda other: -other.top if bull else other.bottom)
        for guard in guards:
            protected = replace(
                outer,
                structure_low=min(
                    outer.structure_low or outer.bottom, guard.structure_low or guard.bottom
                ),
                structure_high=max(
                    outer.structure_high or outer.top, guard.structure_high or guard.top
                ),
            )
            if abs(entry - structural_stop(protected)) <= entry * (ceiling + 1e-12):
                return protected, label
    return outer, label


def _trend_block(
    direction: Direction,
    tf: Timeframe,
    ctx: Context,
    div: DivergenceResult,
    bars: OHLCVArrays,
    reversal: bool = False,
    market: bool = False,
) -> tuple[str, str] | None:
    sign = 1 if direction == "LONG" else -1
    if ctx.missing:
        return "MISSING_HTF", "Нет закрытых свечей " + ", ".join(ctx.missing)
    if (
        sign > 0
        and not reversal
        and (any(f.new_lows for f in ctx.frames) or (tf == "1d" and successive_lows(bars.low)))
    ):
        return "ATL_FALLING_KNIFE", "Два новых дневных минимума подряд без разворотного ПП"
    for f in ctx.frames:
        if (
            f.trend == -sign
            and f.tf != tf
            and ((tf in ("15m", "1h") and f.tf in ("1h", "4h")) or (market and f.tf == "1d"))
        ):
            return (
                "HTF_COUNTER_IMPULSE",
                f"Встречный импульс {f.tf} за 3 бара {f.displacement_atr:+.2f} ATR (порог 1.5)",
            )
    opposite = "BULL" if sign < 0 else "BEAR"
    for signal in reversed(div.signals):
        if signal.kind.endswith(opposite) and signal.confirmed_idx >= len(bars) - 8:
            code = "HIDDEN_DIVERGENCE" if signal.kind.startswith("HIDDEN") else "COUNTER_DIVERGENCE"
            return code, f"Встречная {signal.kind} {signal.metric} за последние 8 свечей"
    return None


def _local_impulse(bars: OHLCVArrays, sign: int, atr: float, disb: float | None) -> bool:
    move = sign * float(bars.close[-4] - bars.close[-1])
    series = all(sign * (c - o) < 0 for c, o in zip(bars.close[-3:], bars.open[-3:], strict=True))
    breakout = (
        bars.close[-1] < min(bars.low[-11:-1])
        if sign > 0
        else bars.close[-1] > max(bars.high[-11:-1])
    )
    return bool(
        (series or breakout)
        and move > 0
        and (
            move >= 1.5 * atr or disb is None or sign * disb <= -65 or (breakout and abs(disb) < 5)
        )
    )


def intermediate_target(
    target: Target,
    entry: float,
    price: float,
    risk: float,
    sign: int,
    lower: tuple[LiquidityZone, ...],
) -> tuple[float | None, str | None]:
    """Only structural prices strictly between the market and the final objective."""
    levels = [(target.edge, target.zone_id)]
    levels.extend(
        (z.poc, z.zone_id)
        for z in lower
        if z.kind in ("BASE", "PP")
        and z.first_touch_idx is None
        and z.state in ("ACTIVE", "TRAP", "DOUBLE_TRAP")
        and (z.direction == "BEAR") == (sign > 0)
    )
    valid = [
        (p, key)
        for p, key in levels
        if sign * (p - entry) >= risk and sign * (p - price) > 0 and sign * (target.price - p) > 0
    ]
    if not valid:
        return None, None
    return min(valid, key=lambda item: abs(item[0] - entry))


def evaluate_profile_strategy_detailed(
    *,
    symbol: str,
    tf: Timeframe,
    ohlcv: OHLCVArrays,
    volume_24h_usdt: float,
    now_ms: int,
    policy: StrategyPolicy | None = None,
    tick_size: float = 0.0,
    price_precision: int = 8,
    cooldown: StrategyCooldownTracker | None = None,
    funnel: RejectionFunnel | None = None,
    context: Context | None = None,
    precomputed_liq: LiquidityDetectorResult | None = None,
    precomputed_div: DivergenceResult | None = None,
    disbalance: float | None = None,
    lower_zones: Callable[[], tuple[LiquidityZone, ...]] | None = None,
) -> StrategyEvaluation:
    def skip(code: str, detail: str, status: str = "WATCH", **kwargs: Any) -> StrategyEvaluation:
        if parent := kwargs.pop("parent", None):
            detail += f" · внешняя структура {parent}"
        if funnel and status in ("REJECTED", "COOLDOWN"):
            funnel.reject(code)
        return StrategyEvaluation(
            strategy=STRATEGY_NAME, status=status, reason_code=code, detail=detail, **kwargs
        )

    if tf not in ALLOWED_TFS:
        return skip("TF_NOT_ALLOWED", f"ТФ {tf} только для наблюдения", "NO_STRATEGY_TF")
    if len(ohlcv) < 30:
        return skip("INSUFFICIENT_BARS", "Недостаточно истории", "NO_SETUP")
    pol = profile_policy(tf, policy)
    floor, ceiling = pol.min_stop_pct, pol.max_stop_pct
    liq = precomputed_liq or compute_liquidity_detector(ohlcv, symbol=symbol, tf=tf)
    div = precomputed_div or compute_divergences(ohlcv)
    ctx = context or Context(missing=("СТФ",))
    bars = ohlcv
    t = len(bars) - 1
    ts = int(bars.open_ts[t])
    close_ts = int(bars.close_ts[t]) if bars.close_ts is not None else None
    price = float(bars.close[t])
    move = causal_24h_return_pct(bars, tf)
    atr = atr_wilder(bars.high, bars.low, bars.close)
    if disbalance is None:
        from pt_platform.indicators.disbalance_zones import compute_disbalance_zones

        disbalance = float(compute_disbalance_zones(bars).score[-1])
    just_exited = any(
        z.confirmed_idx == t and z.kind in ("BASE", "MICRO_BASE", "RANGE") for z in liq.zones
    )
    box = None if just_exited else current_accumulation(bars)
    candidates = [
        z
        for z in reversed(liq.zones)
        if z.state in ("ACTIVE", "DOUBLE_TRAP", "TRAP")
        and z.kind != "WICK_REJECTION"
        and z.first_touch_idx is None
        and (z.kind != "MICRO_BASE" or z.construct != "PURE_BASE")
    ]
    # The event retains the fresh zone even if this close just mitigated it.
    reactions: set[str] = set()
    if tf in ("15m", "1h", "4h"):
        for event in reversed(liq.first_touch_events):
            if event.bar_idx != t:
                break
            z = event.zone
            if (
                z.kind == "WICK_REJECTION"
                or z.construct == "PP_EARLY"
                or (z.kind == "MICRO_BASE" and z.construct == "PURE_BASE")
            ):
                continue
            bull = z.direction == "BULL"
            mid = (bars.high[t] + bars.low[t]) / 2
            if (
                price > z.bottom and (price > mid or price > bars.open[t])
                if bull
                else price < z.top and (price < mid or price < bars.open[t])
            ):
                candidates.append(z)
                reactions.add(z.zone_id)
    range_target: Target | None = None
    if box and box.bottom <= price <= box.top:
        height = box.top - box.bottom
        pos = (price - box.bottom) / height
        if 0.2 < pos < 0.8:
            return skip(
                "RANGE_MIDDLE",
                "Цена в середине незавершённого накопления",
                observed={
                    "position": pos,
                    "range_top": box.top,
                    "range_bottom": box.bottom,
                    "range_start_ts": int(bars.open_ts[box.start_idx]),
                },
                threshold={"edge": 0.2},
            )
        # A closed breakout remains a POC setup even while a new flat forms nearby.
        confirmed = [
            z
            for z in candidates
            if z.zone_id in reactions
            or (z.kind == "BASE" and (price > z.top if z.direction == "BULL" else price < z.bottom))
        ]
        if confirmed:
            candidates = confirmed
        else:
            up = pos <= 0.2

            if any(
                z.state == "CHOPPED"
                and (z.swept_idx or 0) >= box.start_idx
                and z.bottom <= box.top
                and z.top >= box.bottom
                for z in liq.zones
            ):
                return skip("CHOPPED", "Ждём выхода из нового накопления на распиленном уровне")
            # No tradable POC before the range exits. Only previously confirmed
            # structures at this edge can originate a limit.
            candidates = [
                z
                for z in candidates
                if (z.direction == "BULL") == up
                and abs(z.poc - (box.bottom if up else box.top)) <= 0.2 * height
            ]
            if not candidates:
                return skip(
                    "WAIT_REACTION",
                    "У границы нет подтверждённой свежей структуры",
                    observed={
                        "position": pos,
                        "range_top": box.top,
                        "range_bottom": box.bottom,
                        "range_start_ts": int(bars.open_ts[box.start_idx]),
                    },
                    threshold={"edge": 0.2},
                )
            opposite = box.top if up else box.bottom
            range_target = Target(
                opposite,
                opposite,
                "RANGE_EDGE",
                tf,
                f"futures:{symbol}:{tf}:RANGE:{bars.open_ts[box.start_idx]}:{ts}",
            )
    if not candidates:
        if any(z.state == "CHOPPED" and z.bottom <= price <= z.top for z in liq.zones):
            return skip("CHOPPED", "Уровень распиливается, ждём выхода из нового накопления")
        if any(
            z.first_touch_idx is not None or z.kind == "WICK_REJECTION" or z.state == "MITIGATED"
            for z in liq.zones
        ):
            return skip("WAIT_REACTION", "Ждём подтверждённой реакции, повторный лимит запрещён")
        return skip("NO_CANDIDATE_ZONES", "Нет свежей структуры", "NO_SETUP")
    best: StrategyEvaluation | None = None
    candidates.sort(key=lambda z: (z.zone_id not in reactions, abs(price - z.poc)))
    for z in candidates:
        direction: Direction = "LONG" if z.direction == "BULL" else "SHORT"
        sign = 1 if direction == "LONG" else -1
        market = z.zone_id in reactions
        mode = "MARKET_REACTION" if market else "AUTO_LIMIT"
        entry = price if market else z.poc
        if not market and z.kind == "BASE":
            entry += 0.05 * ((z.top if sign > 0 else z.bottom) - z.poc)
        trigger = "FIRST_TOUCH" if market else "RANGE_EDGE" if range_target else "BREAKOUT_LIMIT"
        fields: dict[str, Any] = dict(
            direction=direction, best_candidate_zone_id=z.zone_id, trigger_type=trigger
        )
        if not is_direction_allowed(
            direction=direction, volume_24h_usdt=volume_24h_usdt, policy=pol
        ):
            best = best or skip(
                "SHORT_LOW_VOLUME",
                "Недостаточный или устаревший объём за 24ч",
                "REJECTED",
                observed={"fresh_volume": volume_24h_usdt},
                threshold={"volume": pol.min_short_volume_24h_usdt, "age_s": 600},
                **fields,
            )
            continue
        if (
            sign > 0
            and move is not None
            and move <= -pol.max_countertrend_drop_pct
            and not (t >= z.confirmed_idx + 2 and min(bars.close[-2:]) > z.top)
        ):
            best = best or skip(
                "ATL_FALLING_KNIFE",
                "Нет удержания после обвала",
                observed={"move_pct": move},
                threshold={"drop_pct": pol.max_countertrend_drop_pct, "hold": 2},
                **fields,
            )
            continue
        if _local_impulse(bars, sign, float(atr[-4]), disbalance):
            best = best or skip(
                "LOCAL_COUNTER_IMPULSE",
                "Встречный разгон, ждём реакции",
                observed={
                    "disbalance": disbalance,
                    "move_atr": float((bars.close[-1] - bars.close[-4]) / max(atr[-4], 1e-12)),
                },
                threshold={"bars": 3, "atr": 1.5, "extreme": 65, "neutral": 5},
                **fields,
            )
            continue
        block = _trend_block(direction, tf, ctx, div, bars, z.construct == "PP_TRUE", market)
        if block:
            if block[0] == "HTF_COUNTER_IMPULSE":
                fields.update(
                    observed={
                        f.tf: f.displacement_atr
                        for f in ctx.frames
                        if f.tf in ("1h", "4h", "1d") and f.trend == -sign
                    },
                    threshold={"atr": 1.5, "bars": 3},
                )
            best = best or skip(*block, **fields)
            continue
        if not market and ((sign > 0 and price <= z.top) or (sign < 0 and price >= z.bottom)):
            best = best or skip("INSIDE_STRUCTURE", "Нет выхода за границу структуры", **fields)
            continue
        outer, parent = _protected_zone(z, entry, ceiling, liq.zones, ctx, price_precision)
        if parent:
            fields["parent"] = parent
        distance_atr = abs(price - entry) / max(float(atr[t]), 1e-12)
        max_atr = 3 if tf in ("15m", "1h") else 4
        if not market and (sign * (price - entry) <= 0 or distance_atr > max_atr):
            best = best or skip(
                "ZONE_TOO_FAR",
                "Ждём подхода к уровню",
                observed={"distance_atr": distance_atr},
                threshold={"max_atr": max_atr},
                **fields,
            )
            continue
        sl = structural_stop(outer)
        risk = abs(entry - sl)
        if stop_too_few_ticks(risk, tick_size):
            best = best or skip(
                "STOP_TOO_FEW_TICKS",
                "До стопа меньше 5 тиков",
                "REJECTED",
                observed={"ticks": risk / tick_size, "entry": entry, "sl": sl},
                threshold={"min_ticks": 5},
                **fields,
            )
            continue
        stop = risk / entry
        if stop + 1e-12 < floor or stop > ceiling + 1e-12:
            tight = stop < floor
            limit = floor if tight else ceiling
            best = best or skip(
                "STOP_TOO_TIGHT" if tight else "STOP_TOO_WIDE",
                f"Структурный стоп {stop:.3%} {'<' if tight else '>'} {limit:.2%}",
                "REJECTED",
                observed={"stop_pct": stop * 100, "entry": entry, "sl": sl},
                threshold={"min_pct": floor * 100, "max_pct": ceiling * 100},
                **fields,
            )
            continue
        if (sign > 0 and bars.low[t] <= sl) or (sign < 0 and bars.high[t] >= sl):
            best = best or skip(
                "INVALIDATED_WICK", "Свеча пробила уровень стопа", "REJECTED", **fields
            )
            continue
        checks: dict[str, Any] = dict(
            direction=direction, entry_price=entry, sl_price=sl, is_maker=not market, policy=pol
        )

        target = structural_target(
            direction, entry, tf, liq.zones, ctx, stop=sl, close=price, maker=not market, policy=pol
        )
        if not target:
            best = best or skip("NO_STRUCTURAL_TP", "Нет встречного структурного уровня", **fields)
            continue
        if range_target and abs(target.price - entry) > abs(range_target.edge - entry):
            best = best or skip(
                "NEAR_OBSTACLE",
                "До цели встречается граница флэта",
                "REJECTED",
                observed={"edge": range_target.edge, "target": target.price},
                **fields,
            )
            continue
        edge_r = abs(target.edge - entry) / risk
        fields.update(nearest_obstacle_price=target.edge, nearest_obstacle_r=edge_r)
        ok, stop, rr = check_stop_and_net_rr(tp_price=target.price, **checks)
        edge_ok, _, edge_net_rr = check_stop_and_net_rr(tp_price=target.edge, **checks)
        viable = (
            ok
            and sign * (target.price - price) > 0
            and abs(target.price - entry) <= pol.max_far_target_r * risk
        )
        if target.edge == entry or (not edge_ok and not viable):
            best = best or skip(
                "NEAR_OBSTACLE",
                "Встречная зона слишком близко",
                "REJECTED",
                observed={"edge_net_rr": edge_net_rr, "edge": target.edge},
                threshold={"min_net_rr": pol.min_net_rr},
                **fields,
            )
            continue
        if not viable:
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
                best = best or skip(
                    "COOLDOWN",
                    "Уровень уже в работе",
                    "COOLDOWN",
                    linked_plan_id=linked,
                    cooldown_remaining_ms=remaining,
                    **fields,
                )
                continue
        scale = 0.5 if tf in ("15m", "1h") else 1.0
        warnings = [
            f.tf
            for f in ctx.display or ctx.frames
            if f.tf in ("1h", "4h", "1d")
            and f.rsi
            and f.rsi.event
            == ("RSI_TRENDLINE_BREAK_DOWN" if sign > 0 else "RSI_TRENDLINE_BREAK_UP")
            and (f.tf == tf or f in ctx.frames)
        ]
        if warnings:
            best = best or skip(
                "RSI_TRENDLINE_BREAK",
                "Встречный пробой RSI на " + ", ".join(warnings),
                observed={"frames": warnings},
                threshold={"touches": 3, "span": 15, "delta": 2},
                **fields,
            )
            continue
        if z.construct == "PP_EARLY":
            best = best or skip("WAIT_REACTION", "Ранний ПП требует подтверждения", **fields)
            continue
        tp1, tp1_id = intermediate_target(
            target, entry, price, risk, sign, lower_zones() if lower_zones else ()
        )
        setup = (
            z.state
            if z.state in ("TRAP", "DOUBLE_TRAP")
            else ("PP" if z.kind == "PP" else "RANGE" if z.kind == "RANGE" else z.construct)
        )
        origin = "PP" if z.kind == "PP" else "FRVP_POC"
        ma = course_factors(bars.close)
        meta = dict(
            policy_version="profile-2026",
            setup_type=setup,
            entry_origin=origin,
            setup_class=mode,
            entry_mode=mode,
            distance_atr=round(distance_atr, 4),
            risk_scale=scale,
            zone_id=z.zone_id,
            kind=z.kind,
            structure=z.construct,
            structure_type=z.construct
            if z.kind in ("BASE", "RANGE")
            and z.construct in ("BASE_PLUS_BASE", "BASE_ON_BASE", "BASE_IN_BASE")
            else setup,
            state=z.state,
            trigger_type=trigger,
            tp_source=target.source,
            target_source=target.source,
            target_tf=target.tf,
            target_zone_id=target.zone_id,
            nearest_obstacle_price=target.edge,
            nearest_obstacle_r=edge_r,
            tp1_price=tp1,
            tp1_zone_id=tp1_id,
            decision_close=price,
            parent_structure=fields.pop("parent", None),
            outer_low=outer.structure_low if outer.structure_low is not None else outer.bottom,
            outer_high=outer.structure_high if outer.structure_high is not None else outer.top,
            net_rr=round(rr, 3),
            stop_pct=round(stop * 100, 3),
            bb_squeeze=bool(ma.squeeze[t]),
            ma_confluence=list(ma_confluence(ma, t, z.bottom, z.top, target.price, float(atr[t]))),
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
            entry_mode="MARKET" if market else "POST_ONLY",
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
