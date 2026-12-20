"""Closed-bar Profile entries. Other indicators never originate an order or a target."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, replace
from typing import Any

from pt_platform.core.json_codec import dumps_str
from pt_platform.core.types import TF_MS, Direction, Timeframe, TradePlan
from pt_platform.indicators.common import OHLCVArrays, atr_wilder
from pt_platform.indicators.liquidity_detector import (
    LiquidityDetectorResult,
    LiquidityZone,
    compute_liquidity_detector,
    current_accumulation,
)
from pt_platform.indicators.profile_context import course_factors, ma_confluence
from pt_platform.strategies.common import (
    RejectionFunnel,
    StrategyCooldownTracker,
    StrategyEvaluation,
    StrategyPolicy,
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
    close: float | None = None,
) -> Target | None:
    """Select by executable structural price alone, before computing reward."""
    sign = 1 if direction == "LONG" else -1
    targets: list[Target] = []
    for src, levels in [(tf, zones), *((f.tf, f.zones) for f in context.frames)]:
        for z in levels:
            if (
                z.kind == "WICK_REJECTION"
                or z.construct == "PP_EARLY"
                or z.state
                not in (
                    "ACTIVE",
                    "TRAP",
                    "DOUBLE_TRAP",
                )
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
            source = "SAME_TF_POC" if src == tf else "HTF_POC"
            price = z.poc
            if z.kind == "PP":
                source, price = "PP", edge
            if sign * (price - (entry if close is None else close)) <= 0:
                continue
            targets.append(Target(price, edge, source, src, z.zone_id))
    return min(targets, key=lambda t: (abs(t.price - entry), abs(t.edge - entry)), default=None)


def structural_stop(z: LiquidityZone) -> float:
    bottom = min(z.bottom, z.structure_low if z.structure_low is not None else z.bottom)
    top = max(z.top, z.structure_high if z.structure_high is not None else z.top)
    buffer = 0.15 * (top - bottom)
    return bottom - buffer if z.direction == "BULL" else top + buffer


def _protected_zone(
    zone: LiquidityZone,
    ctx: Context,
    price_precision: int,
) -> tuple[LiquidityZone, str | None]:
    """Keep the native POC and the enclosing structure's stop bounds."""
    parent = min(
        (
            (frame.tf, other)
            for frame in ctx.frames
            for other in frame.zones
            if other.direction == zone.direction
            and other.kind in ("BASE", "RANGE")
            and other.state in ("ACTIVE", "DOUBLE_TRAP", "TRAP")
            and other.bottom <= zone.bottom
            and zone.top <= other.top
        ),
        key=lambda pair: pair[1].top - pair[1].bottom,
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
    # _combine already carries both bounds of adjacent structures.
    return outer, label


def _entry(z: LiquidityZone) -> float:
    if z.kind == "PP":
        return z.poc
    edge = z.top if z.direction == "BULL" else z.bottom
    return z.poc + 0.05 * (edge - z.poc)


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
        ((z.bottom if sign > 0 else z.top) if z.kind == "PP" else z.poc, z.zone_id)
        for z in lower
        if z.kind != "WICK_REJECTION"
        and z.construct != "PP_EARLY"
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
    ticker_age_ms: int | None = None,
    max_ticker_age_ms: int = 600_000,
    lower_zones: Callable[[], tuple[LiquidityZone, ...]] | None = None,
) -> StrategyEvaluation:
    candidate: dict[str, Any] = {}

    def skip(code: str, detail: str, status: str = "WATCH", **kwargs: Any) -> StrategyEvaluation:
        kwargs["observed"] = {**candidate, **kwargs.get("observed", {})}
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
    ctx = context or Context(missing=("СТФ",))
    bars = ohlcv
    t = len(bars) - 1
    ts = int(bars.open_ts[t])
    close_ts = int(bars.close_ts[t]) if bars.close_ts is not None else None
    price = float(bars.close[t])
    atr = atr_wilder(bars.high, bars.low, bars.close)
    candidates = [
        z
        for z in reversed(liq.zones)
        if z.state in ("ACTIVE", "DOUBLE_TRAP", "TRAP")
        and z.kind != "WICK_REJECTION"
        and z.first_touch_idx is None
        and z.construct != "PP_EARLY"
    ]
    if not candidates:
        box = current_accumulation(bars)
        if box and box.bottom <= price <= box.top:
            pos = (price - box.bottom) / (box.top - box.bottom)
            middle = 0.2 < pos < 0.8
            return skip(
                "RANGE_MIDDLE" if middle else "WAIT_REACTION",
                "Цена в середине незавершённого накопления"
                if middle
                else "Ждём выхода из накопления",
                observed={
                    "position": pos,
                    "range_top": box.top,
                    "range_bottom": box.bottom,
                    "range_start_ts": int(bars.open_ts[box.start_idx]),
                },
                threshold={"edge": 0.2},
            )
        if any(z.state == "CHOPPED" and z.bottom <= price <= z.top for z in liq.zones):
            return skip("CHOPPED", "Уровень распиливается, ждём выхода из нового накопления")
        if any(
            z.first_touch_idx is not None or z.kind == "WICK_REJECTION" or z.state == "MITIGATED"
            for z in liq.zones
        ):
            return skip("WAIT_REACTION", "Ждём подтверждённой реакции, повторный лимит запрещён")
        return skip("NO_CANDIDATE_ZONES", "Нет свежей структуры", "NO_SETUP")
    best: StrategyEvaluation | None = None
    candidates.sort(key=lambda z: abs(price - _entry(z)))
    for z in candidates:
        direction: Direction = "LONG" if z.direction == "BULL" else "SHORT"
        sign = 1 if direction == "LONG" else -1
        entry = _entry(z)
        trigger = "BREAKOUT_LIMIT"
        distance_atr = abs(price - entry) / max(float(atr[t]), 1e-12)
        max_atr = 3 if tf in ("15m", "1h") else 4
        candidate = dict(
            structure=z.state if "TRAP" in z.state else z.construct,
            bottom=z.bottom,
            top=z.top,
            poc=z.poc,
            entry=entry,
            distance_pct=100 * abs(price - entry) / price,
            distance_atr=distance_atr,
        )
        fields: dict[str, Any] = dict(
            direction=direction, best_candidate_zone_id=z.zone_id, trigger_type=trigger
        )
        if (sign > 0 and price <= z.top) or (sign < 0 and price >= z.bottom):
            best = best or skip("INSIDE_STRUCTURE", "Нет выхода за границу структуры", **fields)
            continue
        outer, parent = _protected_zone(z, ctx, price_precision)
        if parent:
            fields["parent"] = parent
        if distance_atr > max_atr:
            best = best or skip(
                "ZONE_TOO_FAR",
                f"До входа {distance_atr:.2f} ATR > {max_atr} ATR",
                threshold={"max_atr": max_atr},
                **fields,
            )
            continue
        if ctx.missing:
            best = best or skip(
                "MISSING_HTF", "Нет закрытых свечей " + ", ".join(ctx.missing), **fields
            )
            continue
        reaction = next(
            (
                f
                for f in ctx.frames
                if tf in ("15m", "1h")
                and f.tf in ("4h", "1d")
                and ("BEAR" if sign > 0 else "BULL") in f.reactions
            ),
            None,
        )
        if reaction:
            best = best or skip(
                "HTF_LEVEL_REACTION",
                f"Встречная реакция {reaction.tf} за последние 2 закрытые свечи",
                "REJECTED",
                observed={"reaction_tf": reaction.tf, "reaction_close_ms": reaction.close_ms},
                **fields,
            )
            continue
        if direction == "SHORT":
            candidate.update(volume_24h_usdt=volume_24h_usdt, ticker_age_ms=ticker_age_ms)
            if (
                ticker_age_ms is None
                or not 0 <= ticker_age_ms <= max_ticker_age_ms
                or volume_24h_usdt <= 0
            ):
                age = f"{ticker_age_ms / 1000:.3f} с" if ticker_age_ms is not None else "неизвестен"
                best = best or skip(
                    "STALE_MARKET_DATA",
                    f"SHORT отклонён: нет свежего объёма, возраст {age} "
                    f"(лимит {max_ticker_age_ms / 1000:g} с)",
                    "REJECTED",
                    threshold={"age_s": max_ticker_age_ms / 1000},
                    **fields,
                )
                continue
        if not is_direction_allowed(
            direction=direction, volume_24h_usdt=volume_24h_usdt, policy=pol
        ):
            best = best or skip(
                "SHORT_LOW_VOLUME",
                f"SHORT отклонён: объём 24ч ${volume_24h_usdt / 1e6:.1f}M "
                f"< ${pol.min_short_volume_24h_usdt / 1e6:g}M",
                "REJECTED",
                threshold={"volume": pol.min_short_volume_24h_usdt},
                **fields,
            )
            continue
        sl = structural_stop(outer)
        risk = abs(entry - sl)
        candidate.update(sl=sl, stop_pct=risk / entry * 100)
        if stop_too_few_ticks(risk, tick_size):
            best = best or skip(
                "STOP_TOO_FEW_TICKS",
                f"До SL {sl:.{price_precision}f} · {risk / tick_size:.2f} < 5 тиков",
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
                f"Структурный SL {sl:.{price_precision}f} · {stop:.3%} "
                f"{'<' if tight else '>'} {limit:.2%}",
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
        target = structural_target(direction, entry, tf, liq.zones, ctx, close=price)
        if not target:
            best = best or skip("NO_STRUCTURAL_TP", "Нет встречного структурного уровня", **fields)
            continue
        ok, stop, rr = check_stop_and_net_rr(
            direction=direction,
            entry_price=entry,
            sl_price=sl,
            tp_price=target.price,
            is_maker=True,
            policy=pol,
        )
        fields.update(nearest_obstacle_price=target.price, nearest_obstacle_r=rr)
        candidate.update(
            sl=sl,
            stop_pct=stop * 100,
            target=target.price,
            net_rr=rr,
            target_tf=target.tf,
            target_source=target.source,
            target_zone_id=target.zone_id,
        )
        if not ok:
            source = "ПП" if target.source == "PP" else "POC"
            best = best or skip(
                "NEAR_OBSTACLE",
                f"Ближайший встречный уровень "
                f"{target.price:.{price_precision}f} ({source} {target.tf}) "
                f"даёт {rr:.2f}R < {pol.min_net_rr:.2f}R",
                "REJECTED",
                threshold={"min_net_rr": pol.min_net_rr},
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
            setup_class="AUTO_LIMIT",
            entry_mode="AUTO_LIMIT",
            distance_atr=round(distance_atr, 4),
            risk_scale=scale,
            zone_id=z.zone_id,
            kind=z.kind,
            structure=z.construct,
            structure_type=setup,
            state=z.state,
            trigger_type=trigger,
            tp_source=target.source,
            target_source=target.source,
            target_tf=target.tf,
            target_zone_id=target.zone_id,
            nearest_obstacle_price=target.price,
            nearest_obstacle_r=rr,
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
            observed={
                **candidate,
                "tp1": tp1,
                "ttl_ms": plan.expires_at_ms
                - (close_ts if close_ts is not None else ts + TF_MS[tf] - 1),
            },
            **fields,
        )
    assert best is not None
    return best
