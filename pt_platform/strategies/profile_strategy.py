"""Closed-bar Profile entries. Other indicators never originate an order or a target."""

from __future__ import annotations

import math
from collections.abc import Callable, Container
from dataclasses import asdict, dataclass, replace
from typing import Any, cast

import numpy as np

from pt_platform.core.json_codec import dumps_str
from pt_platform.core.types import TF_MS, Direction, Timeframe, TradePlan
from pt_platform.indicators.accumulation import Accumulation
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
    StrategyEvaluation,
    StrategyPolicy,
    check_stop_and_net_rr,
    round_tick,
    stop_too_few_ticks,
)
from pt_platform.strategies.higher_timeframes import Context, htf_structural_trend

STRATEGY_NAME = "profile_strategy"
ALLOWED_TFS: tuple[Timeframe, ...] = ("15m", "1h", "4h", "1d")
_TARGET_MAX_AGE_MS = {"15m": 120 * TF_MS["1h"], "1h": 120 * TF_MS["4h"], "4h": 90 * TF_MS["1d"]}
_TARGET_MAX_ATR = {"15m": 18.0, "1h": 20.0, "4h": 25.0}


@dataclass(frozen=True, slots=True)
class Target:
    price: float
    edge: float
    source: str
    tf: str
    zone_id: str
    bottom: float
    top: float
    poc: float
    start_ts: int
    confirmed_ts: int


def _untouched_target(z: LiquidityZone, sign: int) -> bool:
    if z.state == "DOUBLE_TRAP" or (z.history and not z.history.fresh):
        return False
    return z.first_touch_idx is None or (
        z.kind != "PP" and z.deepest_contact is not None and sign * (z.poc - z.deepest_contact) > 0
    )


def structural_target(
    direction: Direction,
    entry: float,
    tf: str,
    zones: tuple[LiquidityZone, ...],
    context: Context,
    *,
    close: float | None = None,
    bar_close_ts: int | None = None,
    atr: float | None = None,
    include_pp_early: bool = False,
) -> Target | None:
    """Select by executable structural price alone, before computing reward."""
    sign = 1 if direction == "LONG" else -1
    market = entry if close is None else close
    if not math.isfinite(entry) or not math.isfinite(market) or entry <= 0 or market <= 0:
        return None
    targets: list[Target] = []
    higher = {"15m": "1h", "1h": "4h", "4h": "1d", "1d": "1w"}[tf]
    for src, levels in [(tf, zones), *((f.tf, f.zones) for f in context.frames if f.tf == higher)]:
        for z in levels:
            if (
                z.kind == "WICK_REJECTION"
                or (z.construct == "PP_EARLY" and not include_pp_early)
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
            if not _untouched_target(z, sign):
                continue
            if bar_close_ts is not None:
                age_limit = _TARGET_MAX_AGE_MS.get(tf) if src != tf else None
                step = 7 * TF_MS["1d"] if src == "1w" else TF_MS[cast(Timeframe, src)]
                age = bar_close_ts - (z.confirmed_ts + step - 1)
                if age < 0 or (age_limit is not None and age > age_limit):
                    continue
            edge = z.bottom if sign == 1 else z.top
            source = "SAME_TF_POC" if src == tf else "HTF_POC"
            price = z.poc
            if z.kind == "PP":
                source, price = "PP", edge
            if not math.isfinite(price) or price <= 0 or sign * (price - market) <= 0:
                continue
            targets.append(
                Target(
                    price,
                    edge,
                    source,
                    src,
                    z.zone_id,
                    z.bottom,
                    z.top,
                    z.poc,
                    z.start_ts,
                    z.confirmed_ts,
                )
            )
    nearest = min(targets, key=lambda t: (abs(t.price - entry), abs(t.edge - entry)), default=None)
    limit = _TARGET_MAX_ATR.get(tf)
    if (
        nearest is not None
        and atr is not None
        and limit is not None
        and (not math.isfinite(atr) or atr <= 0 or abs(nearest.price - market) > limit * atr)
    ):
        return None
    return nearest


def _local_obstacles(
    bars: OHLCVArrays,
    zones: tuple[LiquidityZone, ...],
    box: Accumulation | None,
    sign: int,
    *,
    include_pp_early: bool = False,
) -> tuple[tuple[float, str], ...]:
    """Still-unbroken nearby structural zone edges and current forming range boundary."""
    t = len(bars) - 1
    floor = max(0, t - 99)
    obstacles: list[tuple[float, str]] = []
    for zone in zones:
        if (
            (zone.direction == "BEAR") != (sign > 0)
            or zone.kind == "WICK_REJECTION"
            or (zone.construct == "PP_EARLY" and not include_pp_early)
            or zone.state not in ("CHOPPED", "MITIGATED")
        ):
            continue
        index = zone.swept_idx if zone.swept_idx is not None else zone.confirmed_idx
        if index < floor:
            continue
        edge = zone.bottom if sign > 0 else zone.top
        check_edge = (
            (zone.top if sign > 0 else zone.bottom) if zone.state == "CHOPPED" else edge
        )
        if not np.any(sign * (bars.close[index + 1 :] - check_edge) > 0):
            obstacles.append((edge, zone.state))
    if box is not None:
        edge = box.top if sign > 0 else box.bottom
        if sign * (edge - bars.close[t]) > 0:
            obstacles.append((edge, "FORMING_RANGE"))
    return tuple(obstacles)


def _htf_obstacles(
    ctx: Context,
    tf: str,
    sign: int,
    bar_close_ts: int | None,
    *,
    include_pp_early: bool = False,
) -> tuple[tuple[float, str, str], ...]:
    """Opposing active untouched HTF zones (`TF+2+` and any aged `TF+1`) in context."""
    obstacles: list[tuple[float, str, str]] = []
    for frame in ctx.frames:
        if frame.tf == tf:
            continue
        step = 7 * TF_MS["1d"] if frame.tf == "1w" else TF_MS[cast(Timeframe, frame.tf)]
        for z in frame.zones:
            if (
                z.kind == "WICK_REJECTION"
                or (z.construct == "PP_EARLY" and not include_pp_early)
                or z.state not in ("ACTIVE", "TRAP", "DOUBLE_TRAP")
                or (z.direction == "BEAR") != (sign > 0)
                or not _untouched_target(z, sign)
            ):
                continue
            if bar_close_ts is not None and bar_close_ts < z.confirmed_ts + step - 1:
                continue
            price = (z.bottom if sign > 0 else z.top) if z.kind == "PP" else z.poc
            source = "PP" if z.kind == "PP" else "HTF_POC"
            obstacles.append((price, source, frame.tf))
    return tuple(obstacles)


def structural_stop(z: LiquidityZone) -> float:
    bottom = min(z.bottom, z.structure_low if z.structure_low is not None else z.bottom)
    top = max(z.top, z.structure_high if z.structure_high is not None else z.top)
    if z.kind == "PP" and (z.structure_low is None or z.structure_high is None):
        raise ValueError("PP requires the confirmed wave or breakout base")
    buffer = min(0.15 * (top - bottom), 0.05 * (bottom if z.direction == "BULL" else top))
    return bottom - buffer if z.direction == "BULL" else top + buffer


def _protected_zone(
    zone: LiquidityZone,
    ctx: Context,
    price_precision: int,
    tick_size: float = 0.0,
    *,
    tf: str | None = None,
) -> tuple[LiquidityZone, str | None]:
    """Keep the native POC and external bounds of enclosing structures (<= 1d for intraday/4h)."""
    if zone.kind == "PP":
        return zone, None
    parents = [
        (frame.tf, other)
        for frame in ctx.frames
        if frame.tf != "1w" or tf == "1d"
        for other in frame.zones
        if other.direction == zone.direction
        and other.kind in ("BASE", "MICRO_BASE", "RANGE")
        and other.state in ("ACTIVE", "DOUBLE_TRAP", "TRAP")
        and other.bottom - max(2 * tick_size, 0.05 * (other.top - other.bottom)) <= zone.bottom
        and zone.top <= other.top + max(2 * tick_size, 0.05 * (other.top - other.bottom))
    ]
    if not parents:
        return zone, None
    parent_tf, nearest = min(parents, key=lambda pair: pair[1].top - pair[1].bottom)
    levels = [zone, *(level for _, level in parents)]
    return replace(
        zone,
        enclosing_id=nearest.zone_id,
        enclosing_tf=parent_tf,
        structure_low=min(
            min(
                level.bottom,
                level.structure_low if level.structure_low is not None else level.bottom,
            )
            for level in levels
        ),
        structure_high=max(
            max(level.top, level.structure_high if level.structure_high is not None else level.top)
            for level in levels
        ),
    ), f"{parent_tf} POC {nearest.poc:.{price_precision}f}"


def _entry(z: LiquidityZone) -> float:
    edge = z.top if z.direction == "BULL" else z.bottom
    if z.kind == "PP":
        return edge
    return z.poc + 0.05 * (edge - z.poc)


def intermediate_target(
    target: Target,
    entry: float,
    price: float,
    risk: float,
    sign: int,
    lower: tuple[LiquidityZone, ...],
    tick_size: float = 0,
    *,
    include_pp_early: bool = False,
) -> tuple[float | None, str | None]:
    """Only structural prices strictly between the market and the final objective."""
    min_tp_gap = 0.15 * abs(target.price - entry)
    levels: list[tuple[float, str]] = [(target.edge, target.zone_id)]
    levels.extend(
        ((z.bottom if sign > 0 else z.top) if z.kind == "PP" else z.poc, z.zone_id)
        for z in lower
        if z.kind != "WICK_REJECTION"
        and (include_pp_early or z.construct != "PP_EARLY")
        and _untouched_target(z, sign)
        and z.state in ("ACTIVE", "TRAP", "DOUBLE_TRAP")
        and (z.direction == "BEAR") == (sign > 0)
    )
    valid = [
        (p, key)
        for raw, key in levels
        if math.isfinite(raw) and raw > 0
        for p in (round_tick(raw, tick_size),)
        if sign * (p - entry) > 0
        and sign * (p - entry) + tick_size * 1e-9 >= risk
        and sign * (p - price) > 0
        and sign * (target.price - p) > 0
        and abs(target.price - p) + 1e-12 * abs(target.price - entry) >= min_tp_gap
    ]
    if not valid:
        return None, None
    return min(valid, key=lambda item: abs(item[0] - entry))


def _ath_fibo_confluence(
    bars: OHLCVArrays, price: float, atr_val: float
) -> dict[str, Any] | None:
    """Compute causal Fibo retracement ratios from closed window [min_low, max_high] <= t."""
    if not len(bars) or not math.isfinite(atr_val) or atr_val <= 0.0:
        return None
    peak = float(np.max(bars.high))
    trough = float(np.min(bars.low))
    span = peak - trough
    if span <= 0.0 or not math.isfinite(span):
        return None
    nearest_ratio: float | None = None
    nearest_price: float | None = None
    best_dist = float("inf")
    for r in (0.382, 0.5, 0.618, 0.786):
        lvl = peak - r * span
        dist = abs(price - lvl)
        if dist < best_dist:
            best_dist = dist
            nearest_ratio = r
            nearest_price = lvl
    if nearest_price is None or nearest_ratio is None:
        return None
    return {
        "ath_high": peak,
        "window_low": trough,
        "nearest_ratio": nearest_ratio,
        "nearest_level": nearest_price,
        "in_cluster": best_dist <= 0.5 * atr_val,
    }


def _evaluate_setup2_range(
    *,
    symbol: str,
    tf: Timeframe,
    bars: OHLCVArrays,
    box: Accumulation,
    zones: tuple[LiquidityZone, ...],
    price: float,
    atr_val: float,
    volume_24h_usdt: float,
    bar_close_ts: int,
    pol: StrategyPolicy,
    ctx: Context,
    tick_size: float,
    occupied: Container[str],
    registered: dict[tuple[str, str], tuple[str, str, float]] | None,
    ticker_age_ms: int | None,
    now_ms: int,
) -> StrategyEvaluation | None:
    """Setup 2: range boundary -> opposite boundary (TP1) -> trend continuation (RR >= min_rr)."""
    if box.stage not in ("POTENTIAL_RANGE", "CONFIRMED_RANGE"):
        return None
    span = box.top - box.bottom
    if span <= 0.0 or not math.isfinite(span):
        return None
    pos = (price - box.bottom) / span
    if 0.15 < pos < 0.85:
        return None
    direction: Direction = "LONG" if pos <= 0.15 else "SHORT"
    if pol.setup2_enforce_first_touch_side:
        if box.first_touch_side == 1 and direction != "LONG":
            return None
        if box.first_touch_side == -1 and direction != "SHORT":
            return None
    sign = 1 if direction == "LONG" else -1
    if direction in occupied:
        return None
    start_ts = int(bars.open_ts[box.start_idx])
    zone_id = f"futures:{symbol}:{tf}:SETUP2:{start_ts}"
    if registered and (zone_id, direction) in registered:
        return None
    entry = round_tick(box.bottom if direction == "LONG" else box.top, tick_size)
    target_price = round_tick(box.top if direction == "LONG" else box.bottom, tick_size)
    ext = box.bottom if direction == "LONG" else box.top
    buf = min(0.15 * span, 0.05 * ext)
    raw_sl = ext - buf if direction == "LONG" else ext + buf
    sl = round_tick(raw_sl, tick_size, mode="floor" if sign > 0 else "ceil")
    if (
        not math.isfinite(entry)
        or entry <= 0.0
        or (sign > 0 and bars.low[-1] <= sl)
        or (sign < 0 and bars.high[-1] >= sl)
    ):
        return None
    risk = abs(entry - sl)
    if risk <= 0.0 or stop_too_few_ticks(risk, tick_size):
        return None
    stop_pct = risk / entry
    if stop_pct < pol.min_stop_pct - 1e-12 or stop_pct > pol.max_stop_pct + 1e-12:
        return None
    setup2_pol = replace(pol, min_net_rr=pol.setup2_min_rr)
    ok, stop, rr = check_stop_and_net_rr(
        direction=direction, entry_price=entry, sl_price=sl, tp_price=target_price,
        is_maker=True, policy=setup2_pol,
    )
    if not ok:
        return None
    if ctx.missing:
        return None
    native_obs = tuple(
        (p, source, tf)
        for p, source in _local_obstacles(
            bars, zones, box, sign, include_pp_early=pol.enable_pp_early
        )
    )
    active_targets: list[Target] = []
    for source_tf, z_list in ((tf, zones), *((f.tf, f.zones) for f in ctx.frames)):
        for z_cand in z_list:
            if (
                z_cand.kind == "WICK_REJECTION"
                or (z_cand.construct == "PP_EARLY" and not pol.enable_pp_early)
                or z_cand.state not in ("ACTIVE", "TRAP", "DOUBLE_TRAP")
                or (z_cand.direction == "BEAR") != (sign == 1)
                or not _untouched_target(z_cand, sign)
            ):
                continue
            cand_raw = (
                (z_cand.bottom if sign == 1 else z_cand.top) if z_cand.kind == "PP" else z_cand.poc
            )
            if math.isfinite(cand_raw) and cand_raw > 0:
                cand_r = round_tick(cand_raw, tick_size)
                step = (
                    7 * TF_MS["1d"] if source_tf == "1w"
                    else TF_MS[cast(Timeframe, source_tf)]
                )
                if z_cand.confirmed_ts + step - 1 > bar_close_ts:
                    continue
                source = "SAME_TF_POC" if source_tf == tf else "HTF_POC"
                edge = z_cand.bottom if sign == 1 else z_cand.top
                active_targets.append(Target(
                    cand_r, edge, "PP" if z_cand.kind == "PP" else source, source_tf,
                    z_cand.zone_id, z_cand.bottom, z_cand.top, z_cand.poc,
                    z_cand.start_ts, z_cand.confirmed_ts,
                ))
    all_obs = tuple((item.price, item.source, item.tf, item.zone_id) for item in active_targets)
    all_obs += tuple((p, source, native_tf, None) for p, source, native_tf in native_obs)
    obstacle_price, obstacle_source, obstacle_tf, obstacle_id = min(
        (
            (rounded, source, obs_tf, obs_id)
            for p, source, obs_tf, obs_id in all_obs
            if math.isfinite(p) and p > 0
            for rounded in (round_tick(p, tick_size),)
            if sign * (rounded - entry) > 0 and sign * (target_price - rounded) > 0
        ),
        key=lambda item: abs(item[0] - entry),
        default=(target_price, "RANGE_BOUNDARY", tf, zone_id),
    )
    obs_ok, _, obs_rr = check_stop_and_net_rr(
        direction=direction, entry_price=entry, sl_price=sl, tp_price=obstacle_price,
        is_maker=True, policy=setup2_pol,
    )
    if not obs_ok:
        return StrategyEvaluation(
            strategy=STRATEGY_NAME,
            status="REJECTED",
            reason_code="NEAR_OBSTACLE",
            direction=direction,
            best_candidate_zone_id=zone_id,
            observed={
                "nearest_obstacle_zone_id": obstacle_id,
                "nearest_obstacle_tf": obstacle_tf,
                "nearest_obstacle_source": obstacle_source,
            },
            trigger_type="RANGE_BOUNDARY",
            nearest_obstacle_price=obstacle_price,
            nearest_obstacle_r=obs_rr,
            detail=(
                f"Setup 2 заблокирован встречным уровнем {obstacle_price} "
                f"({obstacle_source} {obstacle_tf}): {obs_rr:.2f}R < {pol.setup2_min_rr:.2f}R"
            ),
        )
    htf_trend = htf_structural_trend(ctx, tf)
    trend_alignment = (
        "NEUTRAL"
        if htf_trend == "NEUTRAL"
        else ("WITH" if (direction == "LONG") == (htf_trend == "BULL") else "COUNTER")
    )
    if trend_alignment == "COUNTER" and pol.counter_trend_risk_scale <= 0.0:
        return None
    base_scale = 0.5 if tf in ("15m", "1h") else 1.0
    scale = (
        round(base_scale * pol.counter_trend_risk_scale, 4)
        if trend_alignment == "COUNTER"
        else base_scale
    )
    tp1 = target_price
    tp1_rr = rr
    beyond_candidates = [
        item for item in active_targets if sign * (item.price - target_price) >= 0.5 * risk
    ]
    final = min(beyond_candidates, key=lambda item: abs(item.price - target_price), default=None)
    final_tp = final.price if final else target_price
    if final_tp != target_price:
        _, _, tp_rr = check_stop_and_net_rr(
            direction=direction, entry_price=entry, sl_price=sl, tp_price=final_tp,
            is_maker=True, policy=setup2_pol,
        )
    else:
        tp_rr = tp1_rr
    ts = int(bars.open_ts[-1])
    fibo = _ath_fibo_confluence(bars, price, atr_val)
    ma = course_factors(bars.close)
    t = len(bars) - 1
    pid = TradePlan.make_plan_id(
        symbol=symbol, tf=tf, strategy="profile_strategy", strategy_bar_ts=ts, direction=direction
    )
    meta = {
        "policy_version": "profile-2026",
        "setup_type": "SETUP2_RANGE",
        "entry_origin": "RANGE_BOUNDARY",
        "setup_class": "AUTO_LIMIT",
        "entry_mode": "AUTO_LIMIT",
        "range_stage": box.stage,
        "range_potential_ts": (
            int(bars.open_ts[box.potential_idx]) if box.potential_idx is not None else None
        ),
        "range_formed_ts": (
            int(bars.open_ts[box.formed_idx]) if box.formed_idx is not None else None
        ),
        "range_status": box.range_status,
        "zone_id": zone_id,
        "zone_epoch": "",
        "kind": "RANGE",
        "zone_kind": "RANGE",
        "zone_bottom": box.bottom,
        "zone_top": box.top,
        "zone_midpoint": 0.5 * (box.bottom + box.top),
        "zone_poc": None,
        "tp1_source": "RANGE_BOUNDARY",
        "tp1_zone_id": zone_id,
        "tp1_tf": tf,
        "nearest_obstacle_price": obstacle_price,
        "nearest_obstacle_source": obstacle_source,
        "nearest_obstacle_tf": obstacle_tf,
        "nearest_obstacle_zone_id": obstacle_id,
        "structure": "SETUP2_RANGE",
        "structure_type": "SETUP2_RANGE",
        "state": "ACTIVE",
        "trigger_type": "RANGE_BOUNDARY",
        "tp_source": final.source if final else "RANGE_BOUNDARY",
        "target_source": final.source if final else "RANGE_BOUNDARY",
        "target_tf": final.tf if final else tf,
        "target_zone_id": final.zone_id if final else zone_id,
        "target_bottom": final.bottom if final else box.bottom,
        "target_top": final.top if final else box.top,
        "target_poc": final.poc if final else None,
        "target_start_ts": final.start_ts if final else start_ts,
        "target_confirmed_ts": final.confirmed_ts if final else ts,
        "nearest_obstacle_r": obs_rr,
        "nearest_obstacle_gross_r": sign * (obstacle_price - entry) / risk,
        "tp1_price": tp1,
        "risk_scale": scale,
        "htf_trend": htf_trend,
        "trend_alignment": trend_alignment,
        "counter_trend_risk_scale": pol.counter_trend_risk_scale,
        "tp1_net_rr": tp1_rr,
        "tp_net_rr": tp_rr,
        "net_rr": tp_rr,
        "planned_net_rr": tp_rr,
        "stop_pct": stop * 100,
        "volume_24h_usdt": volume_24h_usdt,
        "ticker_ts_ms": now_ms - ticker_age_ms if ticker_age_ms is not None else None,
        "fibo_confluence": fibo,
        "ma_confluence": list(
            ma_confluence(ma, t, box.bottom, box.top, final_tp, atr_val)
        ),
    }
    reason = (
        f"SETUP2_RANGE ({box.range_status}) · граница {tf}"
        f" · стоп {stop * 100:.2f}% · R:R {tp_rr:.2f}"
    )
    plan = TradePlan(
        plan_id=pid,
        symbol=symbol,
        tf=tf,
        strategy="profile_strategy",
        strategy_bar_ts=ts,
        direction=direction,
        entry_mode="POST_ONLY",
        entry_price=entry,
        sl_price=sl,
        tp_price=final_tp,
        created_at_ms=bar_close_ts,
        expires_at_ms=0,
        risk_scale=scale,
        reason=reason,
        meta_json=dumps_str(meta),
    )
    return StrategyEvaluation(
        strategy="profile_strategy",
        status="PLAN_FORMED",
        reason_code="PLAN_FORMED",
        direction=direction,
        best_candidate_zone_id=zone_id,
        trigger_type="RANGE_BOUNDARY",
        linked_plan_id=pid,
        detail=reason,
        plan=plan,
        observed={
            "entry": entry,
            "sl": sl,
            "target": final_tp,
            "tp1": tp1,
            "tp1_net_rr": tp1_rr,
            "tp_net_rr": tp_rr,
            "net_rr": tp_rr,
        },
    )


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
    registered: dict[tuple[str, str], tuple[str, str, float]] | None = None,
    funnel: RejectionFunnel | None = None,
    context: Context | None = None,
    precomputed_liq: LiquidityDetectorResult | None = None,
    ticker_age_ms: int | None = None,
    lower_zones: Callable[[], tuple[LiquidityZone, ...]] | None = None,
) -> StrategyEvaluation:
    candidate: dict[str, Any] = {}

    def skip(code: str, detail: str, status: str = "WATCH", **kwargs: Any) -> StrategyEvaluation:
        kwargs["observed"] = {**candidate, **kwargs.get("observed", {})}
        if parent := kwargs.pop("parent", None):
            detail += f" · внешняя структура {parent}"
        if funnel and "best_candidate_zone_id" in kwargs:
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
    ctx = context or Context(missing=("СТФ",))
    bars = ohlcv
    t = len(bars) - 1
    ts = int(bars.open_ts[t])
    close_ts = int(bars.close_ts[t]) if bars.close_ts is not None else None
    price = float(bars.close[t])
    if not math.isfinite(price) or price <= 0 or not math.isfinite(tick_size):
        return skip("INVALID_PRICE", "Некорректная цена закрытия", "NO_SETUP")
    bar_close_ts = close_ts if close_ts is not None else ts + TF_MS[tf] - 1
    atr = atr_wilder(bars.high, bars.low, bars.close)
    mtf_zones: tuple[LiquidityZone, ...] = ()
    cached_lower_zones: tuple[LiquidityZone, ...] | None = None

    def _get_lower_zones() -> tuple[LiquidityZone, ...]:
        nonlocal cached_lower_zones
        if cached_lower_zones is None:
            cached_lower_zones = lower_zones() if lower_zones else ()
        return cached_lower_zones

    if pol.enable_mtf_retest_entry and lower_zones is not None:
        mtf_zones = _get_lower_zones()
    mtf_pps = [
        lz
        for lz in mtf_zones
        if lz.kind == "PP" and lz.state == "ACTIVE" and lz.construct != "PP_EARLY"
    ]
    mtf_retest_ids: set[str] = set()
    candidates = [
        z
        for z in reversed(liq.zones)
        if z.entry_fresh
        and z.kind != "WICK_REJECTION"
        and (z.construct != "PP_EARLY" or pol.enable_pp_early)
    ]
    if pol.enable_mtf_retest_entry and mtf_pps:
        existing_cand_ids = {c_z.zone_id for c_z in candidates}
        atr_last = max(float(atr[t]), 1e-12)
        prox_tol = max(1.0 * atr_last, 0.02 * price)
        for z in reversed(liq.zones):
            if (
                z.kind == "WICK_REJECTION"
                or z.state not in ("ACTIVE", "MITIGATED", "TRAP")
                or (z.history is not None and z.history.rotation_ms is not None)
                or (z.first_touch_idx is None and z.state != "MITIGATED")
                or (z.construct == "PP_EARLY" and not pol.enable_pp_early)
                or z.zone_id in existing_cand_ids
            ):
                continue
            touch_ts = (
                int(bars.open_ts[z.first_touch_idx])
                if z.first_touch_idx is not None and 0 <= z.first_touch_idx < len(bars)
                else z.confirmed_ts
            )
            has_local_mtf = any(
                lz.direction == z.direction
                and lz.confirmed_ts > z.confirmed_ts
                and lz.confirmed_ts >= touch_ts
                and lz.top >= z.bottom - prox_tol
                and lz.bottom <= z.top + prox_tol
                for lz in mtf_pps
            )
            if has_local_mtf:
                candidates.append(z)
                existing_cand_ids.add(z.zone_id)
                mtf_retest_ids.add(z.zone_id)
    box = current_accumulation(bars)
    opened = [
        (pid, status, entry, direction)
        for (_, direction), (pid, status, entry) in (registered or {}).items()
        if status in ("ACTIVE", "PENDING") and direction in ("LONG", "SHORT")
    ]
    occupied = {item[3] for item in opened}
    linked = min(opened, key=lambda item: (item[1] != "ACTIVE", abs(price - item[2])), default=None)
    existing = (
        StrategyEvaluation(
            strategy=STRATEGY_NAME,
            status=linked[1],
            reason_code=linked[1],
            linked_plan_id=linked[0],
            direction=cast(Direction, linked[3]),
            detail="Позиция в работе" if linked[1] == "ACTIVE" else "План ожидает входа",
        )
        if linked
        else None
    )
    if not candidates and existing:
        return existing
    if not candidates:
        if pol.enable_setup2_range and box and box.bottom <= price <= box.top:
            s2 = _evaluate_setup2_range(
                symbol=symbol,
                tf=tf,
                bars=bars,
                box=box,
                zones=liq.zones,
                price=price,
                atr_val=float(atr[t]),
                volume_24h_usdt=volume_24h_usdt,
                bar_close_ts=bar_close_ts,
                pol=pol,
                ctx=ctx,
                tick_size=tick_size,
                occupied=occupied,
                registered=registered,
                ticker_age_ms=ticker_age_ms,
                now_ms=now_ms,
            )
            if s2 is not None:
                return s2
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
    selected: StrategyEvaluation | None = None

    def reject(*args: Any, **kwargs: Any) -> StrategyEvaluation:
        current = skip(*args, **kwargs)
        return best or current

    candidates.sort(key=lambda z: abs(price - _entry(z)))
    obstacles: dict[int, tuple[tuple[float, str, str], ...]] = {}
    for z in candidates:
        direction: Direction = "LONG" if z.direction == "BULL" else "SHORT"
        sign = 1 if direction == "LONG" else -1
        raw_entry = _entry(z)
        if not math.isfinite(raw_entry) or raw_entry <= 0:
            continue
        entry = round_tick(raw_entry, tick_size)
        if not math.isfinite(entry) or entry <= 0:
            continue
        trigger = "MTF_RETEST_CONFIRM" if z.zone_id in mtf_retest_ids else "BREAKOUT_LIMIT"
        distance_atr = abs(price - entry) / max(float(atr[t]), 1e-12)
        zone_epoch = (
            f"DOUBLE_TRAP:{int(bars.open_ts[z.double_trap_idx])}"
            if z.state == "DOUBLE_TRAP"
            and z.double_trap_idx is not None
            and 0 <= z.double_trap_idx < len(bars)
            else ("DOUBLE_TRAP" if z.state == "DOUBLE_TRAP" else "")
        )
        reg_key = f"{z.zone_id}@{zone_epoch}" if zone_epoch else z.zone_id
        if direction in occupied or (registered and (reg_key, direction) in registered):
            continue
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
        exited_cleanly = (sign > 0 and price > z.top) or (sign < 0 and price < z.bottom)
        if (
            box
            and 0.2 < (entry - box.bottom) / (box.top - box.bottom) < 0.8
            and not (
                exited_cleanly
                and (
                    z.kind == "PP"
                    or z.confirmed_idx < box.start_idx
                    or (z.top - z.bottom) < 0.8 * (box.top - box.bottom)
                )
            )
        ):
            best = reject(
                "RANGE_MIDDLE",
                "Вход в середине незавершённого накопления",
                observed={
                    "range_top": box.top,
                    "range_bottom": box.bottom,
                    "range_start_ts": int(bars.open_ts[box.start_idx]),
                },
                **fields,
            )
            continue
        if not exited_cleanly:
            best = reject("INSIDE_STRUCTURE", "Нет выхода за границу структуры", **fields)
            continue
        outer, parent = _protected_zone(z, ctx, price_precision, tick_size, tf=tf)
        if parent:
            fields["parent"] = parent
        if ctx.missing:
            best = reject("MISSING_HTF", "Нет закрытых свечей " + ", ".join(ctx.missing), **fields)
            continue
        htf_trend = htf_structural_trend(ctx, tf)
        trend_alignment = (
            "NEUTRAL"
            if htf_trend == "NEUTRAL"
            else ("WITH" if (direction == "LONG") == (htf_trend == "BULL") else "COUNTER")
        )
        candidate.update(htf_trend=htf_trend, trend_alignment=trend_alignment)
        if trend_alignment == "COUNTER" and pol.counter_trend_risk_scale <= 0.0:
            best = reject(
                "COUNTER_HTF_TREND",
                f"Вход {direction} против структурного ПП СТФ ({htf_trend})",
                "REJECTED",
                **fields,
            )
            continue
        raw_sl = structural_stop(outer)
        if not math.isfinite(raw_sl) or raw_sl <= 0:
            best = reject("INVALID_STOP", "Некорректный структурный стоп", "REJECTED", **fields)
            continue
        sl = round_tick(raw_sl, tick_size, mode="floor" if sign > 0 else "ceil")
        risk = abs(entry - sl)
        candidate.update(sl=sl, stop_pct=risk / entry * 100)
        if stop_too_few_ticks(risk, tick_size):
            ticks = risk / tick_size if tick_size > 0 else 0.0
            best = reject(
                "STOP_TOO_FEW_TICKS",
                f"До SL {sl:.{price_precision}f} · {ticks:.2f} < 5 тиков",
                "REJECTED",
                observed={"ticks": ticks, "entry": entry, "sl": sl},
                threshold={"min_ticks": 5},
                **fields,
            )
            continue
        stop = risk / entry
        if stop < pol.min_stop_pct - 1e-12:
            best = reject(
                "STOP_TOO_TIGHT",
                f"Структурный SL {sl:.{price_precision}f} · {stop:.3%} < {pol.min_stop_pct:.2%}",
                "REJECTED",
                observed={"stop_pct": stop * 100, "entry": entry, "sl": sl},
                threshold={"min_pct": pol.min_stop_pct * 100},
                **fields,
            )
            continue
        if stop > pol.max_stop_pct + 1e-12:
            best = reject(
                "STOP_TOO_WIDE",
                f"Структурный SL {sl:.{price_precision}f} · {stop:.3%} > {pol.max_stop_pct:.2%}",
                "REJECTED",
                observed={"stop_pct": stop * 100, "entry": entry, "sl": sl},
                threshold={"max_pct": pol.max_stop_pct * 100},
                **fields,
            )
            continue
        since = max(0, z.confirmed_idx)
        if z.state == "TRAP" and z.trap_idx is not None:
            since = z.trap_idx + 1
        elif z.state == "DOUBLE_TRAP" and z.double_trap_idx is not None:
            since = z.double_trap_idx + 1
        wick_broken = (
            bool(np.any(bars.low[since : t + 1] <= sl))
            if sign > 0
            else bool(np.any(bars.high[since : t + 1] >= sl))
        )
        if wick_broken:
            best = reject("INVALIDATED_WICK", "Свеча пробила уровень стопа", "REJECTED", **fields)
            continue
        target = structural_target(
            direction,
            entry,
            tf,
            liq.zones,
            ctx,
            close=price,
            bar_close_ts=bar_close_ts,
            atr=float(atr[t]),
            include_pp_early=pol.enable_pp_early,
        )
        if not target:
            best = reject("NO_TARGET", "Нет встречного структурного уровня", **fields)
            continue
        if not math.isfinite(target.price) or target.price <= 0:
            best = reject("NO_TARGET", "Нет встречного структурного уровня", **fields)
            continue
        target = replace(target, price=round_tick(target.price, tick_size))
        ok, stop, rr = check_stop_and_net_rr(
            direction=direction,
            entry_price=entry,
            sl_price=sl,
            tp_price=target.price,
            is_maker=True,
            policy=pol,
        )
        if sign not in obstacles:
            native_obs = tuple(
                (p, source, tf)
                for p, source in _local_obstacles(
                    bars, liq.zones, box, sign, include_pp_early=pol.enable_pp_early
                )
            )
            obstacles[sign] = native_obs + _htf_obstacles(
                ctx, tf, sign, bar_close_ts, include_pp_early=pol.enable_pp_early
            )
        obstacle_price, obstacle_source, obstacle_tf = min(
            (
                (rounded, source, obs_tf)
                for p, source, obs_tf in obstacles[sign]
                if math.isfinite(p) and p > 0
                for rounded in (round_tick(p, tick_size),)
                if sign * (rounded - entry) > 0 and sign * (target.price - rounded) > 0
            ),
            key=lambda item: abs(item[0] - entry),
            default=(target.price, target.source, target.tf),
        )
        obstacle_ok, _, obstacle_rr = check_stop_and_net_rr(
            direction=direction,
            entry_price=entry,
            sl_price=sl,
            tp_price=obstacle_price,
            is_maker=True,
            policy=pol,
        )
        fields.update(nearest_obstacle_price=obstacle_price, nearest_obstacle_r=obstacle_rr)
        candidate.update(
            sl=sl,
            stop_pct=stop * 100,
            target=target.price,
            net_rr=rr,
            target_tf=target.tf,
            target_source=target.source,
            target_zone_id=target.zone_id,
            nearest_obstacle_price=obstacle_price,
            nearest_obstacle_source=obstacle_source,
            nearest_obstacle_tf=obstacle_tf,
            nearest_obstacle_r=obstacle_rr,
        )
        if not ok or not obstacle_ok:
            source = "ПП" if obstacle_source == "PP" else obstacle_source
            best = reject(
                "NEAR_OBSTACLE",
                f"Ближайший встречный уровень "
                f"{obstacle_price:.{price_precision}f} ({source} {obstacle_tf}) "
                f"даёт {obstacle_rr:.2f}R < {pol.min_net_rr:.2f}R",
                "REJECTED",
                threshold={"min_net_rr": pol.min_net_rr},
                **fields,
            )
            continue
        if selected is not None:
            continue
        base_scale = 0.5 if tf in ("15m", "1h") else 1.0
        scale = (
            round(base_scale * pol.counter_trend_risk_scale, 4)
            if trend_alignment == "COUNTER"
            else base_scale
        )
        pp_split_with_true = False
        if z.construct == "PP_EARLY":
            atr_t = max(float(atr[t]), 1e-12)
            has_near_true = any(
                other.kind == "PP"
                and other.construct == "PP_TRUE"
                and other.direction == z.direction
                and other.entry_fresh
                and (
                    abs(_entry(other) - entry) <= max(0.5 * atr_t, 0.01 * entry)
                )
                for other in liq.zones
            )
            if has_near_true:
                pp_split_with_true = True
                scale = round(0.5 * scale, 4)
        lz_tuple = _get_lower_zones()
        tp1, tp1_id = intermediate_target(
            target, entry, price, risk, sign, lz_tuple, tick_size,
            include_pp_early=pol.enable_pp_early,
        )
        fibo_info = _ath_fibo_confluence(bars, price, float(atr[t]))
        setup = (
            z.state
            if z.state in ("TRAP", "DOUBLE_TRAP")
            else ("PP" if z.kind == "PP" else "RANGE" if z.kind == "RANGE" else z.construct)
        )
        origin = "PP" if z.kind == "PP" else "FRVP_POC"
        ma = course_factors(bars.close)
        native_squeeze = bool(ma.squeeze[t]) if len(bars) >= 119 else None
        if tf == "1d":
            htf_1d_squeeze: bool | None = native_squeeze
        else:
            day_frame = next(
                (f for f in (ctx.display or ctx.frames) if f.tf == "1d"),
                None,
            )
            htf_1d_squeeze = day_frame.bb_squeeze if day_frame is not None else None
        meta = dict(
            policy_version="profile-2026",
            setup_type=setup,
            entry_origin=origin,
            setup_class="AUTO_LIMIT",
            entry_mode="AUTO_LIMIT",
            distance_atr=round(distance_atr, 4),
            distance_pct=candidate["distance_pct"],
            atr=float(atr[t]),
            risk_scale=scale,
            htf_trend=htf_trend,
            trend_alignment=trend_alignment,
            counter_trend_risk_scale=pol.counter_trend_risk_scale,
            pp_split_with_true=pp_split_with_true,
            fibo_confluence=fibo_info,
            zone_id=z.zone_id,
            zone_epoch=zone_epoch,
            volume_source_tf=z.volume_source_tf or tf,
            kind=z.kind,
            zone_kind=z.kind,
            zone_bottom=z.bottom,
            zone_top=z.top,
            zone_poc=z.poc,
            zone_val=z.val,
            zone_vah=z.vah,
            level_history=z.life_facts,
            base_origin=asdict(z.base_origin) if z.base_origin else None,
            pp_origin=asdict(z.break_origin) if z.break_origin else None,
            enclosing_zone_id=outer.enclosing_id,
            enclosing_tf=outer.enclosing_tf,
            protection_scope="ENCLOSING" if parent else "STRUCTURAL",
            parent_stop_policy=(
                "UNKNOWN_UNVERIFIED"
                if z.base_origin is not None and z.base_origin.relation == "UNKNOWN"
                else ("ENCLOSING_PARENT" if parent else "STRUCTURAL")
            ),
            zone_structure_low=z.structure_low,
            zone_structure_high=z.structure_high,
            structure=z.construct,
            structure_type=setup,
            state=z.state,
            trigger_type=trigger,
            tp_source=target.source,
            target_source=target.source,
            target_tf=target.tf,
            target_zone_id=target.zone_id,
            target_bottom=target.bottom,
            target_top=target.top,
            target_poc=target.poc,
            target_start_ts=target.start_ts,
            target_confirmed_ts=target.confirmed_ts,
            nearest_obstacle_price=obstacle_price,
            nearest_obstacle_r=obstacle_rr,
            nearest_obstacle_source=obstacle_source,
            tp1_price=tp1,
            tp1_zone_id=tp1_id,
            decision_close=price,
            parent_structure=fields.pop("parent", None),
            outer_low=outer.structure_low if outer.structure_low is not None else outer.bottom,
            outer_high=outer.structure_high if outer.structure_high is not None else outer.top,
            net_rr=rr,
            planned_net_rr=rr,
            volume_24h_usdt=volume_24h_usdt,
            ticker_ts_ms=now_ms - ticker_age_ms if ticker_age_ms is not None else None,
            stop_pct=stop * 100,
            bb_squeeze=native_squeeze,
            htf_1d_bb_squeeze=htf_1d_squeeze,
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
            created_at_ms=bar_close_ts,
            expires_at_ms=0,
            risk_scale=scale,
            reason=reason,
            meta_json=dumps_str(meta),
        )
        selected = StrategyEvaluation(
            strategy=STRATEGY_NAME,
            status="PLAN_FORMED",
            reason_code="PLAN_FORMED",
            linked_plan_id=pid,
            detail=reason,
            plan=plan,
            observed={
                **candidate,
                "tp1": tp1,
            },
            **fields,
        )
    return selected or existing or best or skip("ZONE_USED", "Все зоны уже отработаны")
