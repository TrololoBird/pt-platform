"""Strategy 1 — «Профиль Рынка» (`15m / 1h / 4h`).

Rules (Wave 2 — Q3, Q4, Q5):
- Explicitly separates two trigger types:
  1. `FIRST_TOUCH`: one-time first touch of a previously confirmed zone (`confirmed_idx < t`)
     consumed from `LiquidityDetectorResult.first_touch_events` with its pre-touch state.
  2. `BREAKOUT_LIMIT`: resting Post-Only limit at an unmitigated zone (`ACTIVE`, `DOUBLE_TRAP`,
     or `TRAP` with confluence) where the signal bar has NOT pierced the stop-loss.
- Ordered opposing obstacles (`zones + HIGH-tier heatmap`) with configurable `reject_near_obstacle`
  (default True, threshold = `min_net_rr`) and intermediate target check when far target > 8R.
- Countertrend falling-knife guard for `LONG BREAKOUT_LIMIT` on crash candles without hold/reclaim.
- Always returns a structured `StrategyEvaluation` for transparent DecisionTrace.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any, Literal

import numpy as np

from pt_platform.core.json_codec import dumps_str
from pt_platform.core.types import TF_MS, Direction, Timeframe, TradePlan
from pt_platform.indicators.common import OHLCVArrays
from pt_platform.indicators.disbalance_zones import DisbalanceResult, compute_disbalance_zones
from pt_platform.indicators.divergences import DivergenceResult, compute_divergences
from pt_platform.indicators.liq_heatmap import HeatmapResult, compute_liq_heatmap
from pt_platform.indicators.liquidity_detector import (
    LiquidityDetectorResult,
    LiquidityZone,
    compute_liquidity_detector,
)
from pt_platform.indicators.neon_channel import NeonChannelResult, compute_neon_channel
from pt_platform.strategies.common import (
    RejectionFunnel,
    StrategyCooldownTracker,
    StrategyEvaluation,
    StrategyPolicy,
    check_stop_and_net_rr,
    compute_expires_at_ms,
    is_direction_allowed,
)

STRATEGY_NAME = "profile_strategy"
ALLOWED_TFS: tuple[Timeframe, ...] = ("15m", "1h", "4h")

TriggerType = Literal["FIRST_TOUCH", "BREAKOUT_LIMIT"]
TpSource = Literal["STRUCTURAL", "HEATMAP", "INTERMEDIATE", "FALLBACK"]

_KIND_RU: dict[str, str] = {
    "BASE": "База",
    "MICRO_BASE": "Микро-база",
    "RANGE": "Диапазон",
    "PP": "ПереПриор",
}
_STATE_RU: dict[str, str] = {
    "ACTIVE": "активна",
    "DOUBLE_TRAP": "двойная ловушка",
    "TRAP": "ловушка",
    "MITIGATED": "снята",
}
_TP_RU: dict[str, str] = {
    "STRUCTURAL": "встречная зона",
    "HEATMAP": "пул ликвидности",
    "INTERMEDIATE": "промежуточный ориентир",
    "FALLBACK": "расчётная 2.2R",
}


def _has_confluence(
    *,
    direction: Direction,
    last_close: float,
    neon_lower_in: float,
    neon_upper_in: float,
    disb_score: float,
    has_div: bool,
) -> bool:
    if has_div:
        return True
    if direction == "LONG":
        return last_close <= neon_lower_in * 1.01 or disb_score <= -45.0
    return last_close >= neon_upper_in * 0.99 or disb_score >= 45.0


def _ordered_obstacles(
    *,
    direction: Direction,
    entry_price: float,
    risk: float,
    zones: tuple[LiquidityZone, ...],
    high_heatmap_prices: Sequence[float],
    all_heatmap_prices: Sequence[float],
) -> tuple[list[tuple[float, str, float]], list[float], list[float]]:
    """Build ordered opposing obstacles `(price, source, r_dist)` sorted closest-first."""
    obstacles: list[tuple[float, str, float]] = []
    structural: list[float] = []
    hm_cands: list[float] = []

    if direction == "LONG":
        for z in zones:
            if z.state != "MITIGATED" and z.direction == "BEAR" and z.bottom > entry_price:
                r_dist = (z.bottom - entry_price) / risk
                structural.append(z.bottom)
                obstacles.append((z.bottom, f"ZONE:{z.kind}", r_dist))
        for p in high_heatmap_prices:
            if p > entry_price:
                obstacles.append((p, "HEATMAP_HIGH", (p - entry_price) / risk))
        for p in all_heatmap_prices:
            if p > entry_price:
                hm_cands.append(p)
        obstacles.sort(key=lambda item: item[0])
    else:
        for z in zones:
            if z.state != "MITIGATED" and z.direction == "BULL" and z.top < entry_price:
                r_dist = (entry_price - z.top) / risk
                structural.append(z.top)
                obstacles.append((z.top, f"ZONE:{z.kind}", r_dist))
        for p in high_heatmap_prices:
            if p < entry_price:
                obstacles.append((p, "HEATMAP_HIGH", (entry_price - p) / risk))
        for p in all_heatmap_prices:
            if p < entry_price:
                hm_cands.append(p)
        obstacles.sort(key=lambda item: -item[0])

    return obstacles, structural, hm_cands


def _pick_target_and_obstacle(
    *,
    direction: Direction,
    entry_price: float,
    sl_price: float,
    zones: tuple[LiquidityZone, ...],
    high_heatmap_prices: Sequence[float],
    all_heatmap_prices: Sequence[float],
    intermediate_targets: Sequence[float],
    max_far_target_r: float = 8.0,
) -> tuple[float, TpSource, float | None, float | None]:
    """Return `(tp_price, tp_source, nearest_obstacle_price, nearest_obstacle_r)`."""
    risk = max(abs(entry_price - sl_price), 1e-12)
    min_tp = entry_price + 1.8 * risk if direction == "LONG" else entry_price - 1.8 * risk

    obstacles, structural, hm_cands = _ordered_obstacles(
        direction=direction,
        entry_price=entry_price,
        risk=risk,
        zones=zones,
        high_heatmap_prices=high_heatmap_prices,
        all_heatmap_prices=all_heatmap_prices,
    )
    nearest_obs = obstacles[0][0] if obstacles else None
    nearest_r = round(obstacles[0][2], 2) if obstacles else None

    if direction == "LONG":
        viable_struct = [c for c in structural if c >= min_tp]
        viable_hm = [c for c in hm_cands if c >= min_tp]
        if viable_struct and (not viable_hm or min(viable_struct) <= min(viable_hm)):
            tp, src = min(viable_struct), "STRUCTURAL"
        elif viable_hm:
            tp, src = min(viable_hm), "HEATMAP"
        else:
            tp, src = entry_price + 2.2 * risk, "FALLBACK"

        tp_r = (tp - entry_price) / risk
        if src in ("STRUCTURAL", "HEATMAP") and tp_r > max_far_target_r:
            inter = [c for c in intermediate_targets if min_tp <= c < tp]
            if inter:
                return min(inter), "INTERMEDIATE", nearest_obs, nearest_r
        return tp, src, nearest_obs, nearest_r  # type: ignore[return-value]

    viable_struct = [c for c in structural if c <= min_tp]
    viable_hm = [c for c in hm_cands if c <= min_tp]
    if viable_struct and (not viable_hm or max(viable_struct) >= max(viable_hm)):
        tp, src = max(viable_struct), "STRUCTURAL"
    elif viable_hm:
        tp, src = max(viable_hm), "HEATMAP"
    else:
        tp, src = entry_price - 2.2 * risk, "FALLBACK"

    tp_r = (entry_price - tp) / risk
    if src in ("STRUCTURAL", "HEATMAP") and tp_r > max_far_target_r:
        inter = [c for c in intermediate_targets if tp < c <= min_tp]
        if inter:
            return max(inter), "INTERMEDIATE", nearest_obs, nearest_r
    return tp, src, nearest_obs, nearest_r  # type: ignore[return-value]


def _causal_24h_return_pct(ohlcv: OHLCVArrays, tf: Timeframe) -> float | None:
    """Compute causal 24h close-to-close % return from OHLCV history."""
    bars_24h = max(86_400_000 // TF_MS[tf], 1)
    n = len(ohlcv)
    if n <= bars_24h:
        return None
    prev_c = float(ohlcv.close[n - 1 - bars_24h])
    curr_c = float(ohlcv.close[n - 1])
    if prev_c <= 1e-12:
        return None
    return ((curr_c - prev_c) / prev_c) * 100.0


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
    sl_buffer_ratio: float = 0.15,
    force_orders: Sequence[tuple[int, float]] | None = None,
    precomputed_liq: LiquidityDetectorResult | None = None,
    precomputed_hm: HeatmapResult | None = None,
    precomputed_neon: NeonChannelResult | None = None,
    precomputed_disb: DisbalanceResult | None = None,
    precomputed_div: DivergenceResult | None = None,
) -> StrategyEvaluation:
    """Evaluate closed bar `n-1` of *tf* and ALWAYS return a structured StrategyEvaluation."""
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
    liq = precomputed_liq if precomputed_liq is not None else compute_liquidity_detector(ohlcv)
    hm = (
        precomputed_hm
        if precomputed_hm is not None
        else compute_liq_heatmap(ohlcv, force_orders=force_orders)
    )
    neon = precomputed_neon if precomputed_neon is not None else compute_neon_channel(ohlcv)
    disb = precomputed_disb if precomputed_disb is not None else compute_disbalance_zones(ohlcv)
    div = precomputed_div if precomputed_div is not None else compute_divergences(ohlcv)

    last_idx = len(ohlcv) - 1
    last_bar_ts = int(ohlcv.open_ts[last_idx])
    last_close_ts = int(ohlcv.close_ts[last_idx]) if ohlcv.close_ts is not None else None
    last_open = float(ohlcv.open[last_idx])
    last_close = float(ohlcv.close[last_idx])
    last_low = float(ohlcv.low[last_idx])
    last_high = float(ohlcv.high[last_idx])

    active_hm_bands = [b for b in hm.bands if b.state == "ACTIVE"]
    hm_targets = [b.price for b in active_hm_bands]
    hm_high_targets = [b.price for b in active_hm_bands if b.tier == "HIGH"]

    # Intermediate structural references (local 40-bar swing + outer Neon Channel)
    sw_start = max(0, last_idx - 40)
    swing_hi = float(np.max(ohlcv.high[sw_start : last_idx + 1]))
    swing_lo = float(np.min(ohlcv.low[sw_start : last_idx + 1]))
    neon_up_out = float(neon.upper_outer[last_idx])
    neon_lo_out = float(neon.lower_outer[last_idx])
    ret_24h_pct = _causal_24h_return_pct(ohlcv, tf)

    # Priority 1: FIRST_TOUCH events on this exact closed bar (previously confirmed zones)
    candidates: list[tuple[LiquidityZone, TriggerType]] = []
    seen_zone_ids: set[str] = set()
    weak_ft_zone: LiquidityZone | None = None
    for ft in reversed(liq.first_touch_events):
        if ft.bar_idx == last_idx and ft.zone.confirmed_idx < last_idx:
            if not ft.reaction_ok:
                weak_ft_zone = weak_ft_zone or ft.zone
                continue
            if ft.zone.zone_id not in seen_zone_ids:
                candidates.append((ft.zone, "FIRST_TOUCH"))
                seen_zone_ids.add(ft.zone.zone_id)

    # Priority 2: Unmitigated ACTIVE / DOUBLE_TRAP / TRAP zones for BREAKOUT_LIMIT
    for z in reversed(liq.zones):
        if z.state in ("ACTIVE", "DOUBLE_TRAP", "TRAP") and z.zone_id not in seen_zone_ids:
            candidates.append((z, "BREAKOUT_LIMIT"))
            seen_zone_ids.add(z.zone_id)

    if not candidates:
        if weak_ft_zone is not None:
            return StrategyEvaluation(
                strategy=STRATEGY_NAME,
                status="WATCH",
                reason_code="WEAK_REACTION",
                direction="LONG" if weak_ft_zone.direction == "BULL" else "SHORT",
                best_candidate_zone_id=weak_ft_zone.zone_id,
                trigger_type="FIRST_TOUCH",
                detail="Первое касание зоны без подтверждённой свечной реакции",
            )
        return StrategyEvaluation(
            strategy=STRATEGY_NAME,
            status="NO_SETUP",
            reason_code="NO_CANDIDATE_ZONES",
            observed={"active_zones": 0},
            detail="Нет активных нерасторгованных зон ликвидности",
        )

    best_reject: StrategyEvaluation | None = None
    skipped_far = 0
    skipped_micro = 0
    nearest_zone_id: str | None = None

    for z, trigger_type in candidates:
        nearest_zone_id = nearest_zone_id or z.zone_id
        if z.kind == "MICRO_BASE" and z.construct != "BASE_IN_BASE":
            skipped_micro += 1
            continue
        direction: Direction = "LONG" if z.direction == "BULL" else "SHORT"
        if not is_direction_allowed(
            direction=direction,
            volume_24h_usdt=volume_24h_usdt,
            policy=pol,
        ):
            if funnel is not None:
                funnel.reject("SHORT_LOW_VOL")
            best_reject = best_reject or StrategyEvaluation(
                strategy=STRATEGY_NAME,
                status="REJECTED",
                reason_code="SHORT_LOW_VOL",
                direction=direction,
                observed={"volume_24h_usdt": round(volume_24h_usdt, 2)},
                threshold={"min_short_volume_24h_usdt": pol.min_short_volume_24h_usdt},
                best_candidate_zone_id=z.zone_id,
                trigger_type=trigger_type,
                detail="SHORT заблокирован: объём 24ч ниже порога или устарел",
            )
            continue

        has_div = (
            bool(div.bull_signal[last_idx] > 0)
            if direction == "LONG"
            else bool(div.bear_signal[last_idx] > 0)
        )
        if z.state == "TRAP" and not _has_confluence(
            direction=direction,
            last_close=last_close,
            neon_lower_in=float(neon.lower_inner[last_idx]),
            neon_upper_in=float(neon.upper_inner[last_idx]),
            disb_score=float(disb.score[last_idx]),
            has_div=has_div,
        ):
            if funnel is not None:
                funnel.reject("NO_CONFLUENCE")
            best_reject = best_reject or StrategyEvaluation(
                strategy=STRATEGY_NAME,
                status="REJECTED",
                reason_code="NO_CONFLUENCE",
                direction=direction,
                best_candidate_zone_id=z.zone_id,
                trigger_type=trigger_type,
                detail="Зона TRAP без подтверждения (нет дивергенции / Neon / Disbalance)",
            )
            continue

        zone_h = max(z.top - z.bottom, 1e-9)
        buf_mult = 0.08 if z.construct == "BASE_IN_BASE" else sl_buffer_ratio
        buffer = zone_h * buf_mult

        if direction == "LONG":
            sl_price = z.bottom - buffer
            if last_low <= sl_price or last_close < z.bottom:
                if funnel is not None:
                    funnel.reject("INVALIDATED_WICK")
                best_reject = best_reject or StrategyEvaluation(
                    strategy=STRATEGY_NAME,
                    status="REJECTED",
                    reason_code="INVALIDATED_WICK",
                    direction=direction,
                    best_candidate_zone_id=z.zone_id,
                    trigger_type=trigger_type,
                    detail="Свеча уже пробила стоп-уровень зоны",
                )
                continue
            if trigger_type == "BREAKOUT_LIMIT" and last_low > z.top + 0.45 * zone_h:
                skipped_far += 1
                continue
            # Falling-knife guard: do not catch countertrend LONG BREAKOUT_LIMIT on crash bar
            if (
                trigger_type == "BREAKOUT_LIMIT"
                and ret_24h_pct is not None
                and ret_24h_pct <= -pol.max_countertrend_drop_pct
                and last_close <= last_open
            ):
                if funnel is not None:
                    funnel.reject("FALLING_KNIFE")
                best_reject = best_reject or StrategyEvaluation(
                    strategy=STRATEGY_NAME,
                    status="REJECTED",
                    reason_code="FALLING_KNIFE",
                    direction=direction,
                    observed={"return_24h_pct": round(ret_24h_pct, 2)},
                    threshold={"max_countertrend_drop_pct": pol.max_countertrend_drop_pct},
                    best_candidate_zone_id=z.zone_id,
                    trigger_type=trigger_type,
                    detail=(
                        f"Защита от падающего ножа: падение 24ч {ret_24h_pct:.1f}% без удержания"
                    ),
                )
                continue
            entry_price = min(last_close, z.top)
            inter_targets = [swing_hi, neon_up_out]
        else:
            sl_price = z.top + buffer
            if last_high >= sl_price or last_close > z.top:
                if funnel is not None:
                    funnel.reject("INVALIDATED_WICK")
                best_reject = best_reject or StrategyEvaluation(
                    strategy=STRATEGY_NAME,
                    status="REJECTED",
                    reason_code="INVALIDATED_WICK",
                    direction=direction,
                    best_candidate_zone_id=z.zone_id,
                    trigger_type=trigger_type,
                    detail="Свеча уже пробила стоп-уровень зоны",
                )
                continue
            if trigger_type == "BREAKOUT_LIMIT" and last_high < z.bottom - 0.45 * zone_h:
                skipped_far += 1
                continue
            entry_price = max(last_close, z.bottom)
            inter_targets = [swing_lo, neon_lo_out]

        tp_price, tp_source, nearest_obs, nearest_obs_r = _pick_target_and_obstacle(
            direction=direction,
            entry_price=entry_price,
            sl_price=sl_price,
            zones=liq.zones,
            high_heatmap_prices=hm_high_targets,
            all_heatmap_prices=hm_targets,
            intermediate_targets=inter_targets,
            max_far_target_r=pol.max_far_target_r,
        )

        # Reject if the nearest opposing obstacle does not give min_net_rr
        if (
            pol.reject_near_obstacle
            and nearest_obs_r is not None
            and nearest_obs_r < pol.min_net_rr
        ):
            if funnel is not None:
                funnel.reject("NEAR_OBSTACLE")
            best_reject = best_reject or StrategyEvaluation(
                strategy=STRATEGY_NAME,
                status="REJECTED",
                reason_code="NEAR_OBSTACLE",
                direction=direction,
                observed={
                    "nearest_obstacle_price": nearest_obs,
                    "nearest_obstacle_r": nearest_obs_r,
                },
                threshold={"min_net_rr": pol.min_net_rr},
                best_candidate_zone_id=z.zone_id,
                trigger_type=trigger_type,
                detail=(
                    f"Близкое встречное препятствие ({nearest_obs_r:.2f}R < {pol.min_net_rr:.1f}R)"
                ),
            )
            continue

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
            best_reject = best_reject or StrategyEvaluation(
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
                best_candidate_zone_id=z.zone_id,
                trigger_type=trigger_type,
                detail="Стоп-лосс вне [0.5%..7%] или чистый R:R ниже порога",
            )
            continue

        if cooldown is not None:
            cd_ok, linked_pid, rem_ms = cooldown.check_cooldown(
                symbol=symbol,
                strategy=STRATEGY_NAME,
                direction=direction,
                now_ms=now_ms,
                tf=tf,
                zone_id=z.zone_id,
                trigger_type=trigger_type,
                cooldown_ms=pol.cooldown_ms,
            )
            if not cd_ok:
                if funnel is not None:
                    funnel.reject("COOLDOWN")
                best_reject = best_reject or StrategyEvaluation(
                    strategy=STRATEGY_NAME,
                    status="COOLDOWN",
                    reason_code="COOLDOWN",
                    direction=direction,
                    best_candidate_zone_id=z.zone_id,
                    trigger_type=trigger_type,
                    linked_plan_id=linked_pid,
                    cooldown_remaining_ms=rem_ms,
                    detail=f"Активен кулдаун по зоне ({rem_ms // 60_000} мин.)",
                )
                continue

        plan_id = TradePlan.make_plan_id(
            symbol=symbol,
            tf=tf,
            strategy=STRATEGY_NAME,
            strategy_bar_ts=last_bar_ts,
            direction=direction,
        )
        risk_scale = 0.5 if z.state == "TRAP" else 1.0
        meta: dict[str, Any] = {
            "zone_id": z.zone_id,
            "kind": z.kind,
            "structure": z.construct,
            "state": z.state,
            "trigger_type": trigger_type,
            "tp_source": tp_source,
            "nearest_obstacle_price": nearest_obs,
            "nearest_obstacle_r": nearest_obs_r,
            "stop_pct": round(stop_pct * 100.0, 3),
            "net_rr": round(net_rr, 3),
            "return_24h_pct": round(ret_24h_pct, 2) if ret_24h_pct is not None else None,
        }
        trig_ru = "Первое касание зоны" if trigger_type == "FIRST_TOUCH" else "Лимит у зоны"
        kind_ru = _KIND_RU.get(z.kind, z.kind)
        state_ru = _STATE_RU.get(z.state, z.state)
        tp_ru = _TP_RU.get(tp_source, tp_source)
        reason = (
            f"{trig_ru} ({kind_ru}, {state_ru}) · цель: {tp_ru} · "
            f"стоп {stop_pct * 100:.2f}%, чистый R:R {net_rr:.2f}"
        )
        plan = TradePlan(
            plan_id=plan_id,
            symbol=symbol,
            tf=tf,
            strategy=STRATEGY_NAME,
            strategy_bar_ts=last_bar_ts,
            direction=direction,
            entry_mode="POST_ONLY",
            entry_price=round(entry_price, 8),
            sl_price=round(sl_price, 8),
            tp_price=round(tp_price, 8),
            created_at_ms=now_ms,
            expires_at_ms=compute_expires_at_ms(last_bar_ts, tf, bar_close_ts=last_close_ts),
            risk_scale=risk_scale,
            reason=reason,
            meta_json=dumps_str(meta),
        )
        return StrategyEvaluation(
            strategy=STRATEGY_NAME,
            status="PLAN_FORMED",
            reason_code="PLAN_FORMED",
            direction=direction,
            observed={"stop_pct": meta["stop_pct"], "net_rr": meta["net_rr"]},
            best_candidate_zone_id=z.zone_id,
            trigger_type=trigger_type,
            linked_plan_id=plan_id,
            detail=reason,
            plan=plan,
        )

    if best_reject is not None:
        return best_reject
    if skipped_far > 0:
        return StrategyEvaluation(
            strategy=STRATEGY_NAME,
            status="WATCH",
            reason_code="ZONE_TOO_FAR",
            observed={"far_zones": skipped_far},
            best_candidate_zone_id=nearest_zone_id,
            detail=f"Цена далеко от {skipped_far} активных зон (ожидание подхода)",
        )
    if skipped_micro > 0:
        return StrategyEvaluation(
            strategy=STRATEGY_NAME,
            status="NO_SETUP",
            reason_code="MICRO_BASE_SKIPPED",
            observed={"micro_zones": skipped_micro},
            best_candidate_zone_id=nearest_zone_id,
            detail="Обнаружены только микро-базы вне старшей конструкции",
        )
    return StrategyEvaluation(
        strategy=STRATEGY_NAME,
        status="NO_SETUP",
        reason_code="NO_CANDIDATE_ZONES",
        detail="Нет подходящих зон для входа",
    )


def evaluate_profile_strategy(
    *,
    symbol: str,
    tf: Timeframe,
    ohlcv: OHLCVArrays,
    volume_24h_usdt: float,
    now_ms: int,
    policy: StrategyPolicy | None = None,
    cooldown: StrategyCooldownTracker | None = None,
    funnel: RejectionFunnel | None = None,
    sl_buffer_ratio: float = 0.15,
    force_orders: Sequence[tuple[int, float]] | None = None,
    precomputed_liq: LiquidityDetectorResult | None = None,
    precomputed_hm: HeatmapResult | None = None,
    precomputed_neon: NeonChannelResult | None = None,
    precomputed_disb: DisbalanceResult | None = None,
    precomputed_div: DivergenceResult | None = None,
) -> TradePlan | None:
    """Evaluate closed bar `n-1` of *tf* for FIRST_TOUCH or BREAKOUT_LIMIT TradePlan."""
    return evaluate_profile_strategy_detailed(
        symbol=symbol,
        tf=tf,
        ohlcv=ohlcv,
        volume_24h_usdt=volume_24h_usdt,
        now_ms=now_ms,
        policy=policy,
        cooldown=cooldown,
        funnel=funnel,
        sl_buffer_ratio=sl_buffer_ratio,
        force_orders=force_orders,
        precomputed_liq=precomputed_liq,
        precomputed_hm=precomputed_hm,
        precomputed_neon=precomputed_neon,
        precomputed_disb=precomputed_disb,
        precomputed_div=precomputed_div,
    ).plan
