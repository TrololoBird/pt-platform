"""Strategy 1 — «Профиль Рынка» (`15m / 1h / 4h`).

Rules (P0.3 fixed):
- Explicitly separates two trigger types:
  1. `FIRST_TOUCH`: one-time first touch of a previously confirmed zone (`confirmed_idx < t`)
     consumed from `LiquidityDetectorResult.first_touch_events` with its pre-touch state.
  2. `BREAKOUT_LIMIT`: resting Post-Only limit on an unmitigated zone (`ACTIVE`, `DOUBLE_TRAP`,
     or `TRAP` with confluence) where the signal bar has NOT pierced the stop-loss.
- Zero blind entries on already `MITIGATED` zones.
- Stop-loss: extreme wick + 10-20% base height (15% default, 8% for `BASE_IN_BASE`),
  strictly capped to [0.5%, 7%] for futures.
- Records structured `meta_json`: `zone_id`, `trigger_type`, `nearest_obstacle_price`,
  `nearest_obstacle_r`, `tp_source` (`STRUCTURAL` | `HEATMAP` | `FALLBACK`), `stop_pct`, `net_rr`.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Literal

from pt_platform.core.json_codec import dumps_str
from pt_platform.core.types import Direction, Timeframe, TradePlan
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
    StrategyPolicy,
    check_stop_and_net_rr,
    compute_expires_at_ms,
    is_direction_allowed,
)

STRATEGY_NAME = "profile_strategy"
ALLOWED_TFS: tuple[Timeframe, ...] = ("15m", "1h", "4h")

TriggerType = Literal["FIRST_TOUCH", "BREAKOUT_LIMIT"]
TpSource = Literal["STRUCTURAL", "HEATMAP", "FALLBACK"]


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


def _pick_target_and_obstacle(
    *,
    direction: Direction,
    entry_price: float,
    sl_price: float,
    zones: tuple[LiquidityZone, ...],
    heatmap_prices: list[float],
) -> tuple[float, TpSource, float | None, float | None]:
    """Return `(tp_price, tp_source, nearest_obstacle_price, nearest_obstacle_r)`."""
    risk = max(abs(entry_price - sl_price), 1e-12)
    min_tp = entry_price + 1.8 * risk if direction == "LONG" else entry_price - 1.8 * risk

    structural: list[float] = []
    hm_cands: list[float] = []
    if direction == "LONG":
        for z in zones:
            if z.state != "MITIGATED" and z.direction == "BEAR" and z.bottom > entry_price:
                structural.append(z.bottom)
        for p in heatmap_prices:
            if p > entry_price:
                hm_cands.append(p)
        all_obs = structural + hm_cands
        nearest_obs = min(all_obs) if all_obs else None
        nearest_r = (
            round((nearest_obs - entry_price) / risk, 2) if nearest_obs is not None else None
        )
        viable_struct = [c for c in structural if c >= min_tp]
        viable_hm = [c for c in hm_cands if c >= min_tp]
        if viable_struct and (not viable_hm or min(viable_struct) <= min(viable_hm)):
            return min(viable_struct), "STRUCTURAL", nearest_obs, nearest_r
        if viable_hm:
            return min(viable_hm), "HEATMAP", nearest_obs, nearest_r
        return entry_price + 2.2 * risk, "FALLBACK", nearest_obs, nearest_r

    for z in zones:
        if z.state != "MITIGATED" and z.direction == "BULL" and z.top < entry_price:
            structural.append(z.top)
    for p in heatmap_prices:
        if p < entry_price:
            hm_cands.append(p)
    all_obs = structural + hm_cands
    nearest_obs = max(all_obs) if all_obs else None
    nearest_r = round((entry_price - nearest_obs) / risk, 2) if nearest_obs is not None else None
    viable_struct = [c for c in structural if c <= min_tp]
    viable_hm = [c for c in hm_cands if c <= min_tp]
    if viable_struct and (not viable_hm or max(viable_struct) >= max(viable_hm)):
        return max(viable_struct), "STRUCTURAL", nearest_obs, nearest_r
    if viable_hm:
        return max(viable_hm), "HEATMAP", nearest_obs, nearest_r
    return entry_price - 2.2 * risk, "FALLBACK", nearest_obs, nearest_r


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
    record_cooldown_immediately: bool = False,
    force_orders: Sequence[tuple[int, float]] | None = None,
    precomputed_liq: LiquidityDetectorResult | None = None,
    precomputed_hm: HeatmapResult | None = None,
    precomputed_neon: NeonChannelResult | None = None,
    precomputed_disb: DisbalanceResult | None = None,
    precomputed_div: DivergenceResult | None = None,
) -> TradePlan | None:
    """Evaluate closed bar `n-1` of *tf* for FIRST_TOUCH (priority) or BREAKOUT_LIMIT TradePlan."""
    if tf not in ALLOWED_TFS or len(ohlcv) < 30:
        return None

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
    last_close_ts = (
        int(ohlcv.close_ts[last_idx]) if ohlcv.close_ts is not None else None
    )
    last_close = float(ohlcv.close[last_idx])
    last_low = float(ohlcv.low[last_idx])
    last_high = float(ohlcv.high[last_idx])

    hm_targets = [b.price for b in hm.bands if b.state == "ACTIVE"]

    # Build ordered candidate list: (zone, trigger_type)
    # Priority 1: FIRST_TOUCH events on this exact closed bar (previously confirmed zones)
    candidates: list[tuple[LiquidityZone, TriggerType]] = []
    seen_zone_ids: set[str] = set()
    for ft in reversed(liq.first_touch_events):
        if (
            ft.bar_idx == last_idx
            and ft.zone.confirmed_idx < last_idx
            and ft.reaction_ok
            and ft.zone.zone_id not in seen_zone_ids
        ):
            candidates.append((ft.zone, "FIRST_TOUCH"))
            seen_zone_ids.add(ft.zone.zone_id)

    # Priority 2: Unmitigated ACTIVE / DOUBLE_TRAP / TRAP zones for BREAKOUT_LIMIT
    for z in reversed(liq.zones):
        if z.state in ("ACTIVE", "DOUBLE_TRAP", "TRAP") and z.zone_id not in seen_zone_ids:
            candidates.append((z, "BREAKOUT_LIMIT"))
            seen_zone_ids.add(z.zone_id)

    for z, trigger_type in candidates:
        if z.kind == "MICRO_BASE" and z.construct != "BASE_IN_BASE":
            continue
        direction: Direction = "LONG" if z.direction == "BULL" else "SHORT"
        if not is_direction_allowed(
            direction=direction,
            volume_24h_usdt=volume_24h_usdt,
            policy=pol,
        ):
            if funnel is not None:
                funnel.reject("SHORT_LOW_VOL")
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
            continue

        zone_h = max(z.top - z.bottom, 1e-9)
        buf_mult = 0.08 if z.construct == "BASE_IN_BASE" else sl_buffer_ratio
        buffer = zone_h * buf_mult

        if direction == "LONG":
            sl_price = z.bottom - buffer
            # Reject if current bar already invalidated the stop-loss
            if last_low <= sl_price or last_close < z.bottom:
                if funnel is not None:
                    funnel.reject("INVALIDATED_WICK")
                continue
            if trigger_type == "BREAKOUT_LIMIT" and last_low > z.top + 0.45 * zone_h:
                continue
            entry_price = min(last_close, z.top)
        else:
            sl_price = z.top + buffer
            if last_high >= sl_price or last_close > z.top:
                if funnel is not None:
                    funnel.reject("INVALIDATED_WICK")
                continue
            if trigger_type == "BREAKOUT_LIMIT" and last_high < z.bottom - 0.45 * zone_h:
                continue
            entry_price = max(last_close, z.bottom)

        tp_price, tp_source, nearest_obs, nearest_obs_r = _pick_target_and_obstacle(
            direction=direction,
            entry_price=entry_price,
            sl_price=sl_price,
            zones=liq.zones,
            heatmap_prices=hm_targets,
        )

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
            continue

        if cooldown is not None:
            allowed = (
                cooldown.allow(
                    symbol=symbol,
                    strategy=STRATEGY_NAME,
                    direction=direction,
                    now_ms=now_ms,
                    cooldown_ms=pol.cooldown_ms,
                )
                if record_cooldown_immediately
                else cooldown.is_allowed(
                    symbol=symbol,
                    strategy=STRATEGY_NAME,
                    direction=direction,
                    now_ms=now_ms,
                    cooldown_ms=pol.cooldown_ms,
                )
            )
            if not allowed:
                if funnel is not None:
                    funnel.reject("COOLDOWN")
                continue

        plan_id = TradePlan.make_plan_id(
            symbol=symbol,
            tf=tf,
            strategy=STRATEGY_NAME,
            strategy_bar_ts=last_bar_ts,
            direction=direction,
        )
        expires_at = compute_expires_at_ms(last_bar_ts, tf, last_close_ts)
        meta = {
            "zone_id": z.zone_id,
            "zone_kind": z.kind,
            "zone_construct": z.construct,
            "zone_state": z.state,
            "trigger_type": trigger_type,
            "nearest_obstacle_price": nearest_obs,
            "nearest_obstacle_r": nearest_obs_r,
            "tp_source": tp_source,
            "stop_pct": round(stop_pct, 5),
            "net_rr": round(net_rr, 3),
        }
        return TradePlan(
            plan_id=plan_id,
            symbol=symbol,
            tf=tf,
            strategy=STRATEGY_NAME,
            strategy_bar_ts=last_bar_ts,
            direction=direction,
            entry_mode="POST_ONLY",
            entry_price=entry_price,
            sl_price=sl_price,
            tp_price=tp_price,
            created_at_ms=now_ms,
            expires_at_ms=expires_at,
            risk_scale=1.0 if z.state != "TRAP" else 0.75,
            reason=f"{trigger_type}/{z.kind}/{z.construct}/{z.state} net_rr={net_rr:.2f}",
            meta_json=dumps_str(meta),
        )
    return None
