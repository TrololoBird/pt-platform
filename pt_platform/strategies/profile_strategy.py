"""Strategy 1 — «Профиль Рынка» (`15m / 1h / 4h`).

Rules (docs/MASTER_PLAN.md):
- Entry on 1st touch / near fresh unmitigated zone from PT Liquidity Detector
  (BASE, RANGE, confirmed ПП, DOUBLE_TRAP; TRAP polarity flip requires confluence).
- Timeframe trap protection: operates strictly on closed candles of the plan's own TF
  (a 4h zone triggers strictly on 4h closed candles, never from 15m stop volume).
- Stop-loss: placed strictly beyond the farthest extreme wick of the base with a 10-20%
  base-height buffer (15% default), or tighter local stop for BASE_IN_BASE.
- Hard futures stop ceiling: if stop distance exceeds policy.max_stop_pct (5-10%),
  no futures TradePlan is created.
- Take-profit: nearest opposing unmitigated zone or PT Heatmap HIGH/MEDIUM cluster.
"""

from __future__ import annotations

from pt_platform.core.types import Direction, Timeframe, TradePlan
from pt_platform.indicators.common import OHLCVArrays
from pt_platform.indicators.disbalance_zones import compute_disbalance_zones
from pt_platform.indicators.liq_heatmap import compute_liq_heatmap
from pt_platform.indicators.liquidity_detector import LiquidityZone, compute_liquidity_detector
from pt_platform.indicators.neon_channel import compute_neon_channel
from pt_platform.strategies.common import (
    StrategyCooldownTracker,
    StrategyPolicy,
    check_stop_and_net_rr,
    is_direction_allowed,
    tf_ttl_ms,
)

STRATEGY_NAME = "profile_strategy"
ALLOWED_TFS: tuple[Timeframe, ...] = ("15m", "1h", "4h")


def _has_confluence(
    *,
    direction: Direction,
    last_close: float,
    neon_lower_in: float,
    neon_upper_in: float,
    disb_score: float,
) -> bool:
    if direction == "LONG":
        return last_close <= neon_lower_in * 1.01 or disb_score <= -45.0
    return last_close >= neon_upper_in * 0.99 or disb_score >= 45.0


def _pick_target_tp(
    *,
    direction: Direction,
    entry_price: float,
    sl_price: float,
    zones: tuple[LiquidityZone, ...],
    heatmap_prices: list[float],
) -> float:
    risk = abs(entry_price - sl_price)
    min_tp = entry_price + 1.8 * risk if direction == "LONG" else entry_price - 1.8 * risk

    candidates: list[float] = []
    if direction == "LONG":
        for z in zones:
            if z.state != "MITIGATED" and z.direction == "BEAR" and z.bottom > entry_price:
                candidates.append(z.bottom)
        for p in heatmap_prices:
            if p > entry_price:
                candidates.append(p)
        viable = [c for c in candidates if c >= min_tp]
        return min(viable) if viable else entry_price + 2.2 * risk

    for z in zones:
        if z.state != "MITIGATED" and z.direction == "BULL" and z.top < entry_price:
            candidates.append(z.top)
    for p in heatmap_prices:
        if p < entry_price:
            candidates.append(p)
    viable = [c for c in candidates if c <= min_tp]
    return max(viable) if viable else entry_price - 2.2 * risk


def evaluate_profile_strategy(
    *,
    symbol: str,
    tf: Timeframe,
    ohlcv: OHLCVArrays,
    volume_24h_usdt: float,
    now_ms: int,
    policy: StrategyPolicy | None = None,
    cooldown: StrategyCooldownTracker | None = None,
    sl_buffer_ratio: float = 0.15,
) -> TradePlan | None:
    """Evaluate closed candle bar `n-1` of *tf* and emit a deterministic TradePlan if valid."""
    if tf not in ALLOWED_TFS or len(ohlcv) < 30:
        return None

    pol = policy or StrategyPolicy()
    liq = compute_liquidity_detector(ohlcv)
    hm = compute_liq_heatmap(ohlcv)
    neon = compute_neon_channel(ohlcv)
    disb = compute_disbalance_zones(ohlcv)

    last_idx = len(ohlcv) - 1
    last_bar_ts = int(ohlcv.open_ts[-1])
    last_close = float(ohlcv.close[-1])
    last_low = float(ohlcv.low[-1])
    last_high = float(ohlcv.high[-1])

    hm_targets = [b.price for b in hm.bands if b.state == "ACTIVE"]

    # Eligible zones: fresh unmitigated zones OR a zone whose 1st touch with reaction just closed
    eligible_zones = [
        z
        for z in liq.zones
        if z.state in ("ACTIVE", "DOUBLE_TRAP", "TRAP")
        or (z.state == "MITIGATED" and z.swept_idx == last_idx)
    ]
    for z in reversed(eligible_zones):
        # Standalone MICRO_BASE is visual context only; only nested BASE_IN_BASE trades
        if z.kind == "MICRO_BASE" and z.construct != "BASE_IN_BASE":
            continue
        direction: Direction = "LONG" if z.direction == "BULL" else "SHORT"
        if not is_direction_allowed(
            direction=direction,
            volume_24h_usdt=volume_24h_usdt,
            policy=pol,
        ):
            continue

        # Weakened / TRAP zones require Neon Channel or Disbalance confluence
        if z.state == "TRAP" and not _has_confluence(
            direction=direction,
            last_close=last_close,
            neon_lower_in=float(neon.lower_inner[-1]),
            neon_upper_in=float(neon.upper_inner[-1]),
            disb_score=float(disb.score[-1]),
        ):
            continue

        zone_h = max(z.top - z.bottom, 1e-9)
        buf_mult = 0.08 if z.construct == "BASE_IN_BASE" else sl_buffer_ratio
        buffer = zone_h * buf_mult

        if direction == "LONG":
            # Price must tightly approach or react off zone without breaking below SL
            if last_close < z.bottom or last_low > z.top + 0.45 * zone_h:
                continue
            entry_price = min(last_close, z.top)
            sl_price = z.bottom - buffer
        else:
            if last_close > z.top or last_high < z.bottom - 0.45 * zone_h:
                continue
            entry_price = max(last_close, z.bottom)
            sl_price = z.top + buffer

        tp_price = _pick_target_tp(
            direction=direction,
            entry_price=entry_price,
            sl_price=sl_price,
            zones=liq.zones,
            heatmap_prices=hm_targets,
        )

        ok, _stop_pct, net_rr = check_stop_and_net_rr(
            direction=direction,
            entry_price=entry_price,
            sl_price=sl_price,
            tp_price=tp_price,
            is_maker=True,
            policy=pol,
        )
        if not ok:
            continue

        if cooldown is not None and not cooldown.allow(
            symbol=symbol,
            strategy=STRATEGY_NAME,
            direction=direction,
            now_ms=now_ms,
            cooldown_ms=pol.cooldown_ms,
        ):
            continue

        plan_id = TradePlan.make_plan_id(
            symbol=symbol,
            tf=tf,
            strategy=STRATEGY_NAME,
            strategy_bar_ts=last_bar_ts,
            direction=direction,
        )
        ttl = tf_ttl_ms(tf)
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
            expires_at_ms=now_ms + ttl,
            risk_scale=1.0 if z.state != "TRAP" else 0.75,
            reason=f"{z.kind}/{z.construct}/{z.state} net_rr={net_rr:.2f}",
        )
    return None
