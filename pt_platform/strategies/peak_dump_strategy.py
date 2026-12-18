"""Strategy 2 — «Peak & Dump» (`15m / 30m` across full market).

Rules (docs/MASTER_PLAN.md):
- Operates strictly on 15m and 30m closed candles.
- Accepts strictly GOLDEN and SNIPER grade signals (DIAMOND alone does not trade).
- Prioritizes maker / Post-Only limit entry near the rejection extreme.
- Hard skip on abnormally wide signal candles where stop distance >= 2.0 * ATR_14.
- Targets 1.5 - 2.5 * ATR_14, enforces short liquidity asymmetry and cooldown.
"""

from __future__ import annotations

from pt_platform.core.types import Direction, Timeframe, TradePlan
from pt_platform.indicators.common import OHLCVArrays, atr_wilder
from pt_platform.indicators.peak_dump import compute_peak_dump
from pt_platform.strategies.common import (
    StrategyCooldownTracker,
    StrategyPolicy,
    check_stop_and_net_rr,
    is_direction_allowed,
    tf_ttl_ms,
)

STRATEGY_NAME = "peak_dump_strategy"
ALLOWED_TFS: tuple[Timeframe, ...] = ("15m", "30m")


def evaluate_peak_dump_strategy(
    *,
    symbol: str,
    tf: Timeframe,
    ohlcv: OHLCVArrays,
    volume_24h_usdt: float,
    now_ms: int,
    oi_fresh: bool = True,
    policy: StrategyPolicy | None = None,
    cooldown: StrategyCooldownTracker | None = None,
    target_atr_mult: float = 2.0,
) -> TradePlan | None:
    """Evaluate closed candle bar `n-1` of 15m/30m for GOLDEN/SNIPER Peak & Dump TradePlan."""
    if tf not in ALLOWED_TFS or len(ohlcv) < 30:
        return None

    pol = policy or StrategyPolicy()
    atr = atr_wilder(ohlcv.high, ohlcv.low, ohlcv.close, period=14)
    pd_res = compute_peak_dump(ohlcv, oi_fresh=oi_fresh)

    last_idx = len(ohlcv) - 1
    code = int(pd_res.grade_code[last_idx])
    if abs(code) < 2:
        # Must be GOLDEN (2) or SNIPER (3)
        return None

    direction: Direction = "LONG" if code > 0 else "SHORT"
    if not is_direction_allowed(
        direction=direction,
        volume_24h_usdt=volume_24h_usdt,
        policy=pol,
    ):
        return None

    atr_val = float(atr[last_idx])
    if atr_val <= 1e-12:
        return None

    bar_high = float(ohlcv.high[last_idx])
    bar_low = float(ohlcv.low[last_idx])
    bar_close = float(ohlcv.close[last_idx])
    bar_ts = int(ohlcv.open_ts[last_idx])

    if direction == "LONG":
        # Maker limit near lower rejection zone; stop beyond bar_low
        entry_price = min(bar_close, bar_low + 0.35 * (bar_high - bar_low))
        sl_price = bar_low - 0.25 * atr_val
        tp_price = entry_price + target_atr_mult * atr_val
    else:
        entry_price = max(bar_close, bar_high - 0.35 * (bar_high - bar_low))
        sl_price = bar_high + 0.25 * atr_val
        tp_price = entry_price - target_atr_mult * atr_val

    # Hard skip on abnormally wide signal candles (real stop >= 2.0 ATR)
    if abs(entry_price - sl_price) >= 2.0 * atr_val:
        return None

    ok, _stop_pct, net_rr = check_stop_and_net_rr(
        direction=direction,
        entry_price=entry_price,
        sl_price=sl_price,
        tp_price=tp_price,
        is_maker=True,
        policy=pol,
    )
    if not ok:
        return None

    if cooldown is not None and not cooldown.allow(
        symbol=symbol,
        strategy=STRATEGY_NAME,
        direction=direction,
        now_ms=now_ms,
        cooldown_ms=pol.cooldown_ms,
    ):
        return None

    grade_lbl = "SNIPER" if abs(code) == 3 else "GOLDEN"
    plan_id = TradePlan.make_plan_id(
        symbol=symbol,
        tf=tf,
        strategy=STRATEGY_NAME,
        strategy_bar_ts=bar_ts,
        direction=direction,
    )
    return TradePlan(
        plan_id=plan_id,
        symbol=symbol,
        tf=tf,
        strategy=STRATEGY_NAME,
        strategy_bar_ts=bar_ts,
        direction=direction,
        entry_mode="POST_ONLY",
        entry_price=entry_price,
        sl_price=sl_price,
        tp_price=tp_price,
        created_at_ms=now_ms,
        expires_at_ms=now_ms + tf_ttl_ms(tf),
        risk_scale=1.0 if grade_lbl == "SNIPER" else 0.8,
        reason=f"PEAK_DUMP_{grade_lbl} z={pd_res.z_dev[last_idx]:.2f} net_rr={net_rr:.2f}",
    )
