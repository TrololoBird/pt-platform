"""Strategy 2 — «Peak & Dump» (`15m / 30m` across full market).

Rules:
- Operates strictly on 15m and 30m closed candles.
- Accepts strictly GOLDEN and SNIPER grade signals (DIAMOND alone does not trade).
- Prioritizes maker / Post-Only limit entry near the rejection extreme.
- Hard skip on abnormally wide signal candles evaluated strictly against PREVIOUS ATR
  (`atr[last_idx - 1]`, before the outlier bar distorts ATR), with separate thresholds
  for 15m (2.2 * prev_atr) and 30m (1.9 * prev_atr).
- Anchors `expires_at_ms` to bar close_ts and records structured `meta_json`.
"""

from __future__ import annotations

from pt_platform.core.json_codec import dumps_str
from pt_platform.core.types import Direction, Timeframe, TradePlan
from pt_platform.indicators.common import OHLCVArrays, atr_wilder
from pt_platform.indicators.peak_dump import PeakDumpResult, compute_peak_dump
from pt_platform.strategies.common import (
    RejectionFunnel,
    StrategyCooldownTracker,
    StrategyPolicy,
    check_stop_and_net_rr,
    compute_expires_at_ms,
    is_direction_allowed,
)

STRATEGY_NAME = "peak_dump_strategy"
ALLOWED_TFS: tuple[Timeframe, ...] = ("15m", "30m")

_MAX_STOP_PREV_ATR: dict[Timeframe, float] = {
    "15m": 2.2,
    "30m": 1.9,
}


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
    funnel: RejectionFunnel | None = None,
    target_atr_mult: float = 2.0,
    record_cooldown_immediately: bool = False,
    precomputed_pd: PeakDumpResult | None = None,
) -> TradePlan | None:
    """Evaluate closed bar `n-1` of 15m/30m for GOLDEN/SNIPER Peak & Dump TradePlan."""
    if tf not in ALLOWED_TFS or len(ohlcv) < 30:
        return None

    pol = policy or StrategyPolicy()
    atr = atr_wilder(ohlcv.high, ohlcv.low, ohlcv.close, period=14)
    pd_res = (
        precomputed_pd
        if precomputed_pd is not None
        else compute_peak_dump(ohlcv, oi_fresh=oi_fresh)
    )

    last_idx = len(ohlcv) - 1
    code = int(pd_res.grade_code[last_idx])
    if abs(code) < 2:
        return None

    direction: Direction = "LONG" if code > 0 else "SHORT"
    if not is_direction_allowed(
        direction=direction,
        volume_24h_usdt=volume_24h_usdt,
        policy=pol,
    ):
        if funnel is not None:
            funnel.reject("SHORT_LOW_VOL")
        return None

    prev_atr = float(atr[last_idx - 1])
    atr_val = float(atr[last_idx])
    if prev_atr <= 1e-12 or atr_val <= 1e-12:
        return None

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

    # Check candle stop width strictly against previous ATR (uncontaminated by outlier candle)
    max_mult = _MAX_STOP_PREV_ATR[tf]
    if abs(entry_price - sl_price) >= max_mult * prev_atr:
        if funnel is not None:
            funnel.reject("WIDE_CANDLE")
        return None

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
        return None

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
            return None

    grade_lbl = "SNIPER" if abs(code) == 3 else "GOLDEN"
    plan_id = TradePlan.make_plan_id(
        symbol=symbol,
        tf=tf,
        strategy=STRATEGY_NAME,
        strategy_bar_ts=bar_ts,
        direction=direction,
    )
    expires_at = compute_expires_at_ms(bar_ts, tf, bar_close_ts)
    meta = {
        "grade": grade_lbl,
        "z_dev": round(float(pd_res.z_dev[last_idx]), 3),
        "v_spike": round(float(pd_res.v_spike[last_idx]), 3),
        "prev_atr": round(prev_atr, 6),
        "tp_source": "ATR_TARGET",
        "stop_pct": round(stop_pct, 5),
        "net_rr": round(net_rr, 3),
    }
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
        expires_at_ms=expires_at,
        risk_scale=1.0 if grade_lbl == "SNIPER" else 0.8,
        reason=f"PEAK_DUMP_{grade_lbl} z={pd_res.z_dev[last_idx]:.2f} net_rr={net_rr:.2f}",
        meta_json=dumps_str(meta),
    )
