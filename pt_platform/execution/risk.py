"""Pre-Trade Risk Gate for BingX LIVE USDT-M swap execution."""

from __future__ import annotations

import math
import time
from dataclasses import dataclass
from decimal import ROUND_FLOOR, Decimal

from pt_platform.config import ExecutionConfig
from pt_platform.core.json_codec import loads
from pt_platform.core.types import TradePlan
from pt_platform.execution.entry_policy import profile_rejection
from pt_platform.strategies.common import (
    StrategyPolicy,
    check_stop_and_net_rr,
    round_tick,
    stop_too_few_ticks,
)


@dataclass(frozen=True, slots=True)
class BingXQuote:
    """Live BingX quote with independent bid/ask and mark timestamps."""

    bid: float
    ask: float
    mark: float
    ts_ms: int = 0
    mark_ts_ms: int = 0


@dataclass(frozen=True, slots=True)
class RiskEvaluation:
    """Result of Pre-Trade Risk Gate check."""

    approved: bool
    reason: str
    amount: float = 0.0
    notional_usdt: float = 0.0
    risk_usdt: float = 0.0


def evaluate_pre_trade_risk(
    *,
    plan: TradePlan,
    quote: BingXQuote,
    free_balance_usdt: float,
    open_positions_count: int,
    open_exposure_usdt: float,
    has_symbol_position: bool,
    min_qty: float,
    min_notional: float,
    cfg: ExecutionConfig,
    tradable_on_bingx: bool,
    now_ms: int | None = None,
    live_volume_24h_usdt: float | None = None,
    live_ticker_ts_ms: int | None = None,
    binance_mark: float | None = None,
    max_quote_age_ms: int = 15_000,
    step_size: float = 0.0,
    tick_size: float = 0.0,
    open_risk_usdt: float = 0.0,
    weekly_realized_loss_usdt: float = 0.0,
    is_monitoring_or_delisting: bool = False,
) -> RiskEvaluation:
    """Validate plan against kill-switch, BingX quote, rounded geometry, limits, and sizing."""
    if cfg.kill_switch:
        return RiskEvaluation(False, "KILL_SWITCH_ACTIVE")

    if cfg.delisting_filter_enabled and is_monitoring_or_delisting:
        return RiskEvaluation(False, "MARKET_DELISTING_OR_MONITORING")

    if rejection := profile_rejection(plan):
        return RiskEvaluation(False, rejection)

    if not tradable_on_bingx:
        return RiskEvaluation(False, "NOT_TRADABLE_ON_BINGX")

    if has_symbol_position:
        return RiskEvaluation(False, "SYMBOL_POSITION_ALREADY_OPEN")

    if (
        open_positions_count < 0
        or not math.isfinite(open_exposure_usdt)
        or open_exposure_usdt < 0
        or not math.isfinite(open_risk_usdt)
        or open_risk_usdt < 0
        or not math.isfinite(weekly_realized_loss_usdt)
        or weekly_realized_loss_usdt < 0
    ):
        return RiskEvaluation(False, "UNKNOWN_OPEN_EXPOSURE")
    if not all(math.isfinite(v) and v >= 0 for v in (min_qty, min_notional, step_size, tick_size)):
        return RiskEvaluation(False, "INVALID_MARKET_RULES")
    if (
        not all(
            math.isfinite(v) and v > 0
            for v in (cfg.max_exposure_usdt, cfg.max_stop_pct, cfg.risk_usdt, cfg.risk_pct)
        )
        or cfg.leverage < 1
        or not all(
            math.isfinite(v) and v >= 0
            for v in (
                cfg.min_long_volume_24h_usdt,
                cfg.min_short_volume_24h_usdt,
                cfg.min_stop_pct,
                cfg.max_basis_pct,
                cfg.stop_slippage_bps,
                cfg.max_concurrent_risk_pct,
                cfg.max_weekly_loss_pct,
                cfg.leverage_mmr,
                cfg.liquidation_safety_margin,
            )
        )
    ):
        return RiskEvaluation(False, "INVALID_RISK_BUDGET")

    if open_positions_count >= cfg.max_open_positions:
        return RiskEvaluation(False, "MAX_OPEN_POSITIONS_REACHED")

    if not (
        math.isfinite(quote.bid)
        and math.isfinite(quote.ask)
        and math.isfinite(quote.mark)
        and 0.0 < quote.bid <= quote.ask
        and quote.mark > 0.0
    ):
        return RiskEvaluation(False, "INVALID_BINGX_QUOTE")

    if now_ms is not None:
        if quote.ts_ms <= 0 or not -1000 <= now_ms - quote.ts_ms <= max_quote_age_ms:
            return RiskEvaluation(False, "STALE_BINGX_QUOTE")
        if quote.mark_ts_ms <= 0:
            return RiskEvaluation(False, "MISSING_BINGX_MARK_TIMESTAMP")
        if not -1000 <= now_ms - quote.mark_ts_ms <= max_quote_age_ms:
            return RiskEvaluation(False, "STALE_BINGX_MARK_QUOTE")
        if abs(quote.mark_ts_ms - quote.ts_ms) > 5000:
            return RiskEvaluation(False, "BINGX_QUOTE_CLOCK_SKEW")

    if (
        binance_mark is not None
        and not isinstance(binance_mark, bool)
        and math.isfinite(binance_mark)
        and binance_mark > 0.0
        and abs(quote.mark - binance_mark) / binance_mark > cfg.max_basis_pct
    ):
        return RiskEvaluation(False, "BINANCE_BINGX_BASIS_TOO_WIDE")

    if not all(math.isfinite(p) for p in (plan.entry_price, plan.sl_price, plan.tp_price)):
        return RiskEvaluation(False, "INVALID_PROFILE_PRICE")

    # Timestamp and turnover must describe the same snapshot for both LONG and SHORT.
    timestamp, volume = live_ticker_ts_ms, live_volume_24h_usdt
    if timestamp is None and volume is None:
        meta = loads(plan.meta_json)
        timestamp, volume = meta.get("ticker_ts_ms"), meta.get("volume_24h_usdt")
    now = now_ms if now_ms is not None else time.time_ns() // 1_000_000
    if (
        not isinstance(timestamp, int) or isinstance(timestamp, bool)
        or timestamp <= 0 or not -1_000 <= now - timestamp <= 600_000
    ):
        return RiskEvaluation(False, "STALE_MARKET_DATA")
    min_volume = (
        cfg.min_long_volume_24h_usdt
        if plan.direction == "LONG"
        else max(25_000_000.0, cfg.min_short_volume_24h_usdt)
    )
    if (
        isinstance(volume, bool)
        or not isinstance(volume, (int, float))
        or not math.isfinite(volume)
        or volume < min_volume
    ):
        return RiskEvaluation(
            False,
            "LONG_LOW_VOLUME" if plan.direction == "LONG" else "SHORT_LOW_VOLUME",
        )

    eff_entry = round_tick(plan.entry_price, tick_size)
    eff_sl = round_tick(
        plan.sl_price, tick_size, mode="floor" if plan.direction == "LONG" else "ceil"
    )
    eff_tp = round_tick(plan.tp_price, tick_size)

    if plan.direction == "LONG" and eff_entry >= quote.ask:
        return RiskEvaluation(False, "LIMIT_ENTRY_ALREADY_CROSSED_ASK")
    if plan.direction == "SHORT" and eff_entry <= quote.bid:
        return RiskEvaluation(False, "LIMIT_ENTRY_ALREADY_CROSSED_BID")

    if plan.entry_price <= 0.0 or eff_entry <= 0.0:
        return RiskEvaluation(False, "INVALID_ENTRY_PRICE")

    # Validate final rounded SL/entry/TP ordering
    if plan.direction == "LONG" and not (eff_sl < eff_entry < eff_tp):
        return RiskEvaluation(False, "INVALID_ROUNDED_GEOMETRY_LONG")
    if plan.direction == "SHORT" and not (eff_tp < eff_entry < eff_sl):
        return RiskEvaluation(False, "INVALID_ROUNDED_GEOMETRY_SHORT")

    if (plan.direction == "LONG" and quote.mark <= eff_sl) or (
        plan.direction == "SHORT" and quote.mark >= eff_sl
    ):
        return RiskEvaluation(False, "MARK_BEYOND_SL")
    if (plan.direction == "LONG" and quote.mark >= eff_tp) or (
        plan.direction == "SHORT" and quote.mark <= eff_tp
    ):
        return RiskEvaluation(False, "MARK_BEYOND_TP")

    stop_dist = abs(eff_entry - eff_sl)
    if stop_too_few_ticks(stop_dist, tick_size):
        return RiskEvaluation(False, "STOP_TOO_FEW_TICKS")
    stop_pct = stop_dist / eff_entry
    policy = StrategyPolicy(max_stop_pct=cfg.effective_max_stop_pct)
    floor = policy.fee_floor
    if stop_pct < floor and not math.isclose(stop_pct, floor, rel_tol=1e-12):
        return RiskEvaluation(False, "STOP_BELOW_FEE_FLOOR")
    if stop_pct < cfg.min_stop_pct and not math.isclose(stop_pct, cfg.min_stop_pct, rel_tol=1e-12):
        return RiskEvaluation(False, "STOP_TOO_TIGHT")
    if stop_pct > policy.max_stop_pct + 1e-12:
        return RiskEvaluation(False, "STOP_TOO_WIDE")
    liq_ceiling = (1.0 / cfg.leverage) - cfg.leverage_mmr - cfg.liquidation_safety_margin
    if liq_ceiling <= 0.0 or (
        stop_pct >= liq_ceiling and not math.isclose(stop_pct, liq_ceiling, rel_tol=1e-12)
    ):
        return RiskEvaluation(False, "STOP_NEAR_LIQUIDATION")
    if (
        not math.isfinite(eff_tp)
        or not check_stop_and_net_rr(
            direction=plan.direction,
            entry_price=eff_entry,
            sl_price=eff_sl,
            tp_price=eff_tp,
            is_maker=True,
            policy=policy,
        )[0]
    ):
        return RiskEvaluation(False, "INVALID_ROUNDED_NET_RR")

    if not math.isfinite(free_balance_usdt) or free_balance_usdt <= 0.0:
        return RiskEvaluation(False, "ZERO_FREE_BALANCE")

    equity_usdt = free_balance_usdt + (open_exposure_usdt / cfg.leverage)
    if (
        cfg.max_weekly_loss_pct > 0.0
        and weekly_realized_loss_usdt >= equity_usdt * cfg.max_weekly_loss_pct - 1e-9
    ):
        return RiskEvaluation(False, "MAX_WEEKLY_LOSS_REACHED")

    slippage_rate = cfg.stop_slippage_bps / 10_000.0
    effective_risk_per_unit = (
        stop_dist
        + eff_entry * (policy.maker_fee_rate + policy.spread_cost_rate)
        + eff_sl * (policy.taker_fee_rate + slippage_rate)
    )
    budget_risk = min(cfg.risk_usdt, free_balance_usdt * min(cfg.risk_pct, 0.01)) * plan.risk_scale
    if not math.isfinite(budget_risk) or budget_risk <= 0:
        return RiskEvaluation(False, "INVALID_RISK_BUDGET")
    if not math.isfinite(effective_risk_per_unit) or effective_risk_per_unit <= 0:
        return RiskEvaluation(False, "INVALID_RISK_BUDGET")
    amount = budget_risk / effective_risk_per_unit
    if not math.isfinite(amount) or (step_size > 0 and not math.isfinite(amount / step_size)):
        return RiskEvaluation(False, "INVALID_RISK_BUDGET")
    if step_size > 0.0:
        step_d = Decimal(str(step_size))
        floored = (Decimal(str(amount)) / step_d).to_integral_value(rounding=ROUND_FLOOR)
        amount = float(floored * step_d)
    notional = amount * eff_entry

    if amount < min_qty or notional < max(min_notional, 5.0):
        return RiskEvaluation(False, f"BELOW_MIN_ORDER_SIZE(notional={notional:.2f})")

    actual_risk_usdt = amount * effective_risk_per_unit
    if (
        cfg.max_concurrent_risk_pct > 0.0
        and open_risk_usdt + actual_risk_usdt > equity_usdt * cfg.max_concurrent_risk_pct + 1e-9
    ):
        return RiskEvaluation(False, "MAX_CONCURRENT_RISK_EXCEEDED")
    if notional / cfg.leverage > free_balance_usdt + 1e-9:
        return RiskEvaluation(False, "INSUFFICIENT_FREE_MARGIN")
    if notional > cfg.max_exposure_usdt:
        return RiskEvaluation(False, "SINGLE_ORDER_EXCEEDS_MAX_EXPOSURE")
    if open_exposure_usdt + notional > cfg.max_exposure_usdt:
        return RiskEvaluation(False, "MAX_EXPOSURE_EXCEEDED")

    return RiskEvaluation(
        approved=True,
        reason="OK",
        amount=amount,
        notional_usdt=notional,
        risk_usdt=budget_risk,
    )
