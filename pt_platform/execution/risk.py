"""Pre-Trade Risk Gate for BingX VST / Futures execution."""

from __future__ import annotations

import math
from dataclasses import dataclass

from pt_platform.config import ExecutionConfig
from pt_platform.core.types import TradePlan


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
    tradable_on_bingx: bool = True,
    now_ms: int | None = None,
    max_quote_age_ms: int = 15_000,
    step_size: float = 0.0,
    tick_size: float = 0.0,
) -> RiskEvaluation:
    """Validate plan against kill-switch, BingX quote, rounded geometry, limits, and sizing."""
    if cfg.kill_switch:
        return RiskEvaluation(False, "KILL_SWITCH_ACTIVE")

    if not tradable_on_bingx:
        return RiskEvaluation(False, "NOT_TRADABLE_ON_BINGX")

    if has_symbol_position:
        return RiskEvaluation(False, "SYMBOL_POSITION_ALREADY_OPEN")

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
        if quote.ts_ms <= 0 or (now_ms - quote.ts_ms) > max_quote_age_ms:
            return RiskEvaluation(False, "STALE_BINGX_QUOTE")
        if quote.mark_ts_ms > 0 and (now_ms - quote.mark_ts_ms) > max_quote_age_ms:
            return RiskEvaluation(False, "STALE_BINGX_MARK_QUOTE")
        if quote.mark_ts_ms > 0 and abs(quote.mark_ts_ms - quote.ts_ms) > 30_000:
            return RiskEvaluation(False, "BINGX_QUOTE_CLOCK_SKEW")

    # Apply tick rounding preview if tick_size is known
    def _round_tick(val: float) -> float:
        if tick_size > 0.0:
            return round(round(val / tick_size) * tick_size, 12)
        return val

    eff_entry = _round_tick(plan.entry_price)
    eff_sl = _round_tick(plan.sl_price)
    eff_tp = _round_tick(plan.tp_price)

    if plan.entry_mode in ("LIMIT", "POST_ONLY"):
        if plan.direction == "LONG" and eff_entry >= quote.ask:
            return RiskEvaluation(False, "LIMIT_ENTRY_ALREADY_CROSSED_ASK")
        if plan.direction == "SHORT" and eff_entry <= quote.bid:
            return RiskEvaluation(False, "LIMIT_ENTRY_ALREADY_CROSSED_BID")
        ref_entry = eff_entry
    else:
        ref_entry = quote.ask if plan.direction == "LONG" else quote.bid

    if ref_entry <= 0.0:
        return RiskEvaluation(False, "INVALID_ENTRY_PRICE")

    # Validate final rounded SL/entry/TP ordering (for both LIMIT and MARKET)
    if plan.direction == "LONG" and not (eff_sl < ref_entry < eff_tp):
        return RiskEvaluation(False, "INVALID_ROUNDED_GEOMETRY_LONG")
    if plan.direction == "SHORT" and not (eff_tp < ref_entry < eff_sl):
        return RiskEvaluation(False, "INVALID_ROUNDED_GEOMETRY_SHORT")

    stop_dist = abs(ref_entry - eff_sl)
    stop_pct = stop_dist / ref_entry
    if stop_pct <= 1e-6:
        return RiskEvaluation(False, "ZERO_STOP_DISTANCE")
    if stop_pct > cfg.max_stop_pct:
        return RiskEvaluation(False, f"STOP_EXCEEDS_CEILING({stop_pct:.4f})")

    if free_balance_usdt <= 0.0:
        return RiskEvaluation(False, "ZERO_FREE_BALANCE")

    cost_pct = 0.0004 if plan.entry_mode == "POST_ONLY" else 0.0012
    effective_risk_per_unit = stop_dist + ref_entry * cost_pct
    if effective_risk_per_unit <= 0.0:
        return RiskEvaluation(False, "INVALID_UNIT_RISK")

    budget_risk = min(cfg.risk_usdt, free_balance_usdt * cfg.risk_pct) * max(plan.risk_scale, 0.1)
    amount = budget_risk / effective_risk_per_unit
    if step_size > 0.0:
        amount = math.floor(amount / step_size) * step_size
    notional = amount * ref_entry

    if amount < min_qty or notional < max(min_notional, 5.0):
        return RiskEvaluation(False, f"BELOW_MIN_ORDER_SIZE(notional={notional:.2f})")

    if open_exposure_usdt + notional > cfg.max_exposure_usdt:
        return RiskEvaluation(False, "MAX_EXPOSURE_EXCEEDED")

    return RiskEvaluation(
        approved=True,
        reason="OK",
        amount=amount,
        notional_usdt=notional,
        risk_usdt=budget_risk,
    )
