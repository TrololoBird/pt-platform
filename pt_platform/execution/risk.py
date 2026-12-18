"""Pre-Trade Risk Gate for BingX VST / Futures execution."""

from __future__ import annotations

from dataclasses import dataclass

from pt_platform.config import ExecutionConfig
from pt_platform.core.types import TradePlan


@dataclass(frozen=True, slots=True)
class BingXQuote:
    """Live BingX quote (evaluated independently from Binance prices)."""

    bid: float
    ask: float
    mark: float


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
    tradable_on_bingx: bool,
    quote: BingXQuote,
    free_balance_usdt: float,
    open_positions_count: int,
    open_exposure_usdt: float,
    has_symbol_position: bool,
    min_qty: float,
    min_notional: float,
    cfg: ExecutionConfig,
) -> RiskEvaluation:
    """Validate plan against kill-switch, BingX quote, stop ceiling, limits, and sizing."""
    if cfg.kill_switch:
        return RiskEvaluation(False, "KILL_SWITCH_ACTIVE")

    if not tradable_on_bingx:
        return RiskEvaluation(False, "NOT_TRADABLE_ON_BINGX")

    if has_symbol_position:
        return RiskEvaluation(False, "SYMBOL_POSITION_ALREADY_OPEN")

    if open_positions_count >= cfg.max_open_positions:
        return RiskEvaluation(False, "MAX_OPEN_POSITIONS_REACHED")

    if quote.bid <= 0.0 or quote.ask <= 0.0 or quote.mark <= 0.0:
        return RiskEvaluation(False, "INVALID_BINGX_QUOTE")

    # Forbid LIMIT / POST_ONLY if entry_price is already crossed on BingX
    if plan.entry_mode in ("LIMIT", "POST_ONLY"):
        if plan.direction == "LONG" and plan.entry_price >= quote.ask:
            return RiskEvaluation(False, "LIMIT_ENTRY_ALREADY_CROSSED_ASK")
        if plan.direction == "SHORT" and plan.entry_price <= quote.bid:
            return RiskEvaluation(False, "LIMIT_ENTRY_ALREADY_CROSSED_BID")

    ref_entry = plan.entry_price if plan.entry_mode != "MARKET" else (
        quote.ask if plan.direction == "LONG" else quote.bid
    )
    if ref_entry <= 0.0:
        return RiskEvaluation(False, "INVALID_ENTRY_PRICE")

    stop_dist = abs(ref_entry - plan.sl_price)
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
