"""Final synchronous sizing against the current account state and venue limits."""

import math

from pt_platform.config import ExecutionConfig
from pt_platform.core.types import TradePlan
from pt_platform.execution.bingx_gateway import BingXGateway
from pt_platform.execution.oms import OrderManagementSystem
from pt_platform.execution.risk import BingXQuote, evaluate_pre_trade_risk


def size_entry(
    plan: TradePlan,
    quote: BingXQuote,
    now_ms: int,
    balance: float,
    cfg: ExecutionConfig,
    gateway: BingXGateway,
    oms: OrderManagementSystem,
    *,
    live_volume_24h_usdt: float | None,
    live_ticker_ts_ms: int | None,
    binance_mark: float | None = None,
    allow_existing_position: bool = False,
) -> tuple[float, str]:
    symbol = plan.symbol
    min_qty, step_size, tick_size, min_notional = gateway.market_rules(symbol)
    known, slots, exposure, conflict = oms.compute_reserved_risk(
        symbol=symbol,
        target_pos_side=plan.direction if gateway.hedged else "BOTH",
        quote_mark=quote.mark,
    )
    if not known:
        return 0.0, "UNKNOWN_OPEN_EXPOSURE"
    open_risk_usdt, weekly_loss_usdt = oms.compute_portfolio_risk(now_ms=now_ms)
    decision = evaluate_pre_trade_risk(
        plan=plan,
        quote=quote,
        free_balance_usdt=balance,
        open_positions_count=slots,
        open_exposure_usdt=exposure,
        has_symbol_position=conflict and not allow_existing_position,
        min_qty=min_qty,
        min_notional=min_notional,
        cfg=cfg,
        now_ms=now_ms,
        live_volume_24h_usdt=live_volume_24h_usdt,
        live_ticker_ts_ms=live_ticker_ts_ms,
        binance_mark=binance_mark,
        step_size=step_size,
        tick_size=tick_size,
        tradable_on_bingx=gateway.has_market(symbol),
        open_risk_usdt=open_risk_usdt,
        weekly_realized_loss_usdt=weekly_loss_usdt,
        is_monitoring_or_delisting=gateway.is_market_delisting_or_monitoring(symbol),
    )
    if not decision.approved:
        return 0.0, decision.reason
    amount = gateway.format_amount(symbol, decision.amount)
    if (
        not math.isfinite(amount)
        or amount > decision.amount
        or amount < min_qty
        or amount * decision.notional_usdt / decision.amount < max(5, min_notional)
    ):
        return 0.0, "INVALID_ROUNDED_AMOUNT"
    return amount, ""
