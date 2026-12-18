"""OMS & FSM with deterministic clientOrderId, startup reconciliation, and post-fill guards."""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Callable
from typing import Any, Literal, Protocol

from pt_platform.core.types import OrderState, OrderStatus, TradePlan
from pt_platform.execution.bingx_gateway import GatewayErrorKind, classify_ccxt_error
from pt_platform.execution.store import (
    insert_queued_order,
    list_in_flight_orders,
    list_stale_working_orders,
    map_ccxt_status,
    record_closed_trade,
    record_fill,
    update_order_status,
    upsert_order_conn,
    upsert_positions_ws,
)
from pt_platform.storage.db import DBWriter

LOGGER = logging.getLogger("pt_platform.execution.oms")


class ExchangeGatewayProtocol(Protocol):
    """Protocol implemented by BingXGateway (enables clean testing without mock exchanges)."""

    hedged: bool

    def format_price(self, symbol: str, price: float) -> float: ...
    def format_amount(self, symbol: str, amount: float) -> float: ...
    async def create_entry_order(
        self,
        *,
        symbol: str,
        side: Literal["buy", "sell"],
        order_type: Literal["limit", "market"],
        amount: float,
        price: float | None,
        sl_price: float,
        tp_price: float,
        client_order_id: str,
        post_only: bool,
    ) -> dict[str, Any]: ...
    async def place_protection_order(
        self,
        *,
        symbol: str,
        close_side: Literal["buy", "sell"],
        kind: Literal["STOP_MARKET", "TAKE_PROFIT_MARKET"],
        amount: float,
        trigger_price: float,
        client_order_id: str,
    ) -> dict[str, Any]: ...
    async def emergency_close_position(
        self,
        *,
        symbol: str,
        close_side: Literal["buy", "sell"],
        amount: float,
        client_order_id: str,
    ) -> dict[str, Any]: ...
    async def fetch_order(self, order_id: str, symbol: str) -> dict[str, Any]: ...
    async def cancel_order(self, order_id: str, symbol: str) -> dict[str, Any]: ...
    async def fetch_open_orders(self, symbol: str | None = None) -> list[dict[str, Any]]: ...
    async def fetch_positions(self, symbols: list[str] | None = None) -> list[dict[str, Any]]: ...
    async def fetch_my_trades(
        self, symbol: str | None = None, limit: int = 50
    ) -> list[dict[str, Any]]: ...


def make_client_order_id(plan_id: str, suffix: str = "entry") -> str:
    """Build deterministic <=36 char clientOrderId persisted before network send."""
    clean = plan_id.replace("-", "")[:20]
    return f"pt_{clean}_{suffix}"[:36]


class OrderManagementSystem:
    """Per-symbol locked OMS managing execution.db state and exchange protection."""

    def __init__(
        self,
        *,
        writer: DBWriter,
        gateway: ExchangeGatewayProtocol,
        on_p0_alert: Callable[[str], None] | None = None,
    ) -> None:
        self._writer = writer
        self._gw = gateway
        self._on_p0_alert = on_p0_alert
        self._locks: dict[str, asyncio.Lock] = {}
        self.reconciled: bool = False

    def symbol_lock(self, symbol: str) -> asyncio.Lock:
        lock = self._locks.get(symbol)
        if lock is None:
            lock = asyncio.Lock()
            self._locks[symbol] = lock
        return lock

    def _emit_p0(self, msg: str) -> None:
        LOGGER.error("P0 ALERT: %s", msg)
        if self._on_p0_alert is not None:
            self._on_p0_alert(msg)

    def persist_queued_order(self, state: OrderState) -> None:
        insert_queued_order(self._writer, state)

    async def startup_reconciliation(self) -> None:
        """Reconcile open orders and positions before enabling new plans."""
        now_ms = int(time.time() * 1000)
        positions = await self._gw.fetch_positions()
        open_orders = await self._gw.fetch_open_orders()

        known_symbols = {
            str(r["symbol"])
            for r in self._writer.fetchall("SELECT DISTINCT symbol FROM orders;")
        }
        with self._writer.transaction() as conn:
            conn.execute("DELETE FROM positions;")
            for pos in positions:
                contracts = abs(float(pos.get("contracts") or pos.get("amount") or 0.0))
                if contracts <= 0.0:
                    continue
                sym = str(pos["symbol"])
                side = str(pos.get("side") or "long").upper()
                origin = "INTERNAL" if sym in known_symbols else "EXTERNAL"
                conn.execute(
                    """
                    INSERT OR REPLACE INTO positions (
                        symbol, side, amount, entry_price, mark_price, unrealized_pnl,
                        leverage, origin, updated_at_ms
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?);
                    """,
                    (
                        sym,
                        side,
                        contracts,
                        float(pos.get("entryPrice") or 0.0),
                        float(pos.get("markPrice") or 0.0),
                        float(pos.get("unrealizedPnl") or 0.0),
                        float(pos.get("leverage") or 1.0),
                        origin,
                        now_ms,
                    ),
                )

            for ord_obj in open_orders:
                coid = str(ord_obj.get("clientOrderId") or ord_obj.get("id") or "")
                if coid:
                    upsert_order_conn(conn, ord_obj, plan_id=None, now_ms=now_ms)

        self.reconciled = True
        LOGGER.info(
            "Startup reconciliation complete: %d positions, %d open orders",
            len(positions),
            len(open_orders),
        )

    async def execute_plan(self, plan: TradePlan, *, amount: float) -> OrderStatus:
        """Execute a validated TradePlan under per-symbol lock with post-fill protection guard."""
        if not self.reconciled:
            raise RuntimeError("OMS cannot execute plans before startup reconciliation")

        async with self.symbol_lock(plan.symbol):
            now_ms = int(time.time() * 1000)
            coid = make_client_order_id(plan.plan_id, "entry")
            side: Literal["buy", "sell"] = "buy" if plan.direction == "LONG" else "sell"
            order_type: Literal["limit", "market"] = (
                "market" if plan.entry_mode == "MARKET" else "limit"
            )
            post_only = plan.entry_mode == "POST_ONLY"
            fmt_amt = self._gw.format_amount(plan.symbol, amount)
            fmt_price = (
                self._gw.format_price(plan.symbol, plan.entry_price)
                if order_type == "limit"
                else None
            )

            self.persist_queued_order(
                OrderState(
                    client_order_id=coid,
                    exchange_order_id=None,
                    plan_id=plan.plan_id,
                    symbol=plan.symbol,
                    side="BUY" if side == "buy" else "SELL",
                    order_type=order_type.upper(),
                    status=OrderStatus.QUEUED,
                    price=fmt_price,
                    amount=fmt_amt,
                    filled=0.0,
                    avg_price=None,
                    sl_price=self._gw.format_price(plan.symbol, plan.sl_price),
                    tp_price=self._gw.format_price(plan.symbol, plan.tp_price),
                    created_at_ms=now_ms,
                    updated_at_ms=now_ms,
                )
            )

            try:
                resp = await self._gw.create_entry_order(
                    symbol=plan.symbol,
                    side=side,
                    order_type=order_type,
                    amount=fmt_amt,
                    price=fmt_price,
                    sl_price=plan.sl_price,
                    tp_price=plan.tp_price,
                    client_order_id=coid,
                    post_only=post_only,
                )
            except Exception as exc:
                kind = classify_ccxt_error(exc)
                if kind == GatewayErrorKind.AUTH_P0:
                    self._emit_p0(f"BingX AuthenticationError on {plan.symbol}: {exc}")
                next_st = (
                    OrderStatus.REJECTED
                    if kind in (GatewayErrorKind.AUTH_P0, GatewayErrorKind.REJECT)
                    else OrderStatus.IN_FLIGHT
                )
                update_order_status(
                    self._writer,
                    coid,
                    status=next_st,
                    now_ms=int(time.time() * 1000),
                    raw_error=str(exc),
                )
                return next_st

            ex_id = str(resp.get("id") or "") or None
            filled = float(resp.get("filled") or 0.0)
            avg_p = float(resp["average"]) if resp.get("average") is not None else None
            status = map_ccxt_status(resp.get("status"), filled=filled, amount=fmt_amt)
            update_order_status(
                self._writer,
                coid,
                status=status,
                now_ms=int(time.time() * 1000),
                exchange_order_id=ex_id,
                filled=filled,
                avg_price=avg_p,
            )

            # Mandatory post-fill protection check for MARKET in BOTH mode or PARTIALLY_FILLED
            needs_guard = (
                (order_type == "market" and not self._gw.hedged and filled > 0.0)
                or status == OrderStatus.PARTIALLY_FILLED
                or (status == OrderStatus.FILLED and not self._gw.hedged)
            )
            if needs_guard:
                await self.verify_or_repair_protection(
                    symbol=plan.symbol,
                    direction=plan.direction,
                    expected_qty=filled,
                    sl_price=plan.sl_price,
                    tp_price=plan.tp_price,
                    plan_id=plan.plan_id,
                )
            return status

    async def verify_or_repair_protection(
        self,
        *,
        symbol: str,
        direction: Literal["LONG", "SHORT"],
        expected_qty: float,
        sl_price: float,
        tp_price: float,
        plan_id: str,
    ) -> bool:
        """Verify SL/TP protection matches actual positionAmt; repair or emergency-close."""
        positions = await self._gw.fetch_positions([symbol])
        pos_amt = sum(
            abs(float(p.get("contracts") or p.get("amount") or 0.0))
            for p in positions
            if str(p.get("symbol")) == symbol
        )
        target_qty = pos_amt if pos_amt > 0.0 else expected_qty
        if target_qty <= 0.0:
            return True

        open_orders = await self._gw.fetch_open_orders(symbol)
        sl_qty = 0.0
        tp_qty = 0.0
        stale_prot_ids: list[str] = []
        for o in open_orders:
            otype = str(o.get("type") or "").upper()
            has_sl = o.get("stopLossPrice") is not None or "STOP" in otype
            has_tp = o.get("takeProfitPrice") is not None or "TAKE_PROFIT" in otype
            amt = float(o.get("remaining") or o.get("amount") or 0.0)
            if has_sl and "TAKE_PROFIT" not in otype:
                sl_qty += amt
                if o.get("id"):
                    stale_prot_ids.append(str(o["id"]))
            elif has_tp:
                tp_qty += amt
                if o.get("id"):
                    stale_prot_ids.append(str(o["id"]))

        tol = max(target_qty * 0.01, 1e-8)
        if abs(sl_qty - target_qty) <= tol and abs(tp_qty - target_qty) <= tol:
            return True

        close_side: Literal["buy", "sell"] = "sell" if direction == "LONG" else "buy"
        for oid in stale_prot_ids:
            try:
                await self._gw.cancel_order(oid, symbol)
            except Exception as exc:
                LOGGER.warning("Cancel stale protection %s failed: %s", oid, exc)

        try:
            await self._gw.place_protection_order(
                symbol=symbol,
                close_side=close_side,
                kind="STOP_MARKET",
                amount=target_qty,
                trigger_price=sl_price,
                client_order_id=make_client_order_id(plan_id, "sl"),
            )
            await self._gw.place_protection_order(
                symbol=symbol,
                close_side=close_side,
                kind="TAKE_PROFIT_MARKET",
                amount=target_qty,
                trigger_price=tp_price,
                client_order_id=make_client_order_id(plan_id, "tp"),
            )
            return True
        except Exception as exc:
            self._emit_p0(
                f"Protection repair failed on {symbol} (qty={target_qty}): {exc}. "
                "Executing emergency market close!"
            )
            try:
                await self._gw.emergency_close_position(
                    symbol=symbol,
                    close_side=close_side,
                    amount=target_qty,
                    client_order_id=make_client_order_id(plan_id, "emg"),
                )
            except Exception as close_exc:
                self._emit_p0(f"EMERGENCY CLOSE FAILED on {symbol}: {close_exc}")
            return False

    def handle_ws_orders(self, orders: list[dict[str, Any]]) -> None:
        now_ms = int(time.time() * 1000)
        with self._writer.transaction() as conn:
            for ord_obj in orders:
                if ord_obj.get("clientOrderId") or ord_obj.get("id"):
                    upsert_order_conn(conn, ord_obj, plan_id=None, now_ms=now_ms)

    def handle_ws_positions(self, positions: list[dict[str, Any]]) -> None:
        now_ms = int(time.time() * 1000)
        for pos in positions:
            sym = str(pos.get("symbol") or "")
            if not sym:
                continue
            amt = abs(float(pos.get("contracts") or pos.get("amount") or 0.0))
            if amt <= 0.0:
                prev = self._writer.fetchone(
                    "SELECT side, amount, entry_price, mark_price, updated_at_ms "
                    "FROM positions WHERE symbol = ?;",
                    (sym,),
                )
                if prev is not None and float(prev["amount"]) > 0.0:
                    exit_p = float(
                        pos.get("markPrice") or prev["mark_price"] or prev["entry_price"]
                    )
                    entry_p = float(prev["entry_price"])
                    p_amt = float(prev["amount"])
                    est_fee = (entry_p + exit_p) * p_amt * 0.0005
                    record_closed_trade(
                        self._writer,
                        trade_id=f"{sym}_{now_ms}",
                        plan_id=None,
                        symbol=sym,
                        side=str(prev["side"]),
                        entry_price=entry_p,
                        exit_price=exit_p,
                        amount=p_amt,
                        fee_total=est_fee,
                        opened_at_ms=int(prev["updated_at_ms"]),
                        closed_at_ms=now_ms,
                    )
        upsert_positions_ws(self._writer, positions, now_ms)

    async def reconcile_in_flight_and_stale(self, *, max_working_age_ms: int = 1_800_000) -> None:
        """Resolve IN_FLIGHT orders via fetch_order and cancel stale WORKING limits."""
        now_ms = int(time.time() * 1000)
        for coid, ex_id, sym in list_in_flight_orders(self._writer):
            if not ex_id:
                continue
            try:
                ord_obj = await self._gw.fetch_order(ex_id, sym)
                with self._writer.transaction() as conn:
                    upsert_order_conn(conn, ord_obj, plan_id=None, now_ms=now_ms)
            except Exception as exc:
                LOGGER.debug("IN_FLIGHT check failed for %s (%s): %s", coid, sym, exc)

        cutoff = now_ms - max_working_age_ms
        for coid, ex_id, sym in list_stale_working_orders(self._writer, older_than_ms=cutoff):
            try:
                await self._gw.cancel_order(ex_id, sym)
                update_order_status(self._writer, coid, status=OrderStatus.EXPIRED, now_ms=now_ms)
            except Exception as exc:
                LOGGER.debug("Cancel stale WORKING order %s (%s) failed: %s", coid, sym, exc)

    async def sync_recent_fills(self, symbol: str | None = None) -> int:
        """Fetch recent exchange fills and persist them idempotently into fills."""
        trades = await self._gw.fetch_my_trades(symbol, limit=50)
        inserted = 0
        for tr in trades:
            fid = str(tr.get("id") or "")
            if not fid:
                continue
            fee_obj = tr.get("fee") or {}
            if record_fill(
                self._writer,
                fill_id=fid,
                client_order_id=str(tr.get("clientOrderId") or "") or None,
                exchange_order_id=str(tr.get("order") or "") or None,
                symbol=str(tr.get("symbol") or symbol or ""),
                side=str(tr.get("side") or "buy").upper(),
                price=float(tr.get("price") or 0.0),
                amount=float(tr.get("amount") or 0.0),
                fee=float(fee_obj.get("cost") or 0.0),
                fee_currency=str(fee_obj.get("currency") or "USDT"),
                ts_ms=int(tr.get("timestamp") or time.time() * 1000),
            ):
                inserted += 1
        return inserted
