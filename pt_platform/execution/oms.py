"""OMS & FSM with deterministic clientOrderId, startup reconciliation, and post-fill guards."""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Callable
from typing import Any, Literal, Protocol

import ccxt

from pt_platform.core.types import OrderState, OrderStatus, TradePlan
from pt_platform.execution.bingx_gateway import GatewayErrorKind, classify_ccxt_error
from pt_platform.execution.pnl import list_symbols_for_fill_sync, sync_fills_for_symbol
from pt_platform.execution.protection import verify_or_repair_protection_impl
from pt_platform.execution.store import (
    insert_queued_order,
    list_expired_bot_entries,
    list_in_flight_orders,
    map_ccxt_status,
    position_side_from_ccxt,
    record_oms_event,
    update_order_status,
    upsert_order_conn,
    upsert_positions_ws,
)
from pt_platform.storage.db import DBWriter

LOGGER = logging.getLogger("pt_platform.execution.oms")

ProtectionTrigger = tuple[str, Literal["LONG", "SHORT"], float, float, float, str]


class ExchangeGatewayProtocol(Protocol):
    """Protocol implemented by BingXGateway (enables clean testing without mock exchanges)."""

    hedged: bool
    position_mode_synced: bool
    mode_label: str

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
    async def fetch_order_by_client_id(self, coid: str, symbol: str) -> dict[str, Any]: ...
    async def cancel_order(self, order_id: str, symbol: str) -> dict[str, Any]: ...
    async def fetch_open_orders(self, symbol: str | None = None) -> list[dict[str, Any]]: ...
    async def fetch_positions(self, symbols: list[str] | None = None) -> list[dict[str, Any]]: ...
    async def fetch_my_trades(
        self, symbol: str, *, since: int | None = None, limit: int = 100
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
        self.last_reconcile_ms: int = 0

    def symbol_lock(self, symbol: str) -> asyncio.Lock:
        lock = self._locks.get(symbol)
        if lock is None:
            lock = asyncio.Lock()
            self._locks[symbol] = lock
        return lock

    def _emit_p0(self, msg: str, *, event_type: str = "OMS_P0", symbol: str = "") -> None:
        LOGGER.error("P0 ALERT [%s]: %s", event_type, msg)
        record_oms_event(
            self._writer,
            severity="P0",
            event_type=event_type,
            symbol=symbol,
            message=msg,
            now_ms=int(time.time() * 1000),
        )
        if self._on_p0_alert is not None:
            self._on_p0_alert(msg)

    def persist_queued_order(self, state: OrderState) -> None:
        insert_queued_order(self._writer, state)

    def _target_pos_side(self, direction: Literal["LONG", "SHORT"]) -> str:
        return direction if self._gw.hedged else "BOTH"

    def _latest_bot_entry_for_position(
        self, symbol: str, position_side: str
    ) -> tuple[str, float, float] | None:
        row = self._writer.fetchone(
            """
            SELECT plan_id, sl_price, tp_price FROM orders
            WHERE symbol = ? AND owner = 'BOT' AND role = 'ENTRY'
              AND filled > 0 AND sl_price IS NOT NULL AND tp_price IS NOT NULL
              AND (position_side = ? OR position_side = 'BOTH')
            ORDER BY updated_at_ms DESC LIMIT 1;
            """,
            (symbol, position_side),
        )
        if row is None or row["plan_id"] is None:
            return None
        return str(row["plan_id"]), float(row["sl_price"]), float(row["tp_price"])

    async def startup_reconciliation(self) -> None:
        """Reconcile open positions, orders, protection, and fills before enabling entries."""
        now_ms = int(time.time() * 1000)
        positions = await self._gw.fetch_positions()
        open_orders = await self._gw.fetch_open_orders()

        bot_filled_keys = {
            (str(r["symbol"]), str(r["position_side"]))
            for r in self._writer.fetchall(
                "SELECT DISTINCT symbol, position_side FROM orders "
                "WHERE owner = 'BOT' AND role = 'ENTRY' AND filled > 0;"
            )
        }
        bot_filled_syms = {sym for sym, _ in bot_filled_keys}
        internal_to_verify: list[tuple[str, Literal["LONG", "SHORT"], float, str]] = []

        with self._writer.transaction() as conn:
            conn.execute("DELETE FROM positions;")
            for pos in positions:
                contracts = abs(float(pos.get("contracts") or pos.get("amount") or 0.0))
                if contracts <= 0.0:
                    continue
                sym = str(pos["symbol"])
                side_str = str(pos.get("side") or "long").upper()
                direction: Literal["LONG", "SHORT"] = "SHORT" if side_str == "SHORT" else "LONG"
                pos_side = position_side_from_ccxt(pos, hedged=self._gw.hedged)
                is_bot = (sym, pos_side) in bot_filled_keys or (
                    pos_side == "BOTH" and sym in bot_filled_syms
                )
                origin = "INTERNAL" if is_bot else "EXTERNAL"
                raw_mark = pos.get("markPrice")
                mark_val = float(raw_mark) if raw_mark is not None and float(raw_mark) > 0 else None
                conn.execute(
                    """
                    INSERT OR REPLACE INTO positions (
                        symbol, position_side, side, amount, entry_price, mark_price,
                        unrealized_pnl, leverage, origin, opened_at_ms, updated_at_ms
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                    """,
                    (
                        sym, pos_side, direction, contracts,
                        float(pos.get("entryPrice") or 0.0), mark_val,
                        float(pos.get("unrealizedPnl") or 0.0),
                        float(pos.get("leverage") or 1.0), origin, now_ms, now_ms,
                    ),
                )
                if origin == "INTERNAL":
                    internal_to_verify.append((sym, direction, contracts, pos_side))

            for ord_obj in open_orders:
                if ord_obj.get("clientOrderId") or ord_obj.get("id"):
                    upsert_order_conn(conn, ord_obj, plan_id=None, now_ms=now_ms)

        for sym, direction, qty, pos_side in internal_to_verify:
            meta = self._latest_bot_entry_for_position(sym, pos_side)
            if meta is not None:
                plan_id, sl_p, tp_p = meta
                async with self.symbol_lock(sym):
                    await self.verify_or_repair_protection(
                        symbol=sym, direction=direction, expected_qty=qty,
                        sl_price=sl_p, tp_price=tp_p, plan_id=plan_id,
                    )

        await self.sync_recent_fills()
        self.reconciled = True
        self.last_reconcile_ms = int(time.time() * 1000)
        LOGGER.info(
            "Reconciliation complete: %d positions (%d internal), %d open orders",
            len(positions), len(internal_to_verify), len(open_orders),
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
            fmt_sl = self._gw.format_price(plan.symbol, plan.sl_price)
            fmt_tp = self._gw.format_price(plan.symbol, plan.tp_price)
            pos_side = self._target_pos_side(plan.direction)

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
                    sl_price=fmt_sl,
                    tp_price=fmt_tp,
                    created_at_ms=now_ms,
                    updated_at_ms=now_ms,
                    owner="BOT",
                    role="ENTRY",
                    reduce_only=False,
                    position_side=pos_side,
                    expires_at_ms=plan.expires_at_ms,
                )
            )

            try:
                resp = await self._gw.create_entry_order(
                    symbol=plan.symbol,
                    side=side,
                    order_type=order_type,
                    amount=fmt_amt,
                    price=fmt_price,
                    sl_price=fmt_sl,
                    tp_price=fmt_tp,
                    client_order_id=coid,
                    post_only=post_only,
                )
            except Exception as exc:
                kind = classify_ccxt_error(exc)
                if kind == GatewayErrorKind.AUTH_P0:
                    self._emit_p0(
                        f"BingX AuthenticationError on {plan.symbol}: {exc}",
                        event_type="AUTH_P0", symbol=plan.symbol,
                    )
                next_st = (
                    OrderStatus.REJECTED
                    if kind in (GatewayErrorKind.AUTH_P0, GatewayErrorKind.REJECT)
                    else OrderStatus.IN_FLIGHT
                )
                return update_order_status(
                    self._writer, coid, status=next_st,
                    now_ms=int(time.time() * 1000), raw_error=str(exc),
                )

            ex_id = str(resp.get("id") or "") or None
            filled = float(resp.get("filled") or 0.0)
            avg_p = float(resp["average"]) if resp.get("average") is not None else None
            raw_status = map_ccxt_status(resp.get("status"), filled=filled, amount=fmt_amt)
            final_status = update_order_status(
                self._writer, coid, status=raw_status,
                now_ms=int(time.time() * 1000), exchange_order_id=ex_id,
                filled=filled, avg_price=avg_p,
            )

            if filled > 0.0 or final_status in (OrderStatus.PARTIALLY_FILLED, OrderStatus.FILLED):
                await self.verify_or_repair_protection(
                    symbol=plan.symbol,
                    direction=plan.direction,
                    expected_qty=max(filled, 0.0),
                    sl_price=fmt_sl,
                    tp_price=fmt_tp,
                    plan_id=plan.plan_id,
                )
            return final_status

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
        """Verify SL/TP protection matches (symbol, position_side), reduceOnly, price, and qty."""
        return await verify_or_repair_protection_impl(
            writer=self._writer,
            gw=self._gw,
            emit_p0=lambda msg, etype, sym: self._emit_p0(msg, event_type=etype, symbol=sym),
            symbol=symbol,
            direction=direction,
            expected_qty=expected_qty,
            sl_price=sl_price,
            tp_price=tp_price,
            plan_id=plan_id,
        )

    def handle_ws_orders(self, orders: list[dict[str, Any]]) -> list[ProtectionTrigger]:
        """Persist WS order updates monotonically and return filled BOT entries needing guard."""
        now_ms = int(time.time() * 1000)
        triggers: list[ProtectionTrigger] = []
        with self._writer.transaction() as conn:
            for ord_obj in orders:
                coid = str(ord_obj.get("clientOrderId") or ord_obj.get("id") or "")
                if not coid:
                    continue
                _st, prev_filled, new_filled = upsert_order_conn(
                    conn, ord_obj, plan_id=None, now_ms=now_ms
                )
                if new_filled > prev_filled + 1e-12:
                    row = conn.execute(
                        "SELECT owner, role, symbol, side, sl_price, tp_price, plan_id "
                        "FROM orders WHERE client_order_id = ?;",
                        (coid,),
                    ).fetchone()
                    if (
                        row is not None
                        and str(row["owner"]) == "BOT"
                        and str(row["role"]) == "ENTRY"
                        and row["sl_price"] is not None
                        and row["tp_price"] is not None
                    ):
                        direction: Literal["LONG", "SHORT"] = (
                            "LONG" if str(row["side"]).upper() == "BUY" else "SHORT"
                        )
                        triggers.append((
                            str(row["symbol"]), direction, new_filled,
                            float(row["sl_price"]), float(row["tp_price"]),
                            str(row["plan_id"] or coid),
                        ))
        return triggers

    def handle_ws_positions(self, positions: list[dict[str, Any]]) -> list[str]:
        """Update positions monotonically and return symbols needing fill-based PnL sync."""
        now_ms = int(time.time() * 1000)
        closed_syms: set[str] = set()
        for pos in positions:
            sym = str(pos.get("symbol") or "")
            if not sym:
                continue
            pos_side = position_side_from_ccxt(pos, hedged=self._gw.hedged)
            amt = abs(float(pos.get("contracts") or pos.get("amount") or 0.0))
            prev = self._writer.fetchone(
                "SELECT amount FROM positions WHERE symbol = ? AND position_side = ?;",
                (sym, pos_side),
            )
            if prev is not None and amt < float(prev["amount"]) - 1e-12:
                closed_syms.add(sym)
        upsert_positions_ws(self._writer, positions, now_ms, hedged=self._gw.hedged)
        return sorted(closed_syms)

    async def reconcile_in_flight_and_stale(self) -> None:
        """Resolve IN_FLIGHT orders (incl. by clientOrderId) and cancel expired BOT ENTRY orders."""
        now_ms = int(time.time() * 1000)
        for coid, ex_id, sym, created_ms in list_in_flight_orders(self._writer):
            async with self.symbol_lock(sym):
                try:
                    ord_obj = (
                        await self._gw.fetch_order(ex_id, sym)
                        if ex_id
                        else await self._gw.fetch_order_by_client_id(coid, sym)
                    )
                    triggers = self.handle_ws_orders([ord_obj])
                    for t_sym, t_dir, t_qty, t_sl, t_tp, t_pid in triggers:
                        await self.verify_or_repair_protection(
                            symbol=t_sym, direction=t_dir, expected_qty=t_qty,
                            sl_price=t_sl, tp_price=t_tp, plan_id=t_pid,
                        )
                except ccxt.OrderNotFound:
                    if now_ms - created_ms >= 60_000:
                        update_order_status(
                            self._writer, coid, status=OrderStatus.EXPIRED,
                            now_ms=now_ms, raw_error="Not found on exchange after 60s",
                        )
                except Exception as exc:
                    LOGGER.debug("IN_FLIGHT check failed for %s (%s): %s", coid, sym, exc)

        for coid, ex_id, sym, side, filled, sl_p, tp_p, plan_id in list_expired_bot_entries(
            self._writer, now_ms=now_ms
        ):
            async with self.symbol_lock(sym):
                try:
                    await self._gw.cancel_order(ex_id, sym)
                    update_order_status(
                        self._writer, coid, status=OrderStatus.EXPIRED, now_ms=now_ms
                    )
                    if filled > 0.0 and sl_p is not None and tp_p is not None:
                        direction: Literal["LONG", "SHORT"] = "LONG" if side == "BUY" else "SHORT"
                        await self.verify_or_repair_protection(
                            symbol=sym, direction=direction, expected_qty=filled,
                            sl_price=sl_p, tp_price=tp_p, plan_id=plan_id or coid,
                        )
                except Exception as exc:
                    LOGGER.debug("Cancel expired BOT entry %s (%s) failed: %s", coid, sym, exc)

    async def sync_recent_fills(self, symbols: list[str] | None = None) -> int:
        """Fetch paginated per-symbol fills and reconstruct closed trades_pnl."""
        targets = symbols if symbols is not None else list_symbols_for_fill_sync(self._writer)
        total = 0
        for sym in targets:
            try:
                total += await sync_fills_for_symbol(self._writer, self._gw, sym)
            except Exception as exc:
                LOGGER.warning("sync_fills_for_symbol(%s) failed: %s", sym, exc)
        return total
