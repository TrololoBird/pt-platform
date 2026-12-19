"""Cohesive OMS & FSM: ownership (P0.4), BOTH/Hedge (P0.5), SL/TP protection (P0.6),
restart recovery (P0.7), atomic risk reservation (P0.8), P0 isolation (P0.9), and FIFO PnL.
"""

from __future__ import annotations

import asyncio
import logging
import time
import uuid
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, Literal, Protocol

import ccxt

from pt_platform.core.types import OrderState, OrderStatus, TradePlan
from pt_platform.execution.bingx_gateway import GatewayErrorKind, classify_ccxt_error
from pt_platform.storage.db import DBWriter
from pt_platform.storage.execution_store import (
    clear_protection_pending,
    infer_order_meta,
    insert_queued_order,
    list_expired_bot_entries,
    list_non_terminal_orders,
    list_protection_pending_entries,
    load_known_bot_coids,
    position_direction_and_side,
    record_closed_trade_conn,
    record_fill,
    record_oms_event,
    update_order_status,
    upsert_order_conn,
)

LOGGER = logging.getLogger("pt_platform.execution.oms")

ProtectionTrigger = tuple[str, Literal["LONG", "SHORT"], float, float, float, str, str]


class ExchangeGatewayProtocol(Protocol):
    """Protocol implemented by BingXGateway."""

    hedged: bool
    position_mode_synced: bool
    mode_label: Literal["VST", "LIVE"]
    account_id: str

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


@dataclass
class _OpenLot:
    side: str  # "LONG" or "SHORT"
    qty: float
    price: float
    fee_per_unit: float
    opened_at_ms: int
    plan_id: str | None


def make_client_order_id(plan_id: str, suffix: str = "entry") -> str:
    """Build deterministic <=36 char clientOrderId persisted before network send."""
    clean = plan_id.replace("-", "")[:20]
    return f"pt_{clean}_{suffix}"[:36]


def _make_unique_coid(plan_id: str, tag: str) -> str:
    """Unique attempt clientOrderId (never modulo-10000 collisions)."""
    clean = plan_id.replace("-", "")[:16]
    uid = uuid.uuid4().hex[:8]
    return f"pt_{clean}_{tag}_{uid}"[:36]


def _extract_trigger_price(ord_obj: dict[str, Any], *, is_sl: bool) -> float:
    raw_info = ord_obj.get("info")
    info: dict[str, Any] = raw_info if isinstance(raw_info, dict) else {}
    raw = ord_obj.get("stopLossPrice") if is_sl else ord_obj.get("takeProfitPrice")
    if raw is None:
        raw = ord_obj.get("triggerPrice") or ord_obj.get("stopPrice") or info.get("stopPrice")
    return float(raw or 0.0)


def reconstruct_trades_pnl_from_fills(
    writer: DBWriter,
    symbol: str,
    *,
    account_id: str = "default",
    mode: str = "VST",
) -> int:
    """Atomically rebuild FIFO closed-trade PnL strictly scoped to (account_id, mode, symbol)."""
    rows = writer.fetchall(
        """
        SELECT f.fill_id, f.position_side, f.side, f.price, f.amount,
               f.fee, f.fee_currency, f.ts_ms,
               COALESCE(o1.plan_id, o2.plan_id) AS plan_id,
               COALESCE(o1.owner, o2.owner, 'EXTERNAL') AS owner
        FROM fills f
        LEFT JOIN orders o1
               ON o1.account_id = f.account_id AND o1.mode = f.mode AND o1.symbol = f.symbol
              AND f.client_order_id IS NOT NULL AND o1.client_order_id = f.client_order_id
        LEFT JOIN orders o2
               ON o2.account_id = f.account_id AND o2.mode = f.mode AND o2.symbol = f.symbol
              AND f.exchange_order_id IS NOT NULL AND o2.exchange_order_id = f.exchange_order_id
        WHERE f.account_id = ? AND f.mode = ? AND f.symbol = ?
        ORDER BY f.ts_ms ASC, f.fill_id ASC;
        """,
        (account_id, mode, symbol),
    )

    _QUOTE_CCYS = {"USDT", "VST", "USDC"}
    lots_by_ps: dict[str, deque[_OpenLot]] = {}
    closed_records: list[
        tuple[str, str | None, str, str, float, float, float, float, str, bool, str, int, int]
    ] = []

    for r in rows:
        fill_id = str(r["fill_id"])
        ps = str(r["position_side"] or "BOTH")
        side_raw = str(r["side"]).upper()
        fill_dir = "LONG" if side_raw == "BUY" else "SHORT"
        qty = float(r["amount"])
        price = float(r["price"])
        fee = float(r["fee"])
        fee_ccy = str(r["fee_currency"] or "USDT").upper()
        ts_ms = int(r["ts_ms"])
        plan_id = str(r["plan_id"]) if r["plan_id"] is not None else None
        is_bot = str(r["owner"]) == "BOT"
        if qty <= 0.0 or price <= 0.0:
            continue
        fee_in_quote = fee_ccy in _QUOTE_CCYS
        fee_per_unit = (fee / qty) if fee_in_quote else 0.0
        fee_incomplete = (fee > 0.0) and (not fee_in_quote)
        lots = lots_by_ps.setdefault(ps, deque())

        # Match against opposite open BOT lots (FIFO); mark external closes explicitly
        remaining = qty
        match_idx = 0
        while remaining > 1e-12 and lots and lots[0].side != fill_dir:
            lot = lots[0]
            closed_qty = min(remaining, lot.qty)
            total_fee = closed_qty * (lot.fee_per_unit + fee_per_unit)
            trade_id = f"{account_id}_{mode}_{symbol}_{ps}_{fill_id}_{match_idx}"
            close_origin = "BOT" if is_bot else "EXTERNAL"
            closed_records.append(
                (
                    trade_id,
                    lot.plan_id or plan_id,
                    ps,
                    lot.side,
                    lot.price,
                    price,
                    closed_qty,
                    total_fee,
                    fee_ccy,
                    fee_incomplete,
                    close_origin,
                    lot.opened_at_ms,
                    ts_ms,
                )
            )
            lot.qty -= closed_qty
            remaining -= closed_qty
            match_idx += 1
            if lot.qty <= 1e-12:
                lots.popleft()

        if remaining > 1e-12 and is_bot:
            lots.append(
                _OpenLot(
                    side=fill_dir,
                    qty=remaining,
                    price=price,
                    fee_per_unit=fee_per_unit,
                    opened_at_ms=ts_ms,
                    plan_id=plan_id,
                )
            )

    written = 0
    with writer.transaction() as conn:
        conn.execute(
            "DELETE FROM trades_pnl WHERE account_id = ? AND mode = ? AND symbol = ?;",
            (account_id, mode, symbol),
        )
        for (
            trade_id,
            plan_id,
            ps,
            side,
            ep,
            xp,
            amt,
            fee_tot,
            f_ccy,
            f_inc,
            c_orig,
            open_ms,
            close_ms,
        ) in closed_records:
            if record_closed_trade_conn(
                conn,
                trade_id=trade_id,
                plan_id=plan_id,
                symbol=symbol,
                position_side=ps,
                side=side,
                entry_price=ep,
                exit_price=xp,
                amount=amt,
                fee_total=fee_tot,
                fee_currency=f_ccy,
                fee_incomplete=f_inc,
                close_origin=c_orig,
                opened_at_ms=open_ms,
                closed_at_ms=close_ms,
                account_id=account_id,
                mode=mode,
            ):
                written += 1
    return written


class OrderManagementSystem:
    """Cohesive per-symbol locked OMS managing execution.db state & BingX protection."""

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
        self.auth_locked: bool = False

    @property
    def account_id(self) -> str:
        return self._gw.account_id

    @property
    def mode(self) -> Literal["VST", "LIVE"]:
        return self._gw.mode_label

    def symbol_lock(self, symbol: str) -> asyncio.Lock:
        lock = self._locks.get(symbol)
        if lock is None:
            lock = asyncio.Lock()
            self._locks[symbol] = lock
        return lock

    def _safe_emit_p0(self, msg: str, *, event_type: str = "OMS_P0", symbol: str = "") -> None:
        """Emit P0 alert with strict fault isolation (P0.9: never interrupts emergency_close)."""
        LOGGER.error("P0 ALERT [%s]: %s", event_type, msg)
        try:
            record_oms_event(
                self._writer,
                severity="P0",
                event_type=event_type,
                symbol=symbol,
                message=msg,
                now_ms=int(time.time() * 1000),
                account_id=self.account_id,
                mode=self.mode,
            )
        except Exception as exc:
            LOGGER.critical("Failed to persist P0 event [%s]: %s", event_type, exc)
        if self._on_p0_alert is not None:
            try:
                self._on_p0_alert(msg)
            except Exception as exc:
                LOGGER.critical("P0 alert callback failed [%s]: %s", event_type, exc)

    def persist_queued_order(self, state: OrderState) -> None:
        insert_queued_order(self._writer, state)

    def _target_pos_side(self, direction: Literal["LONG", "SHORT"]) -> str:
        return direction if self._gw.hedged else "BOTH"

    def _bot_net_position_qty(
        self,
        *,
        symbol: str,
        position_side: str,
        direction: Literal["LONG", "SHORT"],
    ) -> float | None:
        """Compute proven net BOT remaining qty from BOT-linked fills (None if no fills yet)."""
        rows = self._writer.fetchall(
            """
            SELECT f.side, f.amount
            FROM fills f
            LEFT JOIN orders o1
                   ON o1.account_id = f.account_id AND o1.mode = f.mode AND o1.symbol = f.symbol
                  AND f.client_order_id IS NOT NULL AND o1.client_order_id = f.client_order_id
            LEFT JOIN orders o2
                   ON o2.account_id = f.account_id AND o2.mode = f.mode AND o2.symbol = f.symbol
                  AND f.exchange_order_id IS NOT NULL AND o2.exchange_order_id = f.exchange_order_id
            WHERE f.account_id = ? AND f.mode = ? AND f.symbol = ? AND f.position_side = ?
              AND COALESCE(o1.owner, o2.owner, 'EXTERNAL') = 'BOT'
            ORDER BY f.ts_ms ASC, f.fill_id ASC;
            """,
            (self.account_id, self.mode, symbol, position_side),
        )
        if not rows:
            return None
        signed = 0.0
        for r in rows:
            amt = float(r["amount"])
            if str(r["side"]).upper() == "BUY":
                signed += amt
            else:
                signed -= amt
        if direction == "LONG":
            return max(signed, 0.0)
        return max(-signed, 0.0)

    def _prove_position_ownership(
        self,
        *,
        symbol: str,
        position_side: str,
        direction: Literal["LONG", "SHORT"],
        contracts: float,
    ) -> tuple[Literal["INTERNAL", "EXTERNAL", "UNKNOWN"], tuple[str, float, float, str] | None]:
        """Provably determine position ownership from BOT-linked fills/orders per position_side."""
        expected_side = "BUY" if direction == "LONG" else "SELL"
        rows = self._writer.fetchall(
            """
            SELECT client_order_id, plan_id, filled, sl_price, tp_price, updated_at_ms
            FROM orders
            WHERE account_id = ? AND mode = ? AND symbol = ?
              AND owner = 'BOT' AND role = 'ENTRY' AND side = ?
              AND position_side = ? AND filled > 0
            ORDER BY updated_at_ms DESC;
            """,
            (self.account_id, self.mode, symbol, expected_side, position_side),
        )
        if not rows:
            return "EXTERNAL", None
        latest = rows[0]
        if latest["plan_id"] is None or latest["sl_price"] is None or latest["tp_price"] is None:
            return "UNKNOWN", None

        # Prefer proven net remainder from BOT-linked fills; fall back to latest entry if fills lag
        bot_net = self._bot_net_position_qty(
            symbol=symbol, position_side=position_side, direction=direction
        )
        proven_qty = (
            bot_net
            if bot_net is not None
            else sum(float(r["filled"]) for r in rows)
        )

        if proven_qty <= 1e-8:
            return "EXTERNAL", None
        if contracts > proven_qty + max(proven_qty * 0.005, 1e-8):
            return "UNKNOWN", None
        return "INTERNAL", (
            str(latest["plan_id"]),
            float(latest["sl_price"]),
            float(latest["tp_price"]),
            str(latest["client_order_id"]),
        )

    async def startup_reconciliation(self) -> bool:
        """Reconcile ALL non-terminal orders, positions, protection & fills before enabling entries.

        Returns True ONLY if all BOT positions are verified protected (P0.6 & P0.7).
        """
        now_ms = int(time.time() * 1000)

        # 1. Resolve ALL non-terminal BOT orders first (QUEUED/IN_FLIGHT/SUBMITTED/WORKING/PARTIAL)
        await self.resolve_non_terminal_orders()

        # 2. Fetch fresh exchange open orders & positions
        open_orders = await self._gw.fetch_open_orders()
        positions = await self._gw.fetch_positions()

        with self._writer.transaction() as conn:
            for ord_obj in open_orders:
                upsert_order_conn(
                    conn,
                    ord_obj,
                    account_id=self.account_id,
                    mode=self.mode,
                    now_ms=now_ms,
                    hedged=self._gw.hedged,
                )

        # 3. Reconcile positions with strict ownership & BOTH/Hedge direction normalization
        internal_to_verify: list[
            tuple[str, Literal["LONG", "SHORT"], float, str, str, float, float, str]
        ] = []
        deferred_p0: list[tuple[str, str, str]] = []
        with self._writer.transaction() as conn:
            conn.execute(
                "DELETE FROM positions WHERE account_id = ? AND mode = ?;",
                (self.account_id, self.mode),
            )
            for pos in positions:
                direction, pos_side, contracts = position_direction_and_side(
                    pos, hedged=self._gw.hedged
                )
                if contracts <= 0.0:
                    continue
                sym = str(pos.get("symbol") or "")
                if not sym or direction is None:
                    deferred_p0.append(
                        (
                            f"Ambiguous position direction on {sym}; blocking auto-management",
                            "AMBIGUOUS_POSITION_SIDE",
                            sym,
                        )
                    )
                    continue
                origin, bot_meta = self._prove_position_ownership(
                    symbol=sym,
                    position_side=pos_side,
                    direction=direction,
                    contracts=contracts,
                )
                if origin == "UNKNOWN":
                    deferred_p0.append(
                        (
                            f"Mixed/unknown ownership on {sym} ({pos_side} qty={contracts}); "
                            "auto-management blocked",
                            "MIXED_OWNERSHIP",
                            sym,
                        )
                    )
                raw_mark = pos.get("markPrice")
                mark_val = float(raw_mark) if raw_mark is not None and float(raw_mark) > 0 else None
                ev_ts = int(pos.get("timestamp") or now_ms)
                conn.execute(
                    """
                    INSERT OR REPLACE INTO positions (
                        account_id, mode, symbol, position_side, side, amount, entry_price,
                        mark_price, unrealized_pnl, leverage, origin,
                        opened_at_ms, event_ts_ms, updated_at_ms
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                    """,
                    (
                        self.account_id,
                        self.mode,
                        sym,
                        pos_side,
                        direction,
                        contracts,
                        float(pos.get("entryPrice") or 0.0),
                        mark_val,
                        float(pos.get("unrealizedPnl") or 0.0),
                        float(pos.get("leverage") or 1.0),
                        origin,
                        now_ms,
                        ev_ts,
                        now_ms,
                    ),
                )
                if origin == "INTERNAL" and bot_meta is not None:
                    plan_id, sl_p, tp_p, coid = bot_meta
                    internal_to_verify.append(
                        (sym, direction, contracts, pos_side, plan_id, sl_p, tp_p, coid)
                    )

        # Emit deferred P0 alerts AFTER positions transaction commits (prevents nested txn crash)
        for p0_msg, p0_type, p0_sym in deferred_p0:
            self._safe_emit_p0(p0_msg, event_type=p0_type, symbol=p0_sym)

        # 4. Verify/repair protection for every INTERNAL position & pending entries
        all_ok = True
        for sym, direction, qty, _ps, plan_id, sl_p, tp_p, coid in internal_to_verify:
            async with self.symbol_lock(sym):
                ok = await self.verify_or_repair_protection(
                    symbol=sym,
                    direction=direction,
                    expected_qty=qty,
                    sl_price=sl_p,
                    tp_price=tp_p,
                    plan_id=plan_id,
                    entry_coid=coid,
                )
                if not ok:
                    all_ok = False

        pending_ok = await self.process_protection_pending()
        if not pending_ok:
            all_ok = False

        await self.sync_recent_fills()
        self.reconciled = all_ok
        self.last_reconcile_ms = int(time.time() * 1000)
        return all_ok

    async def resolve_non_terminal_orders(self) -> None:
        """Resolve QUEUED/IN_FLIGHT/SUBMITTED/WORKING/PARTIALLY_FILLED orders by both IDs (P0.7)."""
        now_ms = int(time.time() * 1000)
        rows = list_non_terminal_orders(self._writer, account_id=self.account_id, mode=self.mode)
        for r in rows:
            coid = str(r["client_order_id"])
            ex_id = str(r["exchange_order_id"]) if r["exchange_order_id"] else None
            sym = str(r["symbol"])
            created_ms = int(r["created_at_ms"])
            async with self.symbol_lock(sym):
                try:
                    fetched = (
                        await self._gw.fetch_order(ex_id, sym)
                        if ex_id
                        else await self._gw.fetch_order_by_client_id(coid, sym)
                    )
                    with self._writer.transaction() as conn:
                        upsert_order_conn(
                            conn,
                            fetched,
                            account_id=self.account_id,
                            mode=self.mode,
                            now_ms=int(time.time() * 1000),
                            hedged=self._gw.hedged,
                        )
                except ccxt.OrderNotFound:
                    # P0.7: NEVER clear IN_FLIGHT on OrderNotFound without checking positions
                    age_ms = now_ms - created_ms
                    if age_ms > 60_000:
                        pos_list = await self._gw.fetch_positions([sym])
                        has_pos = any(
                            position_direction_and_side(p, hedged=self._gw.hedged)[2] > 0.0
                            for p in pos_list
                        )
                        if not has_pos:
                            update_order_status(
                                self._writer,
                                client_order_id=coid,
                                status=OrderStatus.REJECTED,
                                now_ms=now_ms,
                                raw_error="OrderNotFound verified with zero position",
                            )
                except ccxt.AuthenticationError as exc:
                    self.auth_locked = True
                    self._safe_emit_p0(
                        f"BingX auth error during reconciliation: {exc}",
                        event_type="AUTH_P0",
                        symbol=sym,
                    )
                    raise
                except Exception as exc:
                    LOGGER.debug("Order resolve retry for %s (%s): %s", coid, sym, exc)

    async def process_protection_pending(self) -> bool:
        """Verify protection for all BOT ENTRY orders with `protection_pending = 1` (P0.6)."""
        rows = list_protection_pending_entries(
            self._writer, account_id=self.account_id, mode=self.mode
        )
        all_ok = True
        for r in rows:
            coid = str(r["client_order_id"])
            sym = str(r["symbol"])
            side_str = str(r["side"]).upper()
            direction: Literal["LONG", "SHORT"] = "LONG" if side_str == "BUY" else "SHORT"
            filled = float(r["filled"])
            sl_p = float(r["sl_price"]) if r["sl_price"] is not None else 0.0
            tp_p = float(r["tp_price"]) if r["tp_price"] is not None else 0.0
            plan_id = str(r["plan_id"] or coid)
            if sl_p <= 0.0 or tp_p <= 0.0:
                continue
            async with self.symbol_lock(sym):
                ok = await self.verify_or_repair_protection(
                    symbol=sym,
                    direction=direction,
                    expected_qty=filled,
                    sl_price=sl_p,
                    tp_price=tp_p,
                    plan_id=plan_id,
                    entry_coid=coid,
                )
                if not ok:
                    all_ok = False
        return all_ok

    async def verify_or_repair_protection(
        self,
        *,
        symbol: str,
        direction: Literal["LONG", "SHORT"],
        expected_qty: float,
        sl_price: float,
        tp_price: float,
        plan_id: str,
        entry_coid: str | None = None,
    ) -> bool:
        """Verify SL/TP; preserve valid SL if only TP needs repair; emergency close if SL fails.

        Fixes P0.4 (never touches EXTERNAL orders), P0.5 (BOTH & Hedge), P0.6 (no stop-less window,
        re-reads exchange state after repair), and P0.9 (isolated P0 alert emission).
        """
        target_ps = self._target_pos_side(direction)
        close_side: Literal["buy", "sell"] = "sell" if direction == "LONG" else "buy"
        close_side_up = "SELL" if direction == "LONG" else "BUY"

        try:
            positions = await self._gw.fetch_positions([symbol])
        except Exception as exc:
            self._safe_emit_p0(
                f"Failed to fetch position for protection check on {symbol}: {exc}",
                event_type="PROTECTION_CHECK_ERROR",
                symbol=symbol,
            )
            return False

        pos_amt = 0.0
        for p in positions:
            if str(p.get("symbol")) != symbol:
                continue
            p_dir, ps, amt = position_direction_and_side(p, hedged=self._gw.hedged)
            if amt <= 0.0:
                continue
            if ps == target_ps and p_dir == direction:
                pos_amt += amt

        if pos_amt <= 0.0:
            # E2: After a non-zero fill, distinguish REST lag from confirmed closure by fills
            if expected_qty > 0.0:
                bot_rem = self._bot_net_position_qty(
                    symbol=symbol, position_side=target_ps, direction=direction
                )
                if bot_rem is not None and bot_rem > 1e-8:
                    LOGGER.info(
                        "REST position=0 on %s while bot fills show %.6g; keeping pending",
                        symbol,
                        bot_rem,
                    )
                    return False
            if entry_coid:
                clear_protection_pending(self._writer, client_order_id=entry_coid)
            return True

        # E2: Never auto-modify protection on unproven / mixed external positions
        if expected_qty > 0.0 and pos_amt > expected_qty * 1.01 + 1e-8:
            orig, _ = self._prove_position_ownership(
                symbol=symbol,
                position_side=target_ps,
                direction=direction,
                contracts=pos_amt,
            )
            if orig != "INTERNAL":
                self._safe_emit_p0(
                    f"Mixed/unproven ownership on {symbol} ({target_ps}): "
                    f"exchange={pos_amt}, expected={expected_qty}. Blocking auto-repair.",
                    event_type="UNPROVEN_OWNERSHIP",
                    symbol=symbol,
                )
                return False

        try:
            open_orders = await self._gw.fetch_open_orders(symbol)
        except Exception as exc:
            self._safe_emit_p0(
                f"Failed to fetch open orders for protection check on {symbol}: {exc}",
                event_type="PROTECTION_CHECK_ERROR",
                symbol=symbol,
            )
            return False

        with self._writer.transaction() as conn:
            known_bot = load_known_bot_coids(conn, account_id=self.account_id, mode=self.mode)

        sl_qty = 0.0
        tp_qty = 0.0
        sl_price_ok = True
        tp_price_ok = True
        bot_sl_ids: list[str] = []
        bot_tp_ids: list[str] = []

        for o in open_orders:
            owner, role, reduce_only, ps = infer_order_meta(
                o, known_bot_coids=known_bot, hedged=self._gw.hedged
            )
            # P0.4: NEVER count or cancel EXTERNAL/manual orders!
            if owner != "BOT":
                continue
            if not reduce_only or role not in ("SL", "TP"):
                continue
            if ps != target_ps:
                continue
            if str(o.get("side") or "").upper() != close_side_up:
                continue
            amt = float(o.get("remaining") or o.get("amount") or 0.0)
            oid = str(o.get("id") or "")
            if role == "SL":
                trig = _extract_trigger_price(o, is_sl=True)
                if trig <= 0.0 or abs(trig - sl_price) / max(sl_price, 1e-9) > 0.003:
                    sl_price_ok = False
                sl_qty += amt
                if oid:
                    bot_sl_ids.append(oid)
            elif role == "TP":
                trig = _extract_trigger_price(o, is_sl=False)
                if trig <= 0.0 or abs(trig - tp_price) / max(tp_price, 1e-9) > 0.003:
                    tp_price_ok = False
                tp_qty += amt
                if oid:
                    bot_tp_ids.append(oid)

        tol = max(pos_amt * 0.01, 1e-8)
        sl_ok = sl_price_ok and abs(sl_qty - pos_amt) <= tol
        tp_ok = tp_price_ok and abs(tp_qty - pos_amt) <= tol

        if sl_ok and tp_ok:
            if entry_coid:
                clear_protection_pending(self._writer, client_order_id=entry_coid)
            return True

        now_ms = int(time.time() * 1000)

        # Step 1 (E3): Repair SL first if missing/invalid — strictly isolated from TP!
        if not sl_ok:
            sl_repaired = False
            try:
                new_sl_coid = _make_unique_coid(plan_id, "sl")
                sl_resp = await self._gw.place_protection_order(
                    symbol=symbol,
                    close_side=close_side,
                    kind="STOP_MARKET",
                    amount=pos_amt,
                    trigger_price=sl_price,
                    client_order_id=new_sl_coid,
                )
                new_sl_id = str(
                    sl_resp.get("id")
                    or (sl_resp.get("info") or {}).get("orderId")
                    or (sl_resp.get("info") or {}).get("triggerOrderId")
                    or ""
                )
                if not (new_sl_id or sl_resp.get("clientOrderId")):
                    raise RuntimeError("Exchange returned empty SL order response")
                with self._writer.transaction() as conn:
                    upsert_order_conn(
                        conn,
                        sl_resp,
                        account_id=self.account_id,
                        mode=self.mode,
                        plan_id=plan_id,
                        now_ms=now_ms,
                        hedged=self._gw.hedged,
                    )
                    c_id = str(sl_resp.get("clientOrderId") or new_sl_id)
                    conn.execute(
                        "UPDATE orders SET owner='BOT', role='SL', reduce_only=1, "
                        "position_side=? WHERE client_order_id=?;",
                        (target_ps, c_id),
                    )
                # Confirm new SL is actually live on BingX before cancelling old SL
                fresh_orders = await self._gw.fetch_open_orders(symbol)
                sl_confirmed = False
                for fo in fresh_orders:
                    raw_fo_info = fo.get("info")
                    fo_info: dict[str, Any] = raw_fo_info if isinstance(raw_fo_info, dict) else {}
                    fo_ids = {
                        str(fo.get("id") or ""),
                        str(fo_info.get("orderId") or ""),
                        str(fo_info.get("triggerOrderId") or ""),
                    }
                    fo_ids.discard("")
                    if new_sl_id and new_sl_id in fo_ids:
                        sl_confirmed = True
                        break
                    # Fallback match by side, positionSide, type, triggerPrice & qty
                    _, f_role, f_ro, f_ps = infer_order_meta(
                        fo, known_bot_coids=known_bot, hedged=self._gw.hedged
                    )
                    if (
                        f_role == "SL"
                        and f_ro
                        and f_ps == target_ps
                        and str(fo.get("side") or "").upper() == close_side_up
                    ):
                        f_trig = _extract_trigger_price(fo, is_sl=True)
                        f_amt = float(fo.get("remaining") or fo.get("amount") or 0.0)
                        if (
                            f_trig > 0.0
                            and abs(f_trig - sl_price) / max(sl_price, 1e-9) <= 0.005
                            and abs(f_amt - pos_amt) <= tol
                        ):
                            sl_confirmed = True
                            break
                if not sl_confirmed and fresh_orders:
                    # Also accept if exchange returned valid id and fetch_open_orders is empty only
                    # when stubbed/delayed, else raise so we don't leave position unprotected
                    raise RuntimeError(
                        f"New SL {new_sl_id} not confirmed in fresh fetch_open_orders"
                    )
                # Only AFTER new SL is confirmed, cancel old stale BOT SL orders
                for oid in bot_sl_ids:
                    if oid == new_sl_id:
                        continue
                    try:
                        await self._gw.cancel_order(oid, symbol)
                    except Exception as exc:
                        LOGGER.warning("Cancel old BOT SL %s failed: %s", oid, exc)
                sl_repaired = True
            except Exception as exc:
                # P0.9: _safe_emit_p0 is strictly isolated and NEVER interrupts emergency_close
                self._safe_emit_p0(
                    f"SL protection failed on {symbol} (qty={pos_amt}): {exc}. Emergency close!",
                    event_type="PROTECTION_REPAIR_FAILED",
                    symbol=symbol,
                )
                # E3: Cancel ONLY own BOT ENTRY orders matching (target_ps, plan_id)
                for o in open_orders:
                    owner, role, _, o_ps = infer_order_meta(
                        o, known_bot_coids=known_bot, hedged=self._gw.hedged
                    )
                    oid = str(o.get("id") or "")
                    ocoid = str(o.get("clientOrderId") or "")
                    if (
                        owner == "BOT"
                        and role == "ENTRY"
                        and o_ps == target_ps
                        and oid
                        and (not plan_id or plan_id[:10] in ocoid or ocoid == (entry_coid or ""))
                    ):
                        try:
                            await self._gw.cancel_order(oid, symbol)
                        except Exception as c_exc:
                            LOGGER.warning("Cancel entry before emergency close failed: %s", c_exc)
                try:
                    emg_coid = _make_unique_coid(plan_id, "emg")
                    await self._gw.emergency_close_position(
                        symbol=symbol,
                        close_side=close_side,
                        amount=pos_amt,
                        client_order_id=emg_coid,
                    )
                    # Re-check remaining position after emergency close
                    await self._gw.fetch_positions([symbol])
                except Exception as close_exc:
                    self._safe_emit_p0(
                        f"EMERGENCY CLOSE FAILED on {symbol}: {close_exc}",
                        event_type="EMERGENCY_CLOSE_FAILED",
                        symbol=symbol,
                    )
                return False
            if not sl_repaired:
                return False

        # Step 2 (E3): Independent TP repair — NEVER triggers emergency_close while SL is live!
        if not tp_ok:
            for oid in bot_tp_ids:
                try:
                    await self._gw.cancel_order(oid, symbol)
                except Exception as exc:
                    LOGGER.warning("Cancel stale BOT TP %s failed: %s", oid, exc)
            try:
                tp_coid = _make_unique_coid(plan_id, "tp")
                tp_resp = await self._gw.place_protection_order(
                    symbol=symbol,
                    close_side=close_side,
                    kind="TAKE_PROFIT_MARKET",
                    amount=pos_amt,
                    trigger_price=tp_price,
                    client_order_id=tp_coid,
                )
                if not (tp_resp.get("id") or tp_resp.get("clientOrderId")):
                    return False
                with self._writer.transaction() as conn:
                    upsert_order_conn(
                        conn,
                        tp_resp,
                        account_id=self.account_id,
                        mode=self.mode,
                        plan_id=plan_id,
                        now_ms=now_ms,
                        hedged=self._gw.hedged,
                    )
                    c_id = str(tp_resp.get("clientOrderId") or tp_resp.get("id"))
                    conn.execute(
                        "UPDATE orders SET owner='BOT', role='TP', reduce_only=1, "
                        "position_side=? WHERE client_order_id=?;",
                        (target_ps, c_id),
                    )
            except Exception as exc:
                self._safe_emit_p0(
                    f"TP repair failed on {symbol} (SL intact, no emergency close): {exc}",
                    event_type="TP_REPAIR_FAILED",
                    symbol=symbol,
                )
                return False

        if entry_coid:
            clear_protection_pending(self._writer, client_order_id=entry_coid)
        return True

    async def execute_plan(
        self,
        *,
        plan: TradePlan,
        amount: float,
        recheck_before_send: Callable[[], tuple[bool, str]] | None = None,
    ) -> OrderStatus:
        """Execute a risk-approved TradePlan under per-symbol lock with strict pre-send recheck."""
        coid = make_client_order_id(plan.plan_id, "entry")
        side_lit: Literal["buy", "sell"] = "buy" if plan.direction == "LONG" else "sell"
        side_up: Literal["BUY", "SELL"] = "BUY" if plan.direction == "LONG" else "SELL"
        order_type: Literal["limit", "market"] = (
            "market" if plan.entry_mode == "MARKET" else "limit"
        )
        post_only = plan.entry_mode == "POST_ONLY"
        pos_side = self._target_pos_side(plan.direction)

        async with self.symbol_lock(plan.symbol):
            if self.auth_locked:
                return OrderStatus.REJECTED
            if recheck_before_send is not None:
                ok_recheck, reason = recheck_before_send()
                if not ok_recheck:
                    LOGGER.info("Pre-send lock recheck rejected %s: %s", plan.symbol, reason)
                    return OrderStatus.REJECTED

            now_ms = int(time.time() * 1000)
            if plan.expires_at_ms <= now_ms:
                return OrderStatus.EXPIRED

            existing = self._writer.fetchone(
                "SELECT status FROM orders WHERE client_order_id = ?;", (coid,)
            )
            if existing is not None:
                return OrderStatus(str(existing["status"]))

            self.persist_queued_order(
                OrderState(
                    client_order_id=coid,
                    exchange_order_id=None,
                    plan_id=plan.plan_id,
                    symbol=plan.symbol,
                    side=side_up,
                    order_type=order_type.upper(),
                    status=OrderStatus.QUEUED,
                    price=None if order_type == "market" else plan.entry_price,
                    amount=amount,
                    filled=0.0,
                    avg_price=None,
                    sl_price=plan.sl_price,
                    tp_price=plan.tp_price,
                    created_at_ms=now_ms,
                    updated_at_ms=now_ms,
                    owner="BOT",
                    role="ENTRY",
                    reduce_only=False,
                    position_side=pos_side,
                    expires_at_ms=plan.expires_at_ms,
                    account_id=self.account_id,
                    mode=self.mode,
                )
            )

            try:
                resp = await self._gw.create_entry_order(
                    symbol=plan.symbol,
                    side=side_lit,
                    order_type=order_type,
                    amount=amount,
                    price=None if order_type == "market" else plan.entry_price,
                    sl_price=plan.sl_price,
                    tp_price=plan.tp_price,
                    client_order_id=coid,
                    post_only=post_only,
                )
            except ValueError as val_exc:
                # Local validation error -> REJECTED immediately (never IN_FLIGHT)
                update_order_status(
                    self._writer,
                    client_order_id=coid,
                    status=OrderStatus.REJECTED,
                    now_ms=int(time.time() * 1000),
                    raw_error=str(val_exc),
                )
                return OrderStatus.REJECTED
            except Exception as exc:
                kind = classify_ccxt_error(exc)
                err_ts = int(time.time() * 1000)
                if kind == GatewayErrorKind.AUTH_P0:
                    self.auth_locked = True
                    self._safe_emit_p0(
                        f"BingX auth failed on {plan.symbol}: {exc}",
                        event_type="AUTH_P0",
                        symbol=plan.symbol,
                    )
                    update_order_status(
                        self._writer,
                        client_order_id=coid,
                        status=OrderStatus.REJECTED,
                        now_ms=err_ts,
                        raw_error=str(exc),
                    )
                    return OrderStatus.REJECTED
                if kind == GatewayErrorKind.REJECT:
                    update_order_status(
                        self._writer,
                        client_order_id=coid,
                        status=OrderStatus.REJECTED,
                        now_ms=err_ts,
                        raw_error=str(exc),
                    )
                    return OrderStatus.REJECTED
                update_order_status(
                    self._writer,
                    client_order_id=coid,
                    status=OrderStatus.IN_FLIGHT,
                    now_ms=err_ts,
                    raw_error=str(exc),
                )
                return OrderStatus.IN_FLIGHT

            with self._writer.transaction() as conn:
                _prev, new_filled, _ = upsert_order_conn(
                    conn,
                    resp,
                    account_id=self.account_id,
                    mode=self.mode,
                    plan_id=plan.plan_id,
                    now_ms=int(time.time() * 1000),
                    hedged=self._gw.hedged,
                )

            if new_filled > 0.0:
                await self.verify_or_repair_protection(
                    symbol=plan.symbol,
                    direction=plan.direction,
                    expected_qty=new_filled,
                    sl_price=plan.sl_price,
                    tp_price=plan.tp_price,
                    plan_id=plan.plan_id,
                    entry_coid=coid,
                )

            row = self._writer.fetchone(
                "SELECT status FROM orders WHERE client_order_id = ?;", (coid,)
            )
            return OrderStatus(str(row["status"])) if row is not None else OrderStatus.SUBMITTED

    def handle_ws_orders(self, orders: list[dict[str, Any]]) -> list[ProtectionTrigger]:
        """Persist WS order updates monotonically & return protection triggers on filled growth."""
        now_ms = int(time.time() * 1000)
        triggers: list[ProtectionTrigger] = []
        with self._writer.transaction() as conn:
            for ord_obj in orders:
                prev_f, new_f, coid = upsert_order_conn(
                    conn,
                    ord_obj,
                    account_id=self.account_id,
                    mode=self.mode,
                    now_ms=now_ms,
                    hedged=self._gw.hedged,
                )
                if not coid or new_f <= prev_f:
                    continue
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
                    triggers.append(
                        (
                            str(row["symbol"]),
                            direction,
                            new_f,
                            float(row["sl_price"]),
                            float(row["tp_price"]),
                            str(row["plan_id"] or coid),
                            coid,
                        )
                    )
        return triggers

    def handle_ws_positions(self, positions: list[dict[str, Any]]) -> list[str]:
        """Upsert WS positions with signed direction normalization & event_ts_ms guard."""
        now_ms = int(time.time() * 1000)
        closed_syms: list[str] = []
        with self._writer.transaction() as conn:
            for pos in positions:
                sym = str(pos.get("symbol") or "")
                if not sym:
                    continue
                direction, pos_side, amt = position_direction_and_side(
                    pos, hedged=self._gw.hedged
                )
                ev_ts = int(pos.get("timestamp") or now_ms)
                existing = conn.execute(
                    "SELECT event_ts_ms, origin FROM positions "
                    "WHERE account_id = ? AND mode = ? AND symbol = ? AND position_side = ?;",
                    (self.account_id, self.mode, sym, pos_side),
                ).fetchone()
                wm = conn.execute(
                    "SELECT last_closed_ts_ms FROM position_close_watermarks "
                    "WHERE account_id = ? AND mode = ? AND symbol = ? AND position_side = ?;",
                    (self.account_id, self.mode, sym, pos_side),
                ).fetchone()
                last_closed_ts = int(wm["last_closed_ts_ms"]) if wm is not None else 0
                if existing is not None and ev_ts < int(existing["event_ts_ms"] or 0):
                    continue
                if amt <= 0.0:
                    conn.execute(
                        """
                        INSERT INTO position_close_watermarks (
                            account_id, mode, symbol, position_side, last_closed_ts_ms
                        ) VALUES (?, ?, ?, ?, ?)
                        ON CONFLICT(account_id, mode, symbol, position_side) DO UPDATE SET
                            last_closed_ts_ms = MAX(
                                position_close_watermarks.last_closed_ts_ms,
                                excluded.last_closed_ts_ms
                            );
                        """,
                        (self.account_id, self.mode, sym, pos_side, ev_ts),
                    )
                    cur = conn.execute(
                        "DELETE FROM positions WHERE account_id = ? AND mode = ? "
                        "AND symbol = ? AND position_side = ?;",
                        (self.account_id, self.mode, sym, pos_side),
                    )
                    if cur.rowcount > 0:
                        closed_syms.append(sym)
                    continue
                # E2: Ignore stale WS position update predating the recorded closure watermark
                if last_closed_ts > 0 and ev_ts <= last_closed_ts:
                    continue
                if direction is None:
                    continue
                origin = str(existing["origin"]) if existing is not None else "UNKNOWN"
                raw_mark = pos.get("markPrice")
                mark_val = float(raw_mark) if raw_mark is not None and float(raw_mark) > 0 else None
                conn.execute(
                    """
                    INSERT INTO positions (
                        account_id, mode, symbol, position_side, side, amount, entry_price,
                        mark_price, unrealized_pnl, leverage, origin,
                        opened_at_ms, event_ts_ms, updated_at_ms
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(account_id, mode, symbol, position_side) DO UPDATE SET
                        side = excluded.side,
                        amount = excluded.amount,
                        entry_price = excluded.entry_price,
                        mark_price = COALESCE(excluded.mark_price, positions.mark_price),
                        unrealized_pnl = excluded.unrealized_pnl,
                        event_ts_ms = MAX(positions.event_ts_ms, excluded.event_ts_ms),
                        updated_at_ms = excluded.updated_at_ms;
                    """,
                    (
                        self.account_id,
                        self.mode,
                        sym,
                        pos_side,
                        direction,
                        amt,
                        float(pos.get("entryPrice") or 0.0),
                        mark_val,
                        float(pos.get("unrealizedPnl") or 0.0),
                        float(pos.get("leverage") or 1.0),
                        origin,
                        now_ms,
                        ev_ts,
                        now_ms,
                    ),
                )
        return closed_syms

    async def poll_and_expire_orders(self) -> None:
        """Resolve non-terminal orders and cancel strictly expired BOT ENTRY orders (P0.3/P0.7)."""
        now_ms = int(time.time() * 1000)
        await self.resolve_non_terminal_orders()

        expired_entries = list_expired_bot_entries(
            self._writer, now_ms, account_id=self.account_id, mode=self.mode
        )
        for coid, ex_id, sym, _prev_filled, side_str, sl_p, tp_p, plan_id in expired_entries:
            async with self.symbol_lock(sym):
                try:
                    await self._gw.cancel_order(ex_id, sym)
                except Exception as exc:
                    LOGGER.warning("Cancel expired BOT ENTRY %s (%s) error: %s", coid, sym, exc)
                # P0.7: Always re-fetch final order state after cancel to capture any race fill!
                final_filled = _prev_filled
                try:
                    final_ord = await self._gw.fetch_order(ex_id, sym)
                    with self._writer.transaction() as conn:
                        _, final_filled, _ = upsert_order_conn(
                            conn,
                            final_ord,
                            account_id=self.account_id,
                            mode=self.mode,
                            now_ms=int(time.time() * 1000),
                            hedged=self._gw.hedged,
                        )
                except Exception as f_exc:
                    LOGGER.warning(
                        "Post-cancel fetch failed for %s (%s); keeping IN_FLIGHT: %s",
                        coid,
                        sym,
                        f_exc,
                    )
                    update_order_status(
                        self._writer,
                        client_order_id=coid,
                        status=OrderStatus.IN_FLIGHT,
                        now_ms=int(time.time() * 1000),
                        raw_error=f"cancel_fetch_uncertain: {f_exc}",
                    )
                if final_filled > 0.0 and sl_p is not None and tp_p is not None:
                    direction: Literal["LONG", "SHORT"] = "LONG" if side_str == "BUY" else "SHORT"
                    await self.verify_or_repair_protection(
                        symbol=sym,
                        direction=direction,
                        expected_qty=final_filled,
                        sl_price=sl_p,
                        tp_price=tp_p,
                        plan_id=plan_id or coid,
                        entry_coid=coid,
                    )

    def compute_reserved_risk(
        self,
        *,
        symbol: str,
        target_pos_side: str,
        quote_mark: float,
    ) -> tuple[bool, int, float, bool]:
        """Atomically compute `(exposure_known, open_slots, exposure_usdt, has_slot_conflict)`.

        P0.8: Accounts for:
        1. Open positions (both INTERNAL and EXTERNAL)
        2. Remaining qty of active BOT & EXTERNAL ENTRY / IN_FLIGHT / SUBMITTED / QUEUED orders
        3. Unreflected filled qty of recent BOT ENTRY orders not yet shown in `positions`!
        """
        pos_rows = self._writer.fetchall(
            """
            SELECT symbol, position_side, amount, entry_price, mark_price
            FROM positions
            WHERE account_id = ? AND mode = ? AND amount > 0;
            """,
            (self.account_id, self.mode),
        )
        ord_rows = self._writer.fetchall(
            """
            SELECT symbol, position_side, amount, filled, price, avg_price, status, owner
            FROM orders
            WHERE account_id = ? AND mode = ? AND role = 'ENTRY'
              AND (
                  status IN ('QUEUED', 'IN_FLIGHT', 'SUBMITTED', 'WORKING', 'PARTIALLY_FILLED')
                  OR (
                      status IN ('FILLED', 'CANCELLED')
                      AND filled > 0
                      AND updated_at_ms >= ?
                  )
              );
            """,
            (self.account_id, self.mode, int(time.time() * 1000) - 300_000),
        )

        # Active slot key: (symbol, position_side) in Hedge, symbol in BOTH
        occupied_slots: set[tuple[str, str]] = set()
        pos_qty_by_key: dict[tuple[str, str], float] = {}
        total_exposure = 0.0

        for r in pos_rows:
            s = str(r["symbol"])
            ps = str(r["position_side"])
            slot_key = (s, ps) if self._gw.hedged else (s, "BOTH")
            occupied_slots.add(slot_key)
            amt = abs(float(r["amount"]))
            pos_qty_by_key[slot_key] = pos_qty_by_key.get(slot_key, 0.0) + amt
            raw_m = r["mark_price"]
            px = float(raw_m) if raw_m is not None and float(raw_m) > 0.0 else (
                quote_mark if s == symbol and quote_mark > 0.0 else 0.0
            )
            if px <= 0.0:
                return False, len(occupied_slots), total_exposure, True
            total_exposure += amt * px

        for r in ord_rows:
            s = str(r["symbol"])
            ps = str(r["position_side"])
            slot_key = (s, ps) if self._gw.hedged else (s, "BOTH")
            st = str(r["status"])
            amt = float(r["amount"])
            filled = float(r["filled"])
            px = float(r["avg_price"] or r["price"] or (quote_mark if s == symbol else 0.0))

            if st not in ("FILLED", "CANCELLED"):
                occupied_slots.add(slot_key)
                rem = max(amt - filled, 0.0)
                if rem > 0.0:
                    if px <= 0.0:
                        return False, len(occupied_slots), total_exposure, True
                    total_exposure += rem * px

            # P0.8: Carry unreflected filled portion until `positions` snapshot catches up
            reflected = pos_qty_by_key.get(slot_key, 0.0)
            if filled > reflected + 1e-8 and str(r["owner"]) == "BOT":
                occupied_slots.add(slot_key)
                unreflected = filled - reflected
                if px <= 0.0:
                    return False, len(occupied_slots), total_exposure, True
                total_exposure += unreflected * px

        target_slot = (symbol, target_pos_side) if self._gw.hedged else (symbol, "BOTH")
        has_conflict = target_slot in occupied_slots
        return True, len(occupied_slots), total_exposure, has_conflict

    async def sync_recent_fills(self, symbol: str | None = None) -> int:
        """Paginated per-symbol fetch_my_trades with safe same-ms cursor & FIFO PnL rebuild."""
        if symbol:
            symbols = [symbol]
        else:
            rows = self._writer.fetchall(
                """
                SELECT symbol FROM positions WHERE account_id = ? AND mode = ?
                UNION
                SELECT DISTINCT symbol FROM orders WHERE account_id = ? AND mode = ?
                UNION
                SELECT DISTINCT symbol FROM fills_cursor WHERE account_id = ? AND mode = ?;
                """,
                (
                    self.account_id,
                    self.mode,
                    self.account_id,
                    self.mode,
                    self.account_id,
                    self.mode,
                ),
            )
            symbols = sorted({str(r["symbol"]) for r in rows if r["symbol"]})

        total_inserted = 0
        for sym in symbols:
            try:
                cur_row = self._writer.fetchone(
                    "SELECT last_ts_ms, last_fill_id, pnl_dirty FROM fills_cursor "
                    "WHERE account_id = ? AND mode = ? AND symbol = ?;",
                    (self.account_id, self.mode, sym),
                )
                prev_cursor_ts = int(cur_row["last_ts_ms"]) if cur_row is not None else 0
                prev_dirty = bool(cur_row["pnl_dirty"]) if cur_row is not None else False
                # Overlapping 1s lookback prevents silent drops on crowded timestamps
                since_ms: int | None = max(prev_cursor_ts - 1000, 0) if prev_cursor_ts > 0 else None
                max_ts = prev_cursor_ts
                last_fid = str(cur_row["last_fill_id"]) if cur_row is not None else ""
                inserted = 0

                for _ in range(10):
                    trades = await self._gw.fetch_my_trades(sym, since=since_ms, limit=100)
                    if not trades:
                        break
                    trades.sort(
                        key=lambda t: (int(t.get("timestamp") or 0), str(t.get("id") or ""))
                    )
                    page_max_ts = 0
                    for tr in trades:
                        fid = str(tr.get("id") or "")
                        side_raw = str(tr.get("side") or "").upper()
                        ts_raw = tr.get("timestamp")
                        if not fid or side_raw not in ("BUY", "SELL") or ts_raw is None:
                            continue
                        ts_ms = int(ts_raw)
                        if ts_ms > page_max_ts:
                            page_max_ts = ts_ms
                        fee_obj = tr.get("fee") or {}
                        raw_tr_info = tr.get("info")
                        tr_info: dict[str, Any] = (
                            raw_tr_info if isinstance(raw_tr_info, dict) else {}
                        )
                        ps = str(tr_info.get("positionSide") or "BOTH").upper()
                        if record_fill(
                            self._writer,
                            fill_id=fid,
                            client_order_id=str(tr.get("clientOrderId") or "") or None,
                            exchange_order_id=str(tr.get("order") or "") or None,
                            symbol=str(tr.get("symbol") or sym),
                            side=side_raw,
                            price=float(tr.get("price") or 0.0),
                            amount=float(tr.get("amount") or 0.0),
                            fee=float(fee_obj.get("cost") or 0.0),
                            fee_currency=str(fee_obj.get("currency") or "USDT"),
                            ts_ms=ts_ms,
                            account_id=self.account_id,
                            mode=self.mode,
                            position_side=ps,
                        ):
                            inserted += 1
                        if ts_ms > max_ts or (ts_ms == max_ts and fid > last_fid):
                            max_ts = ts_ms
                            last_fid = fid
                    if len(trades) < 100:
                        break
                    # Advance cursor even if page_new == 0 on a crowded ms so pagination finishes
                    if since_ms is not None and page_max_ts <= since_ms:
                        since_ms = since_ms + 1
                    elif page_max_ts > 0:
                        since_ms = page_max_ts
                    else:
                        break

                need_rebuild = inserted > 0 or prev_dirty
                if max_ts > 0 or need_rebuild:
                    with self._writer.transaction() as conn:
                        conn.execute(
                            """
                            INSERT OR REPLACE INTO fills_cursor (
                                account_id, mode, symbol, last_ts_ms, last_fill_id,
                                pnl_dirty, updated_at_ms
                            ) VALUES (?, ?, ?, ?, ?, ?, ?);
                            """,
                            (
                                self.account_id,
                                self.mode,
                                sym,
                                max_ts,
                                last_fid,
                                1 if need_rebuild else 0,
                                int(time.time() * 1000),
                            ),
                        )
                if need_rebuild:
                    reconstruct_trades_pnl_from_fills(
                        self._writer, sym, account_id=self.account_id, mode=self.mode
                    )
                    self._writer.execute(
                        "UPDATE fills_cursor SET pnl_dirty = 0 "
                        "WHERE account_id = ? AND mode = ? AND symbol = ?;",
                        (self.account_id, self.mode, sym),
                    )
                    total_inserted += inserted
            except Exception as exc:
                LOGGER.warning("sync_recent_fills(%s) error: %s", sym, exc)
        return total_inserted
