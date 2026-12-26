"""Cohesive OMS & FSM: ownership (P0.4), BOTH/Hedge (P0.5), SL/TP protection (P0.6),
restart recovery (P0.7), atomic risk reservation (P0.8), P0 isolation (P0.9), and FIFO PnL.
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import math
import sqlite3
import time
import uuid
from collections.abc import Awaitable, Callable, Mapping, Set
from dataclasses import replace
from decimal import Decimal
from typing import Any, Literal, Protocol, cast, runtime_checkable

import ccxt

from pt_platform.core.json_codec import loads
from pt_platform.core.types import GridWeightingMode, OrderState, OrderStatus, TradePlan
from pt_platform.execution.bingx_gateway import GatewayErrorKind, classify_ccxt_error
from pt_platform.execution.entry_policy import intraday_slot_blocked, profile_rejection
from pt_platform.execution.fifo import reconstruct_trades_pnl_from_fills
from pt_platform.execution.protection import (
    Coverage,
    Kind,
    exchange_ids,
    inspect_coverage,
    load_stop_risk,
)
from pt_platform.storage.db import DBWriter
from pt_platform.storage.execution_store import (
    clear_protection_pending,
    infer_order_meta,
    insert_queued_order,
    list_dirty_pnl_symbols,
    list_expired_bot_entries,
    list_non_terminal_orders,
    list_protection_pending_entries,
    mark_fills_dirty_if_present_conn,
    parse_finite_float,
    parse_int_ts,
    parse_opt_finite_float,
    parse_position_state,
    parse_positive_float,
    position_direction_and_side,
    record_fills_batch,
    record_oms_event,
    update_order_status,
    upsert_order_conn,
)
from pt_platform.storage.trade_journal import record_entry_plan, record_position_mark
from pt_platform.strategies.common import StrategyPolicy, compute_grid_allocations

LOGGER = logging.getLogger("pt_platform.execution.oms")

ProtectionTrigger = tuple[str, Literal["LONG", "SHORT"], float, float, float, str, str]


_NO_CANCELLATIONS: frozenset[str] = frozenset()
_EXCHANGE_ERRORS = (ccxt.BaseError, OSError, RuntimeError, ValueError, TypeError, ArithmeticError)
_RECONCILIATION_ERRORS = (*_EXCHANGE_ERRORS, sqlite3.Error, KeyError)


@runtime_checkable
class ExchangeGatewayProtocol(Protocol):
    """Protocol implemented by BingXGateway."""

    hedged: bool
    position_mode_synced: bool
    mode_label: Literal["LIVE"]
    account_id: str

    def format_price(self, symbol: str, price: float) -> float: ...
    def format_sl_price(
        self, symbol: str, price: float, *, direction: Literal["LONG", "SHORT"]
    ) -> float: ...
    def format_be_price(
        self, symbol: str, price: float, *, direction: Literal["LONG", "SHORT"]
    ) -> float: ...
    def format_amount(self, symbol: str, amount: float) -> float: ...
    def market_rules(self, symbol: str) -> tuple[float, float, float, float]: ...
    async def ensure_leverage(self, symbol: str, leverage: int) -> None: ...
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


def _make_unique_coid(plan_id: str, tag: str) -> str:
    """Unique attempt clientOrderId (never modulo-10000 collisions)."""
    clean = plan_id.replace("-", "")[:16]
    uid = uuid.uuid4().hex[:8]
    return f"pt_{clean}_{tag}_{uid}"[:36]


def _make_deterministic_coid(plan_id: str, tag: str) -> str:
    """Deterministic clientOrderId for idempotent pre-POST IN_FLIGHT intents."""
    clean = plan_id.replace("-", "")
    if len(clean) > 14 or ":" in plan_id:
        digest = hashlib.sha256(plan_id.encode()).hexdigest()[:14]
        clean = digest
    return f"pt_{clean}_{tag}"[:36]


class OrderManagementSystem:
    """Cohesive per-symbol locked OMS managing execution.db state & BingX protection."""

    def __init__(
        self,
        *,
        writer: DBWriter,
        gateway: ExchangeGatewayProtocol,
        on_p0_alert: Callable[[str], None] | None = None,
        on_reconcile_invalidated: Callable[[], None] | None = None,
        enable_tp1_breakeven: bool = True,
        single_intraday_slot: bool = False,
        leverage: int = 5,
        cancel_unfilled_grid_on_be: bool = True,
        enable_multi_order_grid: bool = False,
        grid_weighting_mode: GridWeightingMode = "notional_asymmetric",
        stop_slippage_bps: float = 5.0,
        max_exposure_usdt: float = 0.0,
    ) -> None:
        self.enable_tp1_breakeven = enable_tp1_breakeven
        self.single_intraday_slot = single_intraday_slot
        self._leverage = leverage
        self.cancel_unfilled_grid_on_be = cancel_unfilled_grid_on_be
        self.enable_multi_order_grid = enable_multi_order_grid
        self.grid_weighting_mode: GridWeightingMode = grid_weighting_mode
        self.stop_slippage_bps = stop_slippage_bps
        self.max_exposure_usdt = max_exposure_usdt
        self._writer = writer
        self._gw = gateway
        self._on_p0_alert = on_p0_alert
        self._on_reconcile_invalidated = on_reconcile_invalidated
        self._locks: dict[str, asyncio.Lock] = {}
        self._reconciled: bool = False
        self.reconcile_epoch: int = 0
        self.last_reconcile_ms: int = 0
        self.auth_locked: bool = False
        self.fill_gaps: set[str] = set()
        self._used_fallback_sl: set[tuple[str, str]] = set()

    @property
    def reconciled(self) -> bool:
        return self._reconciled

    @reconciled.setter
    def reconciled(self, value: bool) -> None:
        self._reconciled = bool(value)
        if not value:
            self.reconcile_epoch += 1
            if self._on_reconcile_invalidated is not None:
                self._on_reconcile_invalidated()

    def rebuild_dirty_pnl(self, symbol: str | None = None) -> int:
        """Rebuild FIFO PnL for any symbols whose fills or bot order bindings changed."""
        symbols = (
            [symbol]
            if symbol
            else list_dirty_pnl_symbols(self._writer, account_id=self.account_id, mode=self.mode)
        )
        rebuilt = 0
        for sym in symbols:
            if not symbol or sym in list_dirty_pnl_symbols(
                self._writer, account_id=self.account_id, mode=self.mode
            ):
                rebuilt += reconstruct_trades_pnl_from_fills(
                    self._writer, sym, account_id=self.account_id, mode=self.mode
                )
        return rebuilt

    @property
    def account_id(self) -> str:
        return self._gw.account_id

    @property
    def mode(self) -> Literal["LIVE"]:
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
        except sqlite3.Error as exc:
            LOGGER.critical("Failed to persist P0 event [%s]: %s", event_type, exc)
        if self._on_p0_alert is not None:
            try:
                self._on_p0_alert(msg)
            except Exception:
                # A third-party alert callback must never interrupt an emergency close.
                LOGGER.exception("P0 alert callback failed [%s]", event_type)

    def persist_queued_order(self, state: OrderState) -> None:
        insert_queued_order(
            self._writer, replace(state, account_id=self.account_id, mode=self.mode)
        )

    def _target_pos_side(self, direction: Literal["LONG", "SHORT"]) -> str:
        return direction if self._gw.hedged else "BOTH"

    def _owned_remainder(self, symbol: str, position_side: str) -> tuple[Decimal, str | None, bool]:
        """A flat book resets ownership. External increases contaminate the whole cycle."""
        rows = self._writer.fetchall(
            """
            SELECT f.side, f.amount,
                   COALESCE(o2.client_order_id, o1.client_order_id) AS client_order_id,
                   COALESCE(o2.plan_id, o1.plan_id) AS plan_id,
                   COALESCE(o2.owner, o1.owner) AS owner,
                   COALESCE(o2.role, o1.role) AS role
            FROM fills f
            LEFT JOIN orders o2
              ON o2.account_id=f.account_id AND o2.mode=f.mode AND o2.symbol=f.symbol
             AND o2.position_side=f.position_side
             AND o2.exchange_order_id IS NOT NULL AND o2.exchange_order_id <> ''
             AND o2.exchange_order_id=f.exchange_order_id
            LEFT JOIN orders o1
              ON o1.account_id=f.account_id AND o1.mode=f.mode AND o1.symbol=f.symbol
             AND o1.position_side=f.position_side
             AND o2.client_order_id IS NULL
             AND (f.exchange_order_id IS NULL OR o1.exchange_order_id IS NULL)
             AND f.client_order_id IS NOT NULL
             AND o1.client_order_id=f.client_order_id
            WHERE f.account_id=? AND f.mode=? AND f.symbol=? AND f.position_side=?
            ORDER BY f.ts_ms,
                     CASE WHEN COALESCE(o2.role, o1.role) = 'ENTRY' THEN 0 ELSE 1 END,
                     length(COALESCE(f.exchange_order_id, '')),
                     COALESCE(f.exchange_order_id, ''),
                     length(f.fill_id),
                     f.fill_id
        """,
            (self.account_id, self.mode, symbol, position_side),
        )
        net = Decimal(0)
        entry: str | None = None
        entry_base: str | None = None
        mixed = False
        for row in rows:
            side_raw = str(row["side"] or "").upper()
            if side_raw not in ("BUY", "SELL"):
                LOGGER.warning("Skipping fill with invalid side %r on %s", side_raw, symbol)
                continue
            delta = Decimal(str(row["amount"])) * (1 if side_raw == "BUY" else -1)
            if net == 0 or net * delta > 0 or abs(delta) > abs(net):
                source = (
                    str(row["client_order_id"])
                    if row["role"] == "ENTRY" and row["owner"] == "BOT" and row["client_order_id"]
                    else None
                )
                src_base = (
                    str(row["plan_id"]).split(":leg", 1)[0]
                    if source is not None and row["plan_id"]
                    else None
                )
                same_cycle = (
                    entry_base is not None
                    and src_base is not None
                    and src_base == entry_base
                )
                mixed = (
                    mixed
                    or not source
                    or (entry is not None and entry != source and not same_cycle)
                )
                if entry is None or not same_cycle:
                    entry = source
                    entry_base = src_base
            net += delta
            if net == 0:
                mixed = False
                entry = None
                entry_base = None
        return net, entry, mixed

    def _prove_position_ownership(
        self,
        *,
        symbol: str,
        position_side: str,
        direction: Literal["LONG", "SHORT"],
        contracts: float,
    ) -> tuple[Literal["INTERNAL", "EXTERNAL", "UNKNOWN"], tuple[str, float, float, str] | None]:
        net, entry, mixed = self._owned_remainder(symbol, position_side)
        if (
            mixed
            or entry is None
            or net != Decimal(str(contracts)) * (1 if direction == "LONG" else -1)
        ):
            return "UNKNOWN", None
        row = self._writer.fetchone(
            """
            SELECT plan_id,sl_price,tp_price FROM orders WHERE account_id=? AND mode=?
            AND symbol=? AND position_side=? AND client_order_id=? AND owner='BOT' AND role='ENTRY'
            AND side=? AND sl_price>0 AND tp_price>0 AND plan_id IS NOT NULL
        """,
            (
                self.account_id,
                self.mode,
                symbol,
                position_side,
                entry,
                "BUY" if direction == "LONG" else "SELL",
            ),
        )
        if row is None:
            return "UNKNOWN", None
        return "INTERNAL", (
            str(row["plan_id"]),
            float(row["sl_price"]),
            float(row["tp_price"]),
            entry,
        )

    def commit_reconciled(self, *, expected_epoch: int) -> bool:
        """Atomically enable `reconciled` only if epoch is unchanged and auth is unlocked."""
        if self.reconcile_epoch != expected_epoch or self.auth_locked:
            return False
        self._reconciled = True
        self.last_reconcile_ms = int(time.time() * 1000)
        return True

    async def startup_reconciliation(
        self,
        *,
        expected_epoch: int | None = None,
        commit_reconciled: bool = True,
    ) -> bool:
        """Reconcile ALL non-terminal orders, positions, protection & fills before enabling entries.

        Returns True ONLY if all BOT positions are verified protected (P0.6 & P0.7) and the
        reconciliation epoch was not superseded while awaiting exchange I/O.
        """
        start_epoch = self.reconcile_epoch if expected_epoch is None else expected_epoch
        now_ms = int(time.time() * 1000)

        # 1. Resolve ALL non-terminal BOT orders first (QUEUED/IN_FLIGHT/SUBMITTED/WORKING/PARTIAL)
        resolved_ok = await self.resolve_non_terminal_orders()

        # 2. Fetch fresh exchange open orders & positions
        open_orders = await self._gw.fetch_open_orders()
        positions = await self._gw.fetch_positions()
        observed_ms = int(time.time() * 1000)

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

        await self.sync_recent_fills()
        self.rebuild_dirty_pnl()
        # 3. Reconcile positions with strict ownership & BOTH/Hedge direction normalization
        parsed_positions: list[
            tuple[dict[str, Any], Literal["LONG", "SHORT"] | None, str, float | None]
        ] = []
        for pos in positions:
            direction, pos_side, contracts = parse_position_state(pos, hedged=self._gw.hedged)
            if contracts is None:
                sym = str(pos.get("symbol") or "")
                self.reconciled = False
                self._safe_emit_p0(
                    f"Corrupt/non-finite position quantity during reconcile on {sym}: {pos!r}",
                    event_type="CORRUPT_POSITION_PAYLOAD",
                    symbol=sym,
                )
                return False
            parsed_positions.append((pos, direction, pos_side, contracts))

        internal_to_verify: list[
            tuple[str, Literal["LONG", "SHORT"], float, str, str, float, float, str]
        ] = []
        deferred_p0: list[tuple[str, str, str]] = []
        with self._writer.transaction() as conn:
            conn.execute(
                "DELETE FROM positions WHERE account_id = ? AND mode = ?;",
                (self.account_id, self.mode),
            )
            for pos, direction, pos_side, contracts in parsed_positions:
                if contracts is None or contracts <= 0.0:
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
                mark_val = parse_positive_float(pos.get("markPrice"))
                ev_ts = parse_int_ts(pos.get("lastUpdateTimestamp") or pos.get("timestamp"), now_ms)
                record_position_mark(
                    conn, self.account_id, self.mode, sym, pos_side, direction,
                    observed_ms, mark_val,
                )
                conn.execute(
                    """
                    INSERT INTO positions (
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
                        parse_finite_float(pos.get("entryPrice"), 0.0),
                        mark_val,
                        parse_finite_float(pos.get("unrealizedPnl"), 0.0),
                        parse_positive_float(pos.get("leverage")) or 1.0,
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
        all_ok = resolved_ok and not deferred_p0 and not self.fill_gaps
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

        if self.reconcile_epoch != start_epoch or self.auth_locked:
            self.reconciled = False
            return False
        if not all_ok:
            self.reconciled = False
            return False
        if commit_reconciled:
            self._reconciled = True
            self.last_reconcile_ms = int(time.time() * 1000)
        return True

    async def resolve_non_terminal_orders(self) -> bool:
        """Resolve QUEUED/IN_FLIGHT/SUBMITTED/WORKING/PARTIALLY_FILLED orders by both IDs (P0.7)."""
        now_ms = int(time.time() * 1000)
        all_ok = True
        rows = list_non_terminal_orders(self._writer, account_id=self.account_id, mode=self.mode)
        for r in rows:
            coid = str(r["client_order_id"])
            ex_id = str(r["exchange_order_id"]) if r["exchange_order_id"] else None
            sym = str(r["symbol"])
            ps = str(r["position_side"])
            created_ms = int(r["created_at_ms"])
            async with self.symbol_lock(sym):
                try:
                    fetched: dict[str, Any] = (
                        await self._gw.fetch_order(ex_id, sym)
                        if ex_id
                        else await self._gw.fetch_order_by_client_id(coid, sym)
                    )
                    if ex_id is None:
                        merged: dict[str, Any] = {
                            **fetched,
                            "clientOrderId": coid,
                            "symbol": fetched.get("symbol") or sym,
                            "positionSide": fetched.get("positionSide") or ps,
                        }
                        fetched = merged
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
                    if now_ms - created_ms > 60_000:
                        if r["filled"]:
                            all_ok = False
                            self._safe_emit_p0(
                                f"Partially filled order vanished on exchange: {coid} ({sym})",
                                event_type="PARTIAL_ORDER_VANISHED",
                                symbol=sym,
                            )
                        else:
                            await self._resolve_missing_order(
                                sym, ps, coid, ex_id, created_ms, now_ms
                            )
                except ccxt.AuthenticationError as exc:
                    self.auth_locked = True
                    self._safe_emit_p0(
                        f"BingX auth error during reconciliation: {exc}",
                        event_type="AUTH_P0",
                        symbol=sym,
                    )
                    raise
                except _RECONCILIATION_ERRORS as exc:
                    all_ok = False
                    LOGGER.warning("Order resolve retry for %s (%s): %s", coid, sym, exc)
        self.rebuild_dirty_pnl()
        return all_ok

    async def _resolve_missing_order(
        self, sym: str, ps: str, coid: str, ex_id: str | None, created_ms: int, now_ms: int
    ) -> None:
        """Retain the reservation on incomplete evidence, including unattributed fills."""
        for order in await self._gw.fetch_open_orders(sym):
            raw_info = order.get("info")
            info = cast(dict[str, object], raw_info) if isinstance(raw_info, dict) else {}
            if order.get("symbol") not in (None, sym):
                continue
            side = infer_order_meta(order, known_bot_coids=set(), hedged=self._gw.hedged)[3]
            if side not in ("BOTH", ps):
                continue
            client: object = (
                order.get("clientOrderId")
                or info.get("clientOrderID")
                or info.get("clientOrderId")
                or info.get("c")
            )
            open_id, _ = exchange_ids(order)
            if (ex_id and open_id == ex_id) or str(client) == coid:
                return
            if not client and (not ex_id or not open_id):
                return
        for pos in await self._gw.fetch_positions([sym]):
            _, side, qty = position_direction_and_side(pos, hedged=self._gw.hedged)
            if pos.get("symbol") in (None, sym) and side in (ps, "BOTH") and qty > 0:
                return
        await self.sync_recent_fills(sym)
        if sym in self.fill_gaps or self._writer.fetchone(
            """SELECT 1 FROM fills WHERE account_id=? AND mode=? AND symbol=?
               AND position_side=? AND (client_order_id=? OR exchange_order_id=?
                 OR (? IS NULL AND ts_ms>=? AND coalesce(client_order_id,'')='')) LIMIT 1""",
            (self.account_id, self.mode, sym, ps, coid, ex_id, ex_id, created_ms),
        ):
            return
        update_order_status(
            self._writer, account_id=self.account_id, mode=self.mode, symbol=sym,
            position_side=ps, client_order_id=coid, status=OrderStatus.REJECTED,
            now_ms=now_ms, raw_error="OrderNotFound verified with zero position and no fills",
        )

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
            filled = float(r["filled"]) or float(r["amount"])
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
        fallback_sl_price: float | None = None,
    ) -> bool:
        """Require linked fills and exact position agreement before any exchange mutation."""
        ps = self._target_pos_side(direction)
        self._used_fallback_sl.discard((symbol, plan_id))
        scope = (self.account_id, self.mode, symbol, ps)
        close_side: Literal["buy", "sell"] = "sell" if direction == "LONG" else "buy"
        await self.sync_recent_fills(symbol)
        if symbol in self.fill_gaps:
            return False

        pos_entry_price: float | None = None

        async def current_qty() -> float:
            nonlocal pos_entry_price
            positions = await self._gw.fetch_positions([symbol])
            total = 0.0
            for position in positions:
                if position.get("symbol") != symbol:
                    continue
                d, side, qty = parse_position_state(position, hedged=self._gw.hedged)
                if qty is None:
                    raise ValueError("Corrupt or non-finite position quantity")
                if qty and (d is None or (side == ps and d != direction)):
                    raise ValueError("Unknown or conflicting position side")
                if side == ps:
                    total += qty
                    if pos_entry_price is None:
                        pos_entry_price = parse_positive_float(position.get("entryPrice"))
            if total:
                _, meta = self._prove_position_ownership(
                    symbol=symbol, position_side=ps, direction=direction, contracts=total
                )
                if not meta or meta[0] != plan_id or (entry_coid and entry_coid != meta[3]):
                    raise ValueError("Position does not match linked BOT fills")
                if self._gw.format_amount(symbol, total) != total:
                    raise ValueError("Position quantity cannot be represented exactly")
            return total

        def clear_pending() -> None:
            if entry_coid:
                clear_protection_pending(
                    self._writer,
                    client_order_id=entry_coid,
                    account_id=self.account_id,
                    mode=self.mode,
                    symbol=symbol,
                    position_side=ps,
                )

        try:
            amount = await current_qty()
            if not amount:
                # A stale REST zero, or old closed cycle, is no evidence this entry closed.
                rows = self._writer.fetchall(
                    """SELECT f.amount FROM fills f JOIN orders o
                    ON o.account_id=f.account_id AND o.mode=f.mode AND o.symbol=f.symbol
                    AND o.position_side=f.position_side
                    AND o.exchange_order_id IS NOT NULL AND o.exchange_order_id <> ''
                    AND o.exchange_order_id=f.exchange_order_id
                    WHERE o.account_id=? AND o.mode=? AND o.symbol=? AND o.position_side=?
                    AND o.owner='BOT' AND o.role='ENTRY' AND o.plan_id=?""",
                    (*scope, plan_id),
                )
                if (
                    not rows
                    or sum(Decimal(str(r[0])) for r in rows) < Decimal(str(expected_qty))
                    or self._owned_remainder(symbol, ps)[0]
                ):
                    return False
                clear_pending()
                return True
            orders = await self._gw.fetch_open_orders(symbol)
        except _RECONCILIATION_ERRORS as exc:
            self.reconciled = False
            self._safe_emit_p0(
                f"Protection blocked on {symbol}: {exc}",
                event_type="UNPROVEN_OWNERSHIP",
                symbol=symbol,
            )
            return False

        base_pid = plan_id.split(":leg", 1)[0]
        rows = self._writer.fetchall(
            """SELECT role, exchange_order_id, trigger_order_id FROM orders
            WHERE account_id=? AND mode=? AND symbol=?
                AND position_side=? AND (plan_id=? OR plan_id LIKE ?) AND owner='BOT'""",
            (*scope, base_pid, f"{base_pid}:leg%"),
        )
        entries = {str(r[1]) for r in rows if r[0] == "ENTRY" and r[1]}
        sign = 1 if direction == "LONG" else -1

        def format_stop(raw_price: float, entry: float) -> float:
            if sign * (raw_price - entry) > 0:
                return self._gw.format_be_price(symbol, raw_price, direction=direction)
            return self._gw.format_sl_price(symbol, raw_price, direction=direction)

        async def repair(kind: Kind, price: float) -> bool:
            role = "SL" if kind == "STOP_MARKET" else "TP"
            price = (
                format_stop(price, guard.entry) if role == "SL"
                else self._gw.format_price(symbol, price)
            )
            known = {
                str(v)
                for r in rows
                if r[0] == role
                for v in (r[1], r[2])
                if v and str(v) not in entries
            }

            def coverage(snapshot: list[dict[str, Any]]) -> Coverage:
                return inspect_coverage(
                    snapshot,
                    symbol=symbol,
                    position_side=ps,
                    close_side=close_side,
                    kind=kind,
                    price=price,
                    qty=amount,
                    known_ids=known,
                    entry_ids=entries,
                )

            def _sl_allowed(cand: float) -> bool:
                return guard.money(cand) <= guard.ceiling

            def verified(snapshot: list[dict[str, Any]]) -> Coverage:
                result = coverage(snapshot)
                observed = result.verified_price
                if role == "SL" and observed is not None and _sl_allowed(observed):
                    guard.confirm(observed)
                return result

            existing = verified(orders)
            if role == "SL" and not _sl_allowed(price):
                raise ValueError("R-46: stop would increase confirmed monetary risk")
            if existing.valid:
                matched_oid = existing.owned[0]
                if matched_oid not in known:
                    matched_ord = next(
                        (o for o in orders if exchange_ids(o)[0] == matched_oid),
                        None,
                    )
                    if matched_ord is not None:
                        self._record_exit(
                            matched_ord,
                            symbol,
                            ps,
                            plan_id,
                            close_side,
                            amount,
                            role,
                            f"conditional:{matched_oid}",
                        )
                        known.add(matched_oid)
                return True
            if existing.foreign:
                raise ValueError(f"Unlinked {role} blocks replacement")
            attempt = _make_unique_coid(plan_id, role.lower())
            attempt_now = int(time.time() * 1000)
            record_oms_event(
                self._writer,
                account_id=self.account_id,
                mode=self.mode,
                severity="INFO",
                event_type=f"{role}_ATTEMPT",
                symbol=symbol,
                message=f"{attempt} {plan_id} {ps} {amount} {price}",
                now_ms=attempt_now,
            )
            try:
                for oid in existing.owned:
                    try:
                        await self._gw.cancel_order(oid, symbol)
                    except ccxt.OrderNotFound:
                        LOGGER.info("Old %s %s already absent on %s", role, oid, symbol)
                    self._writer.execute(
                        """UPDATE orders SET status='CANCELLED', updated_at_ms=?
                           WHERE account_id=? AND mode=? AND symbol=? AND position_side=?
                             AND exchange_order_id=? AND owner='BOT' AND role=?""",
                        (int(time.time() * 1000), *scope, oid, role),
                    )
                self.persist_queued_order(
                    OrderState(
                        client_order_id=attempt,
                        exchange_order_id=None,
                        plan_id=plan_id,
                        symbol=symbol,
                        side="BUY" if close_side == "buy" else "SELL",
                        order_type=kind,
                        status=OrderStatus.IN_FLIGHT,
                        price=price,
                        amount=amount,
                        filled=0.0,
                        avg_price=None,
                        sl_price=price if role == "SL" else None,
                        tp_price=price if role == "TP" else None,
                        created_at_ms=attempt_now,
                        updated_at_ms=attempt_now,
                        owner="BOT",
                        role=role,
                        reduce_only=True,
                        position_side=ps,
                        expires_at_ms=None,
                        account_id=self.account_id,
                        mode=self.mode,
                    )
                )
                response = await self._gw.place_protection_order(
                    symbol=symbol,
                    close_side=close_side,
                    kind=kind,
                    amount=amount,
                    trigger_price=price,
                    client_order_id=attempt,
                )
                order_id, trigger = exchange_ids(response)
                if not order_id and not trigger:
                    raise ValueError("Missing conditional order ID")
            except _EXCHANGE_ERRORS as exc:
                err_kind = classify_ccxt_error(exc)
                if err_kind == GatewayErrorKind.REJECT:
                    update_order_status(
                        self._writer,
                        account_id=self.account_id,
                        mode=self.mode,
                        symbol=symbol,
                        position_side=ps,
                        client_order_id=attempt,
                        status=OrderStatus.REJECTED,
                        now_ms=int(time.time() * 1000),
                        raw_error=str(exc),
                    )
                if role == "TP":
                    raise
                if err_kind == GatewayErrorKind.REJECT and fallback_sl_price is not None:
                    fb = format_stop(fallback_sl_price, guard.entry)
                    if fb != price and fb > 0 and _sl_allowed(fb):
                        LOGGER.warning(
                            "SL %s rejected on %s (%s); attempting fallback SL %s",
                            price,
                            symbol,
                            exc,
                            fb,
                        )
                        fb_attempt = _make_unique_coid(plan_id, "slfb")
                        fb_now = int(time.time() * 1000)
                        self.persist_queued_order(
                            OrderState(
                                client_order_id=fb_attempt,
                                exchange_order_id=None,
                                plan_id=plan_id,
                                symbol=symbol,
                                side="BUY" if close_side == "buy" else "SELL",
                                order_type=kind,
                                status=OrderStatus.IN_FLIGHT,
                                price=fb,
                                amount=amount,
                                filled=0.0,
                                avg_price=None,
                                sl_price=fb,
                                tp_price=None,
                                created_at_ms=fb_now,
                                updated_at_ms=fb_now,
                                owner="BOT",
                                role=role,
                                reduce_only=True,
                                position_side=ps,
                                expires_at_ms=None,
                                account_id=self.account_id,
                                mode=self.mode,
                            )
                        )
                        try:
                            fb_resp = await self._gw.place_protection_order(
                                symbol=symbol,
                                close_side=close_side,
                                kind=kind,
                                amount=amount,
                                trigger_price=fb,
                                client_order_id=fb_attempt,
                            )
                            fb_oid, fb_trig = exchange_ids(fb_resp)
                            if fb_oid or fb_trig:
                                self._record_exit(
                                    fb_resp, symbol, ps, plan_id, close_side, amount, role,
                                    fb_attempt,
                                )
                                known.update(v for v in (fb_oid, fb_trig) if v and v not in entries)
                                fb_cov = inspect_coverage(
                                    await self._gw.fetch_open_orders(symbol),
                                    symbol=symbol,
                                    position_side=ps,
                                    close_side=close_side,
                                    kind=kind,
                                    price=fb,
                                    qty=amount,
                                    known_ids=known,
                                    entry_ids=entries,
                                )
                                if fb_cov.valid:
                                    guard.confirm(fb)
                                    self._used_fallback_sl.add((symbol, plan_id))
                                    return True
                        except _EXCHANGE_ERRORS as fb_exc:
                            if classify_ccxt_error(fb_exc) == GatewayErrorKind.REJECT:
                                update_order_status(
                                    self._writer,
                                    account_id=self.account_id,
                                    mode=self.mode,
                                    symbol=symbol,
                                    position_side=ps,
                                    client_order_id=fb_attempt,
                                    status=OrderStatus.REJECTED,
                                    now_ms=int(time.time() * 1000),
                                    raw_error=str(fb_exc),
                                )
                            LOGGER.warning("Fallback SL failed on %s: %s", symbol, fb_exc)
                self._safe_emit_p0(
                    f"SL creation failed on {symbol}: {exc}",
                    event_type="PROTECTION_REPAIR_FAILED",
                    symbol=symbol,
                )
                # A timed-out creation may have succeeded. Check for a live stop.
                current = verified(await self._gw.fetch_open_orders(symbol))
                if current.valid:
                    return True
                if current.foreign:
                    return False
                for oid in current.owned:
                    try:
                        await self._gw.cancel_order(oid, symbol)
                    except ccxt.OrderNotFound:
                        LOGGER.info(
                            "Incomplete owned %s %s already absent on %s", role, oid, symbol
                        )
                    except _EXCHANGE_ERRORS as cancel_exc:
                        LOGGER.warning(
                            "Cancel incomplete owned %s %s (%s) failed: %s",
                            role,
                            oid,
                            symbol,
                            cancel_exc,
                        )
                    else:
                        self._writer.execute(
                            """UPDATE orders SET status='CANCELLED', updated_at_ms=?
                               WHERE account_id=? AND mode=? AND symbol=? AND position_side=?
                                 AND exchange_order_id=? AND owner='BOT' AND role=?""",
                            (int(time.time() * 1000), *scope, oid, role),
                        )
                for order in orders:
                    oid, _ = exchange_ids(order)
                    if oid in entries and order.get("symbol") == symbol:
                        try:
                            await self._gw.cancel_order(oid, symbol)
                        except _EXCHANGE_ERRORS:
                            LOGGER.exception("Emergency entry cancellation %s failed", oid)
                await self.sync_recent_fills(symbol)
                if symbol in self.fill_gaps:
                    return False
                remaining = await current_qty()
                if remaining:
                    prior_emgs = self._writer.fetchall(
                        """SELECT client_order_id, status FROM orders
                           WHERE account_id=? AND mode=? AND symbol=? AND position_side=?
                             AND plan_id=? AND owner='BOT' AND role='EMERGENCY'
                           ORDER BY created_at_ms ASC, client_order_id ASC""",
                        (*scope, plan_id),
                    )
                    non_term = (
                        "IN_FLIGHT",
                        "QUEUED",
                        "SUBMITTED",
                        "WORKING",
                        "PARTIALLY_FILLED",
                    )
                    for prow in prior_emgs:
                        p_status = str(prow["status"])
                        if p_status == "IN_FLIGHT":
                            can_retry = await self._reconcile_emergency_in_flight(
                                symbol=symbol,
                                ps=ps,
                                plan_id=plan_id,
                                attempt=str(prow["client_order_id"]),
                                expected_qty=remaining,
                            )
                            if not can_retry:
                                self._safe_emit_p0(
                                    f"Emergency close pending reconciliation on {symbol}",
                                    symbol=symbol,
                                )
                                return False
                            remaining = await current_qty()
                            if not remaining:
                                return False
                        elif p_status in non_term:
                            self._safe_emit_p0(
                                f"Emergency close already {p_status} on {symbol}",
                                symbol=symbol,
                            )
                            return False
                    next_seq = len(prior_emgs) + 1
                    emergency_id = _make_deterministic_coid(
                        plan_id, f"emg_{ps.lower()}_{next_seq}"
                    )
                    now_emg = int(time.time() * 1000)
                    with self._writer.transaction() as conn:
                        conn.execute(
                            """INSERT INTO orders (
                                client_order_id, account_id, mode, exchange_order_id,
                                plan_id, symbol, side, order_type, owner, role,
                                reduce_only, position_side, status, price, amount, filled,
                                created_at_ms, updated_at_ms, raw_error
                            ) VALUES (?, ?, ?, NULL, ?, ?, ?, 'MARKET', 'BOT', 'EMERGENCY', 1, ?,
                                      'IN_FLIGHT', NULL, ?, 0.0, ?, ?, '')""",
                            (
                                emergency_id,
                                self.account_id,
                                self.mode,
                                plan_id,
                                symbol,
                                close_side.upper(),
                                ps,
                                remaining,
                                now_emg,
                                now_emg,
                            ),
                        )
                    response = await self._gw.emergency_close_position(
                        symbol=symbol,
                        close_side=close_side,
                        amount=remaining,
                        client_order_id=emergency_id,
                    )
                    self._record_exit(
                        response,
                        symbol,
                        ps,
                        plan_id,
                        close_side,
                        remaining,
                        "EMERGENCY",
                        emergency_id,
                    )
                    await self.sync_recent_fills(symbol)
                    if symbol not in self.fill_gaps and await current_qty():
                        self._safe_emit_p0(f"Emergency close pending on {symbol}", symbol=symbol)
                return False
            self._record_exit(response, symbol, ps, plan_id, close_side, amount, role, attempt)
            known.update(v for v in (order_id, trigger) if v and v not in entries)
            return verified(await self._gw.fetch_open_orders(symbol)).valid

        try:
            guard = load_stop_risk(
                self._writer, (*scope, plan_id), pos_entry_price, amount, sign, format_stop
            )
            if not await repair("STOP_MARKET", sl_price):
                self.reconciled = False
                self._safe_emit_p0(f"No verified stop on {symbol}", symbol=symbol)
                return False
        except _RECONCILIATION_ERRORS as exc:
            self.reconciled = False
            self._safe_emit_p0(f"Stop verification blocked on {symbol}: {exc}", symbol=symbol)
            return False
        try:
            if not await repair("TAKE_PROFIT_MARKET", tp_price):
                raise RuntimeError("TP not confirmed by open orders")
        except _RECONCILIATION_ERRORS as exc:
            LOGGER.warning("TP retry on %s, verified stop preserved: %s", symbol, exc)
            self._writer.execute(
                """UPDATE orders SET protection_pending=1
                   WHERE account_id=? AND mode=? AND symbol=? AND position_side=?
                   AND plan_id=? AND owner='BOT' AND role='ENTRY'""",
                (*scope, plan_id),
            )
            # SL is verified. Retry TP locally without blocking unrelated entries.
            return True
        clear_pending()
        return True

    def _record_exit(
        self,
        response: dict[str, Any],
        symbol: str,
        ps: str,
        plan_id: str,
        side: str,
        amount: float,
        role: str,
        attempt: str,
    ) -> None:
        oid, trigger = exchange_ids(response)
        if not oid and not trigger:
            raise ValueError(f"Missing exchange order ID for {role}")
        now = int(time.time() * 1000)
        with self._writer.transaction() as conn:
            _, _, key = upsert_order_conn(
                conn,
                {
                    **response,
                    "id": oid or trigger,
                    "clientOrderId": attempt,
                    "symbol": symbol,
                    "side": side,
                    "amount": amount,
                    "positionSide": ps,
                },
                account_id=self.account_id,
                mode=self.mode,
                plan_id=plan_id,
                now_ms=now,
                hedged=self._gw.hedged,
            )
            conn.execute(
                """UPDATE orders SET owner='BOT',role=?,reduce_only=1,trigger_order_id=?,plan_id=?
                WHERE account_id=? AND mode=?
                    AND symbol=? AND position_side=? AND client_order_id=?""",
                (role, trigger or None, plan_id, self.account_id, self.mode, symbol, ps, key),
            )

            if role == "TP1":
                conn.execute(
                    """UPDATE orders SET tp1_sent=1 WHERE account_id=? AND mode=? AND symbol=?
                       AND position_side=? AND plan_id=? AND role='ENTRY' AND owner='BOT'
                       AND tp1_sent=0""",
                    (self.account_id, self.mode, symbol, ps, plan_id),
                )
            mark_fills_dirty_if_present_conn(
                conn,
                account_id=self.account_id,
                mode=self.mode,
                symbol=symbol,
                now_ms=now,
            )
        self.rebuild_dirty_pnl(symbol)

    async def execute_plan(
        self,
        *,
        plan: TradePlan,
        recheck_before_send: Callable[[], Awaitable[tuple[float, str]]],
        single_intraday_slot: bool | None = None,
        pre_send_gate: Callable[[], str | None] | None = None,
        cycle_plan_id: str | None = None,
        cycle_plan_id_fn: Callable[[], str | None] | None = None,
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
            if self.auth_locked or profile_rejection(plan):
                return OrderStatus.REJECTED
            amount, reason = await recheck_before_send()
            if not math.isfinite(amount) or amount <= 0:
                LOGGER.info("Pre-send lock recheck rejected %s: %s", plan.symbol, reason)
                return OrderStatus.REJECTED

            now_ms = int(time.time() * 1000)
            if plan.expires_at_ms and plan.expires_at_ms <= now_ms:
                return OrderStatus.EXPIRED

            existing = self._writer.fetchone(
                "SELECT status FROM orders WHERE account_id=? "
                "AND mode=? AND symbol=? AND position_side=? AND client_order_id = ?;",
                (self.account_id, self.mode, plan.symbol, pos_side, coid),
            )
            if existing is not None:
                return OrderStatus(str(existing["status"]))

            # One writer, one event loop. No await from this cross-symbol check
            # through QUEUED persistence, including after the asynchronous quote.
            use_single_slot = (
                self.single_intraday_slot
                if single_intraday_slot is None
                else single_intraday_slot
            )
            if intraday_slot_blocked(
                self._writer,
                tf=plan.tf,
                account_id=self.account_id,
                mode=self.mode,
                single_intraday_slot=use_single_slot,
            ):
                LOGGER.info("Intraday slot occupied, rejecting %s", plan.plan_id)
                return OrderStatus.REJECTED

            tp1_val: float | None = None
            if self.enable_tp1_breakeven:
                try:
                    raw_meta: object = loads(plan.meta_json)
                    raw_tp1: object = (
                        cast(dict[str, object], raw_meta).get("tp1_price")
                        if isinstance(raw_meta, dict)
                        else None
                    )
                except (ValueError, TypeError) as exc:
                    LOGGER.warning(
                        "Ignoring malformed meta_json tp1_price on %s: %s", plan.plan_id, exc
                    )
                    raw_tp1 = None
                parsed_tp1 = parse_opt_finite_float(raw_tp1)
                if parsed_tp1 is not None:
                    cand_tp1 = self._gw.format_price(plan.symbol, parsed_tp1)
                    eff_entry = self._gw.format_price(plan.symbol, plan.entry_price)
                    eff_tp = self._gw.format_price(plan.symbol, plan.tp_price)
                    valid_tp1 = (
                        eff_entry < cand_tp1 < eff_tp
                        if plan.direction == "LONG"
                        else eff_tp < cand_tp1 < eff_entry
                    )
                    if valid_tp1:
                        tp1_val = cand_tp1
                    else:
                        LOGGER.warning(
                            "Ignoring invalid rounded tp1_price=%r (formatted=%r) on %s",
                            raw_tp1,
                            cand_tp1,
                            plan.plan_id,
                        )
                elif raw_tp1 is not None:
                    LOGGER.warning("Ignoring invalid tp1_price=%r on %s", raw_tp1, plan.plan_id)

            eff_cycle_id = cycle_plan_id_fn() if cycle_plan_id_fn is not None else cycle_plan_id
            if eff_cycle_id:
                parent_base = eff_cycle_id.split(":leg", 1)[0]
                tag = hashlib.sha256(plan.plan_id.encode()).hexdigest()[:6]
                legs = [
                    (f"{parent_base}:legp{tag}", coid, plan.entry_price, amount)
                ]
            else:
                legs = self._resolve_entry_legs(plan, total_amount=amount, order_type=order_type)
            for leg_plan_id, leg_coid, leg_price, leg_amount in legs:
                record_entry_plan(
                    self._writer,
                    replace(plan, plan_id=leg_plan_id, entry_price=leg_price),
                    account_id=self.account_id,
                    mode=self.mode,
                )
                self.persist_queued_order(
                    OrderState(
                        client_order_id=leg_coid,
                        exchange_order_id=None,
                        plan_id=leg_plan_id,
                        symbol=plan.symbol,
                        side=side_up,
                        order_type=order_type.upper(),
                        status=OrderStatus.QUEUED,
                        price=None if order_type == "market" else leg_price,
                        amount=leg_amount,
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
                        expires_at_ms=plan.expires_at_ms or None,
                        account_id=self.account_id,
                        mode=self.mode,
                    )
                )
            if tp1_val is not None:
                for _lp, lc, _lpx, _lamt in legs:
                    self._writer.execute(
                        """UPDATE orders SET tp1_price=? WHERE account_id=? AND mode=?
                        AND symbol=? AND position_side=? AND client_order_id=?""",
                        (tp1_val, self.account_id, self.mode, plan.symbol, pos_side, lc),
                    )
            try:
                await self._gw.ensure_leverage(plan.symbol, self._leverage)
            except _EXCHANGE_ERRORS as exc:
                kind = classify_ccxt_error(exc)
                err_ts = int(time.time() * 1000)
                if kind == GatewayErrorKind.AUTH_P0:
                    self.auth_locked = True
                    self._safe_emit_p0(
                        f"BingX auth failed on {plan.symbol}: {exc}",
                        event_type="AUTH_P0",
                        symbol=plan.symbol,
                    )
                for _lp, lc, _lpx, _lamt in legs:
                    update_order_status(
                        self._writer,
                        account_id=self.account_id,
                        mode=self.mode,
                        symbol=plan.symbol,
                        position_side=pos_side,
                        client_order_id=lc,
                        status=OrderStatus.REJECTED,
                        now_ms=err_ts,
                        raw_error=str(exc),
                    )
                return OrderStatus.REJECTED
            primary_status: OrderStatus = OrderStatus.REJECTED
            for idx, (leg_plan_id, leg_coid, leg_price, leg_amount) in enumerate(legs):
                if self.auth_locked:
                    update_order_status(
                        self._writer,
                        account_id=self.account_id,
                        mode=self.mode,
                        symbol=plan.symbol,
                        position_side=pos_side,
                        client_order_id=leg_coid,
                        status=OrderStatus.REJECTED,
                        now_ms=int(time.time() * 1000),
                        raw_error="AUTH_LOCKED",
                    )
                    if idx == 0:
                        primary_status = OrderStatus.REJECTED
                    break
                if pre_send_gate is not None:
                    leg_gate_err = pre_send_gate()
                    if leg_gate_err:
                        update_order_status(
                            self._writer,
                            account_id=self.account_id,
                            mode=self.mode,
                            symbol=plan.symbol,
                            position_side=pos_side,
                            client_order_id=leg_coid,
                            status=OrderStatus.REJECTED,
                            now_ms=int(time.time() * 1000),
                            raw_error=leg_gate_err,
                        )
                        if idx == 0:
                            primary_status = OrderStatus.REJECTED
                        break
                try:
                    resp = await self._gw.create_entry_order(
                        symbol=plan.symbol,
                        side=side_lit,
                        order_type=order_type,
                        amount=leg_amount,
                        price=None if order_type == "market" else leg_price,
                        sl_price=plan.sl_price,
                        tp_price=plan.tp_price,
                        client_order_id=leg_coid,
                        post_only=post_only,
                    )
                except ValueError as val_exc:
                    update_order_status(
                        self._writer,
                        account_id=self.account_id,
                        mode=self.mode,
                        symbol=plan.symbol,
                        position_side=pos_side,
                        client_order_id=leg_coid,
                        status=OrderStatus.REJECTED,
                        now_ms=int(time.time() * 1000),
                        raw_error=str(val_exc),
                    )
                    if idx == 0:
                        primary_status = OrderStatus.REJECTED
                        break
                    continue
                except _EXCHANGE_ERRORS as exc:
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
                            account_id=self.account_id,
                            mode=self.mode,
                            symbol=plan.symbol,
                            position_side=pos_side,
                            client_order_id=leg_coid,
                            status=OrderStatus.REJECTED,
                            now_ms=err_ts,
                            raw_error=str(exc),
                        )
                        if idx == 0:
                            primary_status = OrderStatus.REJECTED
                        break
                    if kind == GatewayErrorKind.REJECT:
                        update_order_status(
                            self._writer,
                            account_id=self.account_id,
                            mode=self.mode,
                            symbol=plan.symbol,
                            position_side=pos_side,
                            client_order_id=leg_coid,
                            status=OrderStatus.REJECTED,
                            now_ms=err_ts,
                            raw_error=str(exc),
                        )
                        if idx == 0:
                            primary_status = OrderStatus.REJECTED
                            break
                        continue
                    update_order_status(
                        self._writer,
                        account_id=self.account_id,
                        mode=self.mode,
                        symbol=plan.symbol,
                        position_side=pos_side,
                        client_order_id=leg_coid,
                        status=OrderStatus.IN_FLIGHT,
                        now_ms=err_ts,
                        raw_error=str(exc),
                    )
                    if idx == 0:
                        primary_status = OrderStatus.IN_FLIGHT
                    break

                with self._writer.transaction() as conn:
                    _prev, new_filled, _ = upsert_order_conn(
                        conn,
                        {
                            **resp,
                            "symbol": plan.symbol,
                            "clientOrderId": leg_coid,
                            "positionSide": pos_side,
                        },
                        account_id=self.account_id,
                        mode=self.mode,
                        plan_id=leg_plan_id,
                        now_ms=int(time.time() * 1000),
                        hedged=self._gw.hedged,
                    )

                leg_row = self._writer.fetchone(
                    "SELECT status FROM orders WHERE account_id=? "
                    "AND mode=? AND symbol=? AND position_side=? AND client_order_id = ?;",
                    (self.account_id, self.mode, plan.symbol, pos_side, leg_coid),
                )
                leg_status = (
                    OrderStatus(str(leg_row[0]))
                    if leg_row is not None
                    else OrderStatus.SUBMITTED
                )
                if idx == 0:
                    primary_status = leg_status
                if new_filled > 0.0 and not await self.verify_or_repair_protection(
                    symbol=plan.symbol,
                    direction=plan.direction,
                    expected_qty=new_filled,
                    sl_price=plan.sl_price,
                    tp_price=plan.tp_price,
                    plan_id=leg_plan_id,
                    entry_coid=leg_coid,
                ):
                    self.reconciled = False
                    break
            else:
                return primary_status
            cancel_ts = int(time.time() * 1000)
            for _lp, unsent_coid, _lpx, _lamt in legs[idx + 1 :]:
                update_order_status(
                    self._writer,
                    account_id=self.account_id,
                    mode=self.mode,
                    symbol=plan.symbol,
                    position_side=pos_side,
                    client_order_id=unsent_coid,
                    status=OrderStatus.REJECTED,
                    now_ms=cancel_ts,
                    raw_error="PREV_LEG_FAILED",
                )
            return primary_status

    def _resolve_entry_legs(
        self,
        plan: TradePlan,
        *,
        total_amount: float,
        order_type: Literal["limit", "market"],
    ) -> list[tuple[str, str, float, float]]:
        """Split a limit plan into 2-3 grid legs when enabled, else return strictly 1 leg."""
        single = [
            (
                plan.plan_id,
                make_client_order_id(plan.plan_id, "entry"),
                plan.entry_price,
                total_amount,
            )
        ]
        if not self.enable_multi_order_grid or order_type == "market":
            return single
        try:
            raw_meta: object = loads(plan.meta_json)
        except (ValueError, TypeError):
            return single
        if not isinstance(raw_meta, dict):
            return single
        raw_legs: object = cast(dict[str, object], raw_meta).get("grid_legs")
        if not isinstance(raw_legs, list) or len(cast(list[object], raw_legs)) < 2:
            return single
        parsed_legs: list[dict[str, float | int]] = []
        for item in cast(list[object], raw_legs):
            if not isinstance(item, dict):
                return single
            d = cast(dict[str, object], item)
            px = parse_opt_finite_float(d.get("price"))
            wt = parse_opt_finite_float(d.get("weight", 1.0))
            if px is None or px <= 0.0 or wt is None or wt <= 0.0:
                return single
            parsed_legs.append({"price": px, "weight": wt})
        policy = StrategyPolicy()
        slip = max(0.0, self.stop_slippage_bps) / 10_000.0
        sign = 1 if plan.direction == "LONG" else -1
        eff_sl = plan.sl_price * (1.0 - sign * slip)
        risk_per_unit = (
            abs(plan.entry_price - eff_sl)
            + plan.entry_price * (policy.maker_fee_rate + policy.spread_cost_rate)
            + eff_sl * (policy.taker_fee_rate + slip)
        )
        total_risk_usdt = total_amount * risk_per_unit
        allocs = compute_grid_allocations(
            legs=parsed_legs,
            sl_price=plan.sl_price,
            direction=plan.direction,
            total_risk_usdt=total_risk_usdt,
            round_trip_cost_rate=policy.round_trip_cost_rate,
            stop_slippage_rate=slip,
            weighting_mode=self.grid_weighting_mode,
        )
        if len(allocs) < 2:
            return single
        min_qty, _step, _tick, min_notional = self._gw.market_rules(plan.symbol)
        eff_min_notional = max(min_notional, 5.0)
        resolved: list[tuple[str, str, float, float]] = []
        total_notional = 0.0
        for idx, alloc in enumerate(allocs, start=1):
            leg_px = self._gw.format_price(plan.symbol, alloc.price)
            leg_qty = self._gw.format_amount(plan.symbol, alloc.qty)
            if (
                leg_px <= 0.0
                or leg_qty <= 0.0
                or sign * (leg_px - plan.sl_price) <= 0.0
                or (min_qty > 0.0 and leg_qty < min_qty)
                or leg_qty * leg_px < eff_min_notional
            ):
                return single
            total_notional += leg_qty * leg_px
            leg_plan_id = plan.plan_id if idx == 1 else f"{plan.plan_id}:leg{idx}"
            leg_coid = make_client_order_id(
                plan.plan_id, "entry" if idx == 1 else f"leg{idx}"
            )
            resolved.append((leg_plan_id, leg_coid, leg_px, leg_qty))
        if self.max_exposure_usdt > 0.0 and total_notional > self.max_exposure_usdt:
            return single
        return resolved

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
                    "FROM orders WHERE account_id=? "
                    "AND mode=? AND symbol=? AND position_side=? AND client_order_id = ?;",
                    (
                        self.account_id,
                        self.mode,
                        ord_obj.get("symbol"),
                        infer_order_meta(ord_obj, known_bot_coids=set(), hedged=self._gw.hedged)[3],
                        coid,
                    ),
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
        self.rebuild_dirty_pnl()
        return triggers

    def handle_ws_positions(self, positions: list[dict[str, Any]]) -> list[str]:
        """Upsert WS positions with signed direction normalization & event_ts_ms guard."""
        now_ms = int(time.time() * 1000)
        closed_syms: list[str] = []
        corrupt_seen = False
        with self._writer.transaction() as conn:
            for pos in positions:
                sym = str(pos.get("symbol") or "")
                if not sym:
                    continue
                direction, pos_side, amt = parse_position_state(pos, hedged=self._gw.hedged)
                if amt is None:
                    LOGGER.warning(
                        "Ignoring corrupt/non-finite WS position qty on %s (%s): %r",
                        sym,
                        pos_side,
                        pos,
                    )
                    corrupt_seen = True
                    continue
                ev_ts = parse_int_ts(pos.get("lastUpdateTimestamp") or pos.get("timestamp"), now_ms)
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
                mark_val = parse_positive_float(pos.get("markPrice"))
                record_position_mark(
                    conn, self.account_id, self.mode, sym, pos_side, direction, ev_ts, mark_val
                )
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
                        parse_finite_float(pos.get("entryPrice"), 0.0),
                        mark_val,
                        parse_finite_float(pos.get("unrealizedPnl"), 0.0),
                        parse_positive_float(pos.get("leverage")) or 1.0,
                        origin,
                        now_ms,
                        ev_ts,
                        now_ms,
                    ),
                )
        if corrupt_seen:
            self.reconciled = False
        return closed_syms

    async def poll_and_expire_orders(
        self, cancelled_plans: frozenset[str] = _NO_CANCELLATIONS
    ) -> None:
        """Resolve non-terminal orders and cancel strictly expired BOT ENTRY orders (P0.3/P0.7)."""
        now_ms = int(time.time() * 1000)
        await self.resolve_non_terminal_orders()

        expired_entries = list_expired_bot_entries(
            self._writer, now_ms, account_id=self.account_id, mode=self.mode,
            cancelled_plans=cancelled_plans,
        )
        for coid, ex_id, sym, _prev_filled, side_str, sl_p, tp_p, plan_id in expired_entries:
            async with self.symbol_lock(sym):
                try:
                    await self._gw.cancel_order(ex_id, sym)
                except _EXCHANGE_ERRORS as exc:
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
                except _RECONCILIATION_ERRORS as f_exc:
                    self.reconciled = False
                    LOGGER.warning(
                        "Post-cancel fetch failed for %s (%s); keeping IN_FLIGHT: %s",
                        coid,
                        sym,
                        f_exc,
                    )
                    update_order_status(
                        self._writer,
                        account_id=self.account_id,
                        mode=self.mode,
                        symbol=sym,
                        position_side=self._target_pos_side(
                            "LONG" if side_str == "BUY" else "SHORT"
                        ),
                        client_order_id=coid,
                        status=OrderStatus.IN_FLIGHT,
                        now_ms=int(time.time() * 1000),
                        raw_error=f"cancel_fetch_uncertain: {f_exc}",
                    )
                if final_filled > 0.0 and sl_p is not None and tp_p is not None:
                    direction: Literal["LONG", "SHORT"] = "LONG" if side_str == "BUY" else "SHORT"
                    if not await self.verify_or_repair_protection(
                        symbol=sym,
                        direction=direction,
                        expected_qty=final_filled,
                        sl_price=sl_p,
                        tp_price=tp_p,
                        plan_id=plan_id or coid,
                        entry_coid=coid,
                    ):
                        self.reconciled = False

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
            SELECT symbol, position_side, amount, entry_price, mark_price, opened_at_ms, event_ts_ms
            FROM positions
            WHERE account_id = ? AND mode = ? AND amount > 0;
            """,
            (self.account_id, self.mode),
        )
        ord_rows = self._writer.fetchall(
            """
            SELECT o.symbol, o.position_side, o.plan_id, o.amount, o.filled,
                   o.price, o.avg_price, o.status, o.owner,
                   COALESCE((
                       SELECT SUM(t.amount) FROM trades_pnl t
                       WHERE t.account_id = o.account_id AND t.mode = o.mode
                         AND t.symbol = o.symbol AND t.position_side = o.position_side
                         AND t.plan_id = o.plan_id
                   ), 0.0) AS closed_qty
            FROM orders o
            WHERE o.account_id = ? AND o.mode = ? AND o.role = 'ENTRY'
              AND (
                  o.status IN ('QUEUED', 'IN_FLIGHT', 'SUBMITTED', 'WORKING', 'PARTIALLY_FILLED')
                  OR (
                      o.status IN ('FILLED', 'CANCELLED')
                      AND o.filled > 0
                      AND (o.protection_pending=1 OR o.updated_at_ms >= ?)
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
            pos_mark = parse_positive_float(r["mark_price"])
            pos_ts = int(r["event_ts_ms"] or 0)
            sampled_row = self._writer.fetchone(
                """SELECT mark_price, observed_at_ms FROM position_marks
                   WHERE account_id=? AND mode=? AND symbol=? AND position_side=?
                   ORDER BY observed_at_ms DESC LIMIT 1;""",
                (self.account_id, self.mode, s, ps),
            )
            sampled_mark = (
                parse_positive_float(sampled_row["mark_price"])
                if sampled_row is not None and int(sampled_row["observed_at_ms"] or 0) >= pos_ts
                else None
            )
            px = (
                sampled_mark
                or pos_mark
                or (parse_positive_float(quote_mark) if s == symbol else None)
                or parse_positive_float(r["entry_price"])
            )
            if px is None:
                return False, len(occupied_slots), total_exposure, True
            total_exposure += amt * px

        for r in ord_rows:
            s = str(r["symbol"])
            ps = str(r["position_side"])
            slot_key = (s, ps) if self._gw.hedged else (s, "BOTH")
            st = str(r["status"])
            amt = parse_finite_float(r["amount"], 0.0)
            filled = parse_finite_float(r["filled"], 0.0)
            px = (
                parse_positive_float(r["avg_price"])
                or parse_positive_float(r["price"])
                or (parse_positive_float(quote_mark) if s == symbol else None)
                or 0.0
            )

            if st not in ("FILLED", "CANCELLED", "EXPIRED", "REJECTED"):
                occupied_slots.add(slot_key)
                rem = max(amt - filled, 0.0)
                if rem > 0.0:
                    if px <= 0.0:
                        return False, len(occupied_slots), total_exposure, True
                    total_exposure += rem * px

            # P0.8: Carry unreflected open filled portion until `positions` snapshot catches up.
            reflected = pos_qty_by_key.get(slot_key, 0.0)
            still_open = max(filled - float(r["closed_qty"] or 0.0), 0.0)
            if still_open > reflected + 1e-8 and str(r["owner"]) == "BOT":
                occupied_slots.add(slot_key)
                unreflected = still_open - reflected
                if px <= 0.0:
                    return False, len(occupied_slots), total_exposure, True
                total_exposure += unreflected * px

        target_slot = (symbol, target_pos_side) if self._gw.hedged else (symbol, "BOTH")
        has_conflict = target_slot in occupied_slots
        return True, len(occupied_slots), total_exposure, has_conflict

    def compute_portfolio_risk(self, *, now_ms: int) -> tuple[float, float]:
        """Compute non-BE concurrent risk USDT and 7-day realized loss USDT from execution.db."""
        pos_rows = self._writer.fetchall(
            """SELECT p.symbol, p.position_side, p.side, p.amount, p.entry_price,
                      COALESCE(
                          NULLIF(p.sl_price, 0),
                          (
                              SELECT o.sl_price FROM orders o
                              WHERE o.account_id = p.account_id AND o.mode = p.mode
                                AND o.symbol = p.symbol AND o.position_side = p.position_side
                                AND o.owner = 'BOT' AND o.role = 'ENTRY' AND o.filled > 0
                                AND o.sl_price > 0
                              ORDER BY o.updated_at_ms DESC LIMIT 1
                          ),
                          (
                              SELECT o.price FROM orders o
                              WHERE o.account_id = p.account_id AND o.mode = p.mode
                                AND o.symbol = p.symbol AND o.position_side = p.position_side
                                AND o.role = 'SL'
                                AND o.status IN ('WORKING', 'SUBMITTED', 'IN_FLIGHT')
                                AND o.price > 0
                              ORDER BY o.updated_at_ms DESC LIMIT 1
                          )
                      ) AS sl_price
               FROM positions p
               WHERE p.account_id = ? AND p.mode = ? AND p.amount > 0;""",
            (self.account_id, self.mode),
        )
        ord_rows = self._writer.fetchall(
            """SELECT o.symbol, o.position_side, o.plan_id, o.status,
                      o.amount, o.filled, o.price, o.sl_price,
                      COALESCE(
                          (
                              SELECT SUM(t.amount) FROM trades_pnl t
                              WHERE t.account_id = o.account_id AND t.mode = o.mode
                                AND t.symbol = o.symbol AND t.position_side = o.position_side
                                AND t.plan_id = o.plan_id
                          ),
                          0.0
                      ) AS closed_qty
               FROM orders o
               WHERE o.account_id = ? AND o.mode = ? AND o.role = 'ENTRY'
                 AND o.status IN (
                     'QUEUED', 'IN_FLIGHT', 'SUBMITTED', 'WORKING', 'PARTIALLY_FILLED', 'FILLED'
                 );""",
            (self.account_id, self.mode),
        )
        open_risk = 0.0
        pos_qty_remaining: dict[tuple[str, str], float] = {}
        for r in pos_rows:
            amt = abs(float(r["amount"]))
            key = (str(r["symbol"]), str(r["position_side"] or "BOTH"))
            pos_qty_remaining[key] = pos_qty_remaining.get(key, 0.0) + amt
            entry = parse_positive_float(r["entry_price"])
            if entry is None:
                continue
            sl = parse_positive_float(r["sl_price"])
            side = str(r["side"] or "").upper()
            if sl is None:
                open_risk += amt * entry
                continue
            in_be = (side == "LONG" and sl >= entry) or (side == "SHORT" and sl <= entry)
            if not in_be:
                open_risk += amt * abs(entry - sl)
        non_term_statuses = frozenset(
            {"QUEUED", "IN_FLIGHT", "SUBMITTED", "WORKING", "PARTIALLY_FILLED"}
        )
        for r in ord_rows:
            status_str = str(r["status"] or "").upper()
            amt_val = parse_finite_float(r["amount"], 0.0)
            filled_val = parse_finite_float(r["filled"], 0.0)
            closed_val = parse_finite_float(r["closed_qty"], 0.0)
            px = parse_positive_float(r["price"])
            if px is None:
                continue
            sl = parse_positive_float(r["sl_price"])
            risk_per_unit = abs(px - sl) if sl is not None else px
            if status_str in non_term_statuses:
                rem = max(amt_val - filled_val, 0.0)
                if rem > 0.0:
                    open_risk += rem * risk_per_unit
            # Carry filled risk not yet reflected in positions snapshot (subtracting closed qty).
            eff_filled = max(filled_val, amt_val) if status_str == "FILLED" else filled_val
            net_filled = max(eff_filled - closed_val, 0.0)
            if net_filled > 0.0:
                key = (str(r["symbol"]), str(r["position_side"] or "BOTH"))
                avail_pos = pos_qty_remaining.get(key, 0.0)
                covered = min(net_filled, avail_pos)
                pos_qty_remaining[key] = max(avail_pos - covered, 0.0)
                unreflected = max(net_filled - covered, 0.0)
                if unreflected > 0.0:
                    open_risk += unreflected * risk_per_unit

        week_ago_ms = max(now_ms - 7 * 86_400_000, 0)
        pnl_row = self._writer.fetchone(
            """SELECT COALESCE(SUM(net_pnl), 0.0) AS net_sum
               FROM trades_pnl WHERE account_id = ? AND mode = ? AND closed_at_ms >= ?;""",
            (self.account_id, self.mode, week_ago_ms),
        )
        weekly_net = float(pnl_row["net_sum"]) if pnl_row is not None else 0.0
        weekly_loss = max(-weekly_net, 0.0)
        return open_risk, weekly_loss

    async def _fill_direction(
        self, symbol: str, order_id: str, side: str, ps: str
    ) -> tuple[str, str]:
        """BingX allFillOrders can omit both side fields. Resolve by exchange ID."""
        if not order_id:
            raise ValueError("Missing exchange order ID")
        if not self._gw.hedged:
            ps = "BOTH"
        if not side or not ps:
            matches = self._writer.fetchall(
                """SELECT side, position_side FROM orders
                   WHERE account_id=? AND mode=? AND symbol=? AND exchange_order_id=?
                   AND (?='' OR position_side=?)""",
                (self.account_id, self.mode, symbol, order_id, ps, ps),
            )
            if len(matches) == 1:
                actual_side, actual_ps = tuple(matches[0])
            else:
                order = await self._gw.fetch_order(order_id, symbol)
                if exchange_ids(order)[0] != order_id or order.get("symbol") != symbol:
                    raise ValueError("Unrelated exchange order for fill")
                raw_info = order.get("info")
                info = cast(dict[str, object], raw_info) if isinstance(raw_info, dict) else {}
                actual_side = str(order.get("side") or info.get("side") or "").upper()
                actual_ps = str(
                    info.get("positionSide")
                    or order.get("positionSide")
                    or ("" if self._gw.hedged else "BOTH")
                ).upper()
            if not self._gw.hedged:
                actual_ps = "BOTH"
            if (side and side != actual_side) or (ps and ps != actual_ps):
                raise ValueError("Fill/order direction mismatch")
            side, ps = actual_side, actual_ps
        valid_ps = ("LONG", "SHORT") if self._gw.hedged else ("BOTH",)
        if side not in ("BUY", "SELL") or ps not in valid_ps:
            raise ValueError("Ambiguous fill direction")
        return side, ps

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

                trades = await self._gw.fetch_my_trades(sym, since=since_ms, limit=100)
                occurrences: dict[str, int] = {}
                batch: list[
                    tuple[
                        str,
                        str | None,
                        str | None,
                        str,
                        str,
                        str,
                        float,
                        float,
                        float | None,
                        str,
                        int,
                    ]
                ] = []
                for tr in trades:
                    raw_info = tr.get("info")
                    info = cast(dict[str, object], raw_info) if isinstance(raw_info, dict) else {}
                    order_id = str(tr.get("order") or info.get("orderId") or "")
                    side = str(tr.get("side") or info.get("side") or "").upper()
                    ps = str(info.get("positionSide") or tr.get("positionSide") or "").upper()
                    side, ps = await self._fill_direction(sym, order_id, side, ps)
                    ts_ms = parse_int_ts(tr.get("timestamp"), 0)
                    price = parse_finite_float(tr.get("price"), 0.0)
                    qty = parse_finite_float(tr.get("amount"), 0.0)
                    if (
                        not order_id
                        or side not in ("BUY", "SELL")
                        or ps not in ("LONG", "SHORT", "BOTH")
                        or ts_ms <= 0
                        or price <= 0
                        or qty <= 0
                        or tr.get("symbol") not in (None, sym)
                    ):
                        raise ValueError("Incomplete or misrouted fill")
                    raw_fee = tr.get("fee")
                    if raw_fee is not None and not isinstance(raw_fee, dict):
                        raise ValueError("Malformed fill fee payload")
                    fee = cast(dict[str, object], raw_fee) if isinstance(raw_fee, dict) else {}
                    currency = str(fee.get("currency") or info.get("currency") or "UNKNOWN")
                    raw_cost: object = fee.get("cost")
                    if raw_cost is not None:
                        cost_val: float | None = parse_opt_finite_float(raw_cost)
                        if cost_val is None:
                            raise ValueError("Non-finite fill fee")
                    else:
                        cost_val = None
                    fid = str(tr.get("id") or "")
                    if not fid:
                        # Count identical fills per window when tradeId is absent.
                        cost_tag = "none" if cost_val is None else f"{cost_val}"
                        base = f"{order_id}:{ts_ms}:{side}:{ps}:{price}:{qty}:{currency}:{cost_tag}"
                        occurrences[base] = occurrences.get(base, 0) + 1
                        fid = f"{base}:{occurrences[base]}"
                    raw_coid: object = (
                        tr.get("clientOrderId")
                        or info.get("clientOrderID")
                        or info.get("clientOrderId")
                    )
                    coid_str = str(raw_coid) if raw_coid else None
                    batch.append(
                        (
                            fid,
                            coid_str,
                            order_id,
                            sym,
                            ps,
                            side,
                            price,
                            qty,
                            cost_val,
                            currency,
                            ts_ms,
                        )
                    )
                    max_ts, last_fid = max((max_ts, last_fid), (ts_ms, fid))
                inserted = await asyncio.to_thread(
                    record_fills_batch,
                    self._writer,
                    batch,
                    account_id=self.account_id,
                    mode=self.mode,
                    symbol=sym,
                )
                self.fill_gaps.discard(sym)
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
                    await asyncio.to_thread(
                        reconstruct_trades_pnl_from_fills,
                        self._writer, sym, account_id=self.account_id, mode=self.mode
                    )
                    total_inserted += inserted
            except _RECONCILIATION_ERRORS as exc:
                self.fill_gaps.add(sym)
                self._safe_emit_p0(
                    f"Fill history incomplete on {sym}: {exc}",
                    event_type="FILL_HISTORY_GAP",
                    symbol=sym,
                )
        return total_inserted

    async def _recover_tp1_fill(
        self, symbol: str, ps: str, plan: str, sign: int, initial: float, qty: float
    ) -> bool:
        """A timed-out close can already have filled. Relink only an exact, scoped reduction."""
        attempt = make_client_order_id(plan, "tp1")
        close_side = "sell" if sign == 1 else "buy"
        rows = self._writer.fetchall(
            """SELECT exchange_order_id, amount FROM fills
               WHERE account_id=? AND mode=? AND symbol=? AND position_side=?
               AND client_order_id=? AND side=? AND exchange_order_id IS NOT NULL""",
            (self.account_id, self.mode, symbol, ps, attempt, close_side.upper()),
        )
        if not rows:
            # BingX allFillOrders omits clientOrderId; recover exchange_order_id by client lookup.
            try:
                fetched = await self._gw.fetch_order_by_client_id(attempt, symbol)
            except ccxt.OrderNotFound:
                return False
            ex_id, _ = exchange_ids(fetched)
            if not ex_id:
                return False
            rows = self._writer.fetchall(
                """SELECT exchange_order_id, amount FROM fills
                   WHERE account_id=? AND mode=? AND symbol=? AND position_side=?
                   AND exchange_order_id=? AND side=?""",
                (self.account_id, self.mode, symbol, ps, ex_id, close_side.upper()),
            )
        if len({r[0] for r in rows}) != 1:
            return False
        filled = sum(Decimal(str(r[1])) for r in rows)
        half = self._gw.format_amount(symbol, initial / 2)
        if filled != Decimal(str(initial)) - Decimal(str(qty)) or filled > Decimal(str(half)):
            return False
        self._record_exit(
            {
                "id": rows[0][0],
                "filled": float(filled),
                "type": "market",
                "status": "closed" if filled == Decimal(str(half)) else "open",
            },
            symbol, ps, plan, close_side, half, "TP1", attempt,
        )
        return True

    async def _cancel_partial_entry_before_tp1(
        self,
        *,
        symbol: str,
        ps: str,
        plan: str,
        coid: str,
        direction: Literal["LONG", "SHORT"],
        ex_id: str | None,
        prev_filled: float,
        sl_price: float,
        tp_price: float,
    ) -> tuple[bool, float, Decimal, float | None]:
        """Cancel remaining open ENTRY order on a PARTIALLY_FILLED fill before TP1/BE."""
        if not ex_id:
            LOGGER.warning(
                "Cannot cancel PARTIALLY_FILLED entry %s without exchange_order_id",
                coid,
            )
            return False, 0.0, Decimal("0"), None
        try:
            await self._gw.cancel_order(ex_id, symbol)
        except ccxt.OrderNotFound:
            LOGGER.info("PARTIALLY_FILLED entry %s already absent on %s", coid, symbol)
        except _EXCHANGE_ERRORS as exc:
            LOGGER.warning("Cancel PARTIALLY_FILLED entry %s (%s) failed: %s", coid, symbol, exc)
        try:
            final_ord = await self._gw.fetch_order(ex_id, symbol)
        except _RECONCILIATION_ERRORS as exc:
            LOGGER.warning("Post-cancel fetch failed for %s (%s): %s", coid, symbol, exc)
            return False, 0.0, Decimal("0"), None
        with self._writer.transaction() as conn:
            _, final_filled, _ = upsert_order_conn(
                conn,
                final_ord,
                account_id=self.account_id,
                mode=self.mode,
                now_ms=int(time.time() * 1000),
                hedged=self._gw.hedged,
            )
        updated = self._writer.fetchone(
            """SELECT status, filled, avg_price FROM orders
               WHERE account_id=? AND mode=? AND symbol=? AND position_side=?
                 AND client_order_id=?""",
            (self.account_id, self.mode, symbol, ps, coid),
        )
        if updated is None or str(updated["status"]) not in ("FILLED", "CANCELLED", "EXPIRED"):
            LOGGER.warning(
                "PARTIALLY_FILLED entry %s still non-terminal (%s) before TP1",
                coid,
                updated["status"] if updated else "missing",
            )
            return False, 0.0, Decimal("0"), None
        await self.sync_recent_fills(symbol)
        if symbol in self.fill_gaps:
            return False, 0.0, Decimal("0"), None
        refreshed_qty = 0.0
        for pos in await self._gw.fetch_positions([symbol]):
            d, side, q = position_direction_and_side(pos, hedged=self._gw.hedged)
            if pos.get("symbol") == symbol and side == ps and d == direction and q:
                refreshed_qty = q
                break
        if not refreshed_qty:
            return False, 0.0, Decimal("0"), None
        if final_filled > prev_filled + 1e-12:
            ok_prot = await self.verify_or_repair_protection(
                symbol=symbol,
                direction=direction,
                expected_qty=refreshed_qty,
                sl_price=sl_price,
                tp_price=tp_price,
                plan_id=plan,
                entry_coid=coid,
            )
            if not ok_prot:
                self.reconciled = False
                return False, 0.0, Decimal("0"), None
        return (
            True,
            refreshed_qty,
            Decimal(str(updated["filled"])),
            parse_positive_float(updated["avg_price"]),
        )

    async def _reconcile_emergency_in_flight(
        self,
        *,
        symbol: str,
        ps: str,
        plan_id: str,
        attempt: str,
        expected_qty: float,
    ) -> bool:
        """Verify an IN_FLIGHT EMERGENCY close order on exchange before allowing any retry.

        Returns True ONLY when exchange proves zero emergency order/fill and full qty intact.
        """
        try:
            fetched = await self._gw.fetch_order_by_client_id(attempt, symbol)
        except ccxt.OrderNotFound:
            await self.sync_recent_fills(symbol)
            if symbol in self.fill_gaps:
                return False
            emg_fill = self._writer.fetchone(
                """SELECT SUM(amount) AS qty FROM fills WHERE account_id=? AND mode=? AND symbol=?
                   AND position_side=? AND client_order_id=?""",
                (self.account_id, self.mode, symbol, ps, attempt),
            )
            fill_qty = (
                float(emg_fill["qty"])
                if emg_fill is not None and emg_fill["qty"] is not None
                else 0.0
            )
            if fill_qty > 0.0:
                now_ms = int(time.time() * 1000)
                with self._writer.transaction() as conn:
                    conn.execute(
                        """UPDATE orders SET status='FILLED',
                           filled=MAX(filled, ?), updated_at_ms=?,
                           raw_error='EMERGENCY IN_FLIGHT matched fill on exchange'
                           WHERE account_id=? AND mode=? AND symbol=? AND position_side=?
                             AND client_order_id=? AND owner='BOT' AND role='EMERGENCY'""",
                        (fill_qty, now_ms, self.account_id, self.mode, symbol, ps, attempt),
                    )
                return False
            matched_pos = False
            for pos in await self._gw.fetch_positions([symbol]):
                _, side, q = parse_position_state(pos, hedged=self._gw.hedged)
                if pos.get("symbol") == symbol and side == ps:
                    matched_pos = True
                    if q is None or q < expected_qty:
                        return False
            if not matched_pos:
                return False
            now_ms = int(time.time() * 1000)
            with self._writer.transaction() as conn:
                conn.execute(
                    """UPDATE orders SET status='REJECTED', updated_at_ms=?,
                       raw_error='EMERGENCY IN_FLIGHT verified absent on exchange'
                       WHERE account_id=? AND mode=? AND symbol=? AND position_side=?
                         AND client_order_id=? AND owner='BOT' AND role='EMERGENCY'
                         AND status='IN_FLIGHT'""",
                    (now_ms, self.account_id, self.mode, symbol, ps, attempt),
                )
            return True
        except _RECONCILIATION_ERRORS as exc:
            LOGGER.warning(
                "EMERGENCY in-flight reconciliation deferred for %s (%s): %s",
                attempt,
                symbol,
                exc,
            )
            return False

        now_ms = int(time.time() * 1000)
        with self._writer.transaction() as conn:
            _, _, key = upsert_order_conn(
                conn,
                {**fetched, "symbol": symbol, "clientOrderId": attempt, "positionSide": ps},
                account_id=self.account_id,
                mode=self.mode,
                plan_id=plan_id,
                now_ms=now_ms,
                hedged=self._gw.hedged,
            )
            conn.execute(
                """UPDATE orders SET owner='BOT', role='EMERGENCY', reduce_only=1, plan_id=?
                   WHERE account_id=? AND mode=? AND symbol=? AND position_side=?
                     AND client_order_id=? AND owner='BOT'""",
                (plan_id, self.account_id, self.mode, symbol, ps, key),
            )
        row = self._writer.fetchone(
            """SELECT status, filled FROM orders
               WHERE account_id=? AND mode=? AND symbol=? AND position_side=?
                 AND client_order_id=?""",
            (self.account_id, self.mode, symbol, ps, key),
        )
        return (
            row is not None
            and str(row["status"]) in ("CANCELLED", "EXPIRED", "REJECTED")
            and float(row["filled"] or 0.0) <= 0.0
        )

    async def _reconcile_tp1_in_flight(
        self,
        *,
        symbol: str,
        ps: str,
        plan: str,
        coid: str,
        attempt: str,
        initial: float,
    ) -> bool:
        """Verify an IN_FLIGHT TP1 order on exchange before allowing any retry.

        Returns True ONLY when exchange proves zero TP1 order/fill and full qty intact.
        """
        try:
            fetched = await self._gw.fetch_order_by_client_id(attempt, symbol)
        except ccxt.OrderNotFound:
            await self.sync_recent_fills(symbol)
            if symbol in self.fill_gaps:
                return False
            tp1_fill = self._writer.fetchone(
                """SELECT 1 FROM fills WHERE account_id=? AND mode=? AND symbol=?
                   AND position_side=? AND client_order_id=? LIMIT 1""",
                (self.account_id, self.mode, symbol, ps, attempt),
            )
            if tp1_fill is not None:
                return False
            for pos in await self._gw.fetch_positions([symbol]):
                _, side, q = parse_position_state(pos, hedged=self._gw.hedged)
                if pos.get("symbol") == symbol and side == ps and q is not None and q < initial:
                    return False
            now_ms = int(time.time() * 1000)
            with self._writer.transaction() as conn:
                conn.execute(
                    """UPDATE orders SET status='REJECTED', updated_at_ms=?,
                       raw_error='TP1 IN_FLIGHT verified absent on exchange'
                       WHERE account_id=? AND mode=? AND symbol=? AND position_side=?
                         AND client_order_id=? AND role='TP1' AND status='IN_FLIGHT'""",
                    (now_ms, self.account_id, self.mode, symbol, ps, attempt),
                )
                conn.execute(
                    """UPDATE orders SET tp1_sent=0, updated_at_ms=?
                       WHERE account_id=? AND mode=? AND symbol=? AND position_side=?
                         AND client_order_id=? AND tp1_sent=1""",
                    (now_ms, self.account_id, self.mode, symbol, ps, coid),
                )
            return True
        except _RECONCILIATION_ERRORS as exc:
            LOGGER.warning(
                "TP1 in-flight reconciliation deferred for %s (%s): %s", attempt, symbol, exc
            )
            return False

        now_ms = int(time.time() * 1000)
        with self._writer.transaction() as conn:
            _, _, key = upsert_order_conn(
                conn,
                {**fetched, "symbol": symbol, "clientOrderId": attempt, "positionSide": ps},
                account_id=self.account_id,
                mode=self.mode,
                plan_id=plan,
                now_ms=now_ms,
                hedged=self._gw.hedged,
            )
            conn.execute(
                """UPDATE orders SET owner='BOT', role='TP1', reduce_only=1, plan_id=?
                   WHERE account_id=? AND mode=? AND symbol=? AND position_side=?
                     AND client_order_id=?""",
                (plan, self.account_id, self.mode, symbol, ps, key),
            )
        row = self._writer.fetchone(
            """SELECT status, filled FROM orders
               WHERE account_id=? AND mode=? AND symbol=? AND position_side=?
                 AND client_order_id=?""",
            (self.account_id, self.mode, symbol, ps, key),
        )
        if row is not None and str(row["status"]) in ("CANCELLED", "EXPIRED", "REJECTED") and float(
            row["filled"]
        ) <= 0.0:
            self._writer.execute(
                """UPDATE orders SET tp1_sent=0, updated_at_ms=?
                   WHERE account_id=? AND mode=? AND symbol=? AND position_side=?
                     AND client_order_id=? AND tp1_sent=1""",
                (now_ms, self.account_id, self.mode, symbol, ps, coid),
            )
            return True
        return False

    async def process_tp1(self) -> None:
        """Submit at most one partial exit. Move SL only after a confirmed reduction."""
        if not self.enable_tp1_breakeven:
            return
        rows = self._writer.fetchall(
            """SELECT o.*,p.amount AS live_qty,p.mark_price FROM orders o
            JOIN positions p USING(account_id,mode,symbol,position_side)
            WHERE o.account_id=? AND o.mode=? AND o.owner='BOT' AND o.role='ENTRY'
            AND (o.status IN ('FILLED', 'PARTIALLY_FILLED')
                 OR (o.status IN ('CANCELLED', 'EXPIRED') AND o.filled > 0))
            AND o.tp1_price>0 AND o.tp1_sent<2 AND o.avg_price>0
            AND (o.tp1_sent=1 OR o.protection_pending=0)""",
            (self.account_id, self.mode),
        )
        for row in rows:
            symbol, ps, plan, coid = (
                str(row["symbol"]),
                str(row["position_side"]),
                str(row["plan_id"]),
                str(row["client_order_id"]),
            )
            direction: Literal["LONG", "SHORT"] = "LONG" if row["side"] == "BUY" else "SHORT"
            sign = 1 if direction == "LONG" else -1
            async with self.symbol_lock(symbol):
                await self.sync_recent_fills(symbol)
                if symbol in self.fill_gaps:
                    continue
                for pos in await self._gw.fetch_positions([symbol]):
                    d, side, qty = position_direction_and_side(pos, hedged=self._gw.hedged)
                    if pos.get("symbol") != symbol or side != ps or d != direction or not qty:
                        continue
                    _, meta = self._prove_position_ownership(
                        symbol=symbol, position_side=ps, direction=direction, contracts=qty
                    )
                    if meta is None or meta[3] != coid:
                        continue
                    mark = parse_positive_float(pos.get("markPrice"))
                    with self._writer.transaction() as conn:
                        record_position_mark(
                            conn, self.account_id, self.mode, symbol, ps, direction,
                            int(time.time() * 1000), mark,
                        )
                    args = (self.account_id, self.mode, symbol, ps, coid)
                    base_pid = plan.split(":leg", 1)[0]
                    sum_row = self._writer.fetchone(
                        """SELECT COALESCE(SUM(filled), 0) FROM orders
                           WHERE account_id=? AND mode=? AND symbol=? AND position_side=?
                             AND owner='BOT' AND role='ENTRY'
                             AND (plan_id=? OR plan_id LIKE ?)""",
                        (self.account_id, self.mode, symbol, ps, base_pid, f"{base_pid}:leg%"),
                    )
                    sum_filled = (
                        Decimal(str(sum_row[0]))
                        if sum_row is not None and sum_row[0] is not None
                        else Decimal(str(row["filled"]))
                    )
                    initial = max(Decimal(str(row["filled"])), sum_filled)
                    remaining = Decimal(str(qty))
                    avg_entry = float(row["avg_price"])
                    entry_status = str(row["status"])
                    tp1_sent = int(row["tp1_sent"])
                    attempt = make_client_order_id(plan, "tp1")
                    if tp1_sent == 1 and remaining == initial:
                        can_retry = await self._reconcile_tp1_in_flight(
                            symbol=symbol,
                            ps=ps,
                            plan=plan,
                            coid=coid,
                            attempt=attempt,
                            initial=float(initial),
                        )
                        if not can_retry:
                            continue
                        tp1_sent = 0
                    if not tp1_sent and remaining == initial:
                        if not mark or sign * (mark - float(row["tp1_price"])) < 0:
                            continue
                        if entry_status == "PARTIALLY_FILLED":
                            ok_c, new_qty, new_init, new_avg = (
                                await self._cancel_partial_entry_before_tp1(
                                    symbol=symbol,
                                    ps=ps,
                                    plan=plan,
                                    coid=coid,
                                    direction=direction,
                                    ex_id=(
                                        str(row["exchange_order_id"])
                                        if row["exchange_order_id"]
                                        else None
                                    ),
                                    prev_filled=float(initial),
                                    sl_price=float(row["sl_price"]),
                                    tp_price=float(row["tp_price"]),
                                )
                            )
                            if not ok_c:
                                continue
                            qty, initial = new_qty, new_init
                            remaining = Decimal(str(qty))
                            if new_avg is not None:
                                avg_entry = new_avg
                        half = self._gw.format_amount(symbol, qty / 2)
                        if not 0 < half < qty:
                            continue
                        close_side: Literal["buy", "sell"] = "sell" if sign == 1 else "buy"
                        now_tp1 = int(time.time() * 1000)
                        with self._writer.transaction() as conn:
                            conn.execute(
                                """INSERT INTO orders (
                                    client_order_id, account_id, mode, exchange_order_id,
                                    plan_id, symbol, side, order_type, owner, role,
                                    reduce_only, position_side, status, price, amount, filled,
                                    created_at_ms, updated_at_ms, raw_error
                                ) VALUES (?, ?, ?, NULL, ?, ?, ?, 'MARKET', 'BOT', 'TP1', 1, ?,
                                          'IN_FLIGHT', NULL, ?, 0.0, ?, ?, '')
                                ON CONFLICT(account_id,mode,symbol,position_side,client_order_id)
                                DO UPDATE SET
                                    status = CASE
                                        WHEN orders.status IN ('CANCELLED','EXPIRED','REJECTED')
                                        THEN 'IN_FLIGHT'
                                        ELSE orders.status
                                    END,
                                    amount = excluded.amount,
                                    updated_at_ms = excluded.updated_at_ms;""",
                                (
                                    attempt,
                                    self.account_id,
                                    self.mode,
                                    plan,
                                    symbol,
                                    close_side.upper(),
                                    ps,
                                    half,
                                    now_tp1,
                                    now_tp1,
                                ),
                            )
                            conn.execute(
                                """UPDATE orders SET tp1_sent=1, updated_at_ms=?
                                   WHERE account_id=? AND mode=? AND symbol=?
                                     AND position_side=? AND client_order_id=? AND tp1_sent=0""",
                                (now_tp1, *args),
                            )
                        response = await self._gw.emergency_close_position(
                            symbol=symbol,
                            close_side=close_side,
                            amount=half,
                            client_order_id=attempt,
                        )
                        self._record_exit(
                            response, symbol, ps, plan, close_side, half, "TP1", attempt
                        )
                    elif remaining < initial:
                        if entry_status == "PARTIALLY_FILLED":
                            ok_c, new_qty, new_init, new_avg = (
                                await self._cancel_partial_entry_before_tp1(
                                    symbol=symbol,
                                    ps=ps,
                                    plan=plan,
                                    coid=coid,
                                    direction=direction,
                                    ex_id=(
                                        str(row["exchange_order_id"])
                                        if row["exchange_order_id"]
                                        else None
                                    ),
                                    prev_filled=float(initial),
                                    sl_price=float(row["sl_price"]),
                                    tp_price=float(row["tp_price"]),
                                )
                            )
                            if not ok_c:
                                continue
                            qty, initial = new_qty, new_init
                            remaining = Decimal(str(qty))
                            if new_avg is not None:
                                avg_entry = new_avg
                            if remaining >= initial:
                                continue
                        has_tp1_ex = self._writer.fetchone(
                            """SELECT 1 FROM orders
                               WHERE account_id=? AND mode=? AND symbol=? AND position_side=?
                                 AND plan_id=? AND owner='BOT' AND role='TP1'
                                 AND exchange_order_id IS NOT NULL AND exchange_order_id <> ''""",
                            (*args[:4], plan),
                        )
                        if has_tp1_ex is None and not await self._recover_tp1_fill(
                            symbol, ps, plan, sign, float(initial), qty
                        ):
                            continue
                        confirmed = self._writer.fetchone(
                            """SELECT 1 FROM orders o JOIN fills f USING
                            (account_id,mode,symbol,position_side,exchange_order_id)
                            WHERE o.account_id=?
                                AND o.mode=? AND o.symbol=? AND o.position_side=? AND o.plan_id=?
                            AND o.owner='BOT' AND o.role='TP1'""",
                            (*args[:4], plan),
                        )
                        if not confirmed:
                            continue
                        orig_sl = float(row["sl_price"])
                        tp1_price = float(row["tp1_price"])
                        policy = StrategyPolicy()
                        be_buffer = policy.fee_floor + 0.0012
                        be_stop = self._gw.format_be_price(
                            symbol,
                            avg_entry * (1 + sign * be_buffer),
                            direction=direction,
                        )
                        breakeven = bool(
                            mark
                            and sign * (mark - be_stop) > 0
                            and sign * (tp1_price - be_stop) > 0
                        )
                        target_sl = be_stop if breakeven else orig_sl
                        ok = await self.verify_or_repair_protection(
                            symbol=symbol,
                            direction=direction,
                            expected_qty=qty,
                            sl_price=target_sl,
                            tp_price=float(row["tp_price"]),
                            plan_id=plan,
                            entry_coid=coid,
                            fallback_sl_price=orig_sl if breakeven else None,
                        )
                        used_fallback = (symbol, plan) in self._used_fallback_sl
                        if ok and breakeven and not used_fallback:
                            self._writer.execute(
                                """UPDATE orders SET tp1_sent=2,sl_price=?,protection_pending=0
                                WHERE account_id=? AND mode=?
                                    AND symbol=? AND position_side=? AND client_order_id=?""",
                                (be_stop, *args),
                            )
                            if self.cancel_unfilled_grid_on_be:
                                await self.cancel_unfilled_grid_legs(plan, held_symbol=symbol)
                        else:
                            self._writer.execute(
                                """UPDATE orders SET tp1_sent=1,sl_price=?,protection_pending=?
                                WHERE account_id=? AND mode=?
                                    AND symbol=? AND position_side=? AND client_order_id=?""",
                                (orig_sl, 0 if ok else 1, *args),
                            )

    async def process_recovery_be(self, broken_plan_ids: Set[str]) -> int:
        """Arm BE exit on retest (TP when underwater, SL when past BE) after VA break or chop."""
        if not broken_plan_ids:
            return 0
        rows = self._writer.fetchall(
            """SELECT o.*, p.amount AS live_qty, p.mark_price FROM orders o
            JOIN positions p USING(account_id, mode, symbol, position_side)
            WHERE o.account_id=? AND o.mode=? AND o.owner='BOT' AND o.role='ENTRY'
              AND p.amount > 0 AND o.tp1_sent < 2 AND o.recovery_be_sent < 2
              AND o.protection_pending = 0 AND o.avg_price > 0""",
            (self.account_id, self.mode),
        )
        rows = [r for r in rows if str(r["plan_id"] or "") in broken_plan_ids]
        actions = 0
        policy = StrategyPolicy()
        for row in rows:
            symbol, ps, plan, coid = (
                str(row["symbol"]),
                str(row["position_side"]),
                str(row["plan_id"]),
                str(row["client_order_id"]),
            )
            direction: Literal["LONG", "SHORT"] = "LONG" if row["side"] == "BUY" else "SHORT"
            sign = 1 if direction == "LONG" else -1
            async with self.symbol_lock(symbol):
                await self.sync_recent_fills(symbol)
                if symbol in self.fill_gaps:
                    continue
                pos = next(
                    (
                        item
                        for item in await self._gw.fetch_positions([symbol])
                        if item.get("symbol") == symbol
                        and position_direction_and_side(item, hedged=self._gw.hedged)
                        == (direction, ps, parse_positive_float(item.get("contracts")) or 0.0)
                    ),
                    None,
                )
                if pos is None:
                    continue
                _, side_parsed, qty = position_direction_and_side(pos, hedged=self._gw.hedged)
                if side_parsed != ps or not qty:
                    continue
                _, meta = self._prove_position_ownership(
                    symbol=symbol, position_side=ps, direction=direction, contracts=qty
                )
                if meta is None or meta[3] != coid:
                    continue
                mark = parse_positive_float(pos.get("markPrice"))
                if mark is None:
                    continue
                avg_entry = float(row["avg_price"])
                orig_sl = float(row["sl_price"])
                orig_tp = float(row["tp_price"])
                recovery_sent = int(row["recovery_be_sent"])
                be_raw = avg_entry * (1.0 + sign * policy.round_trip_cost_rate)
                now_ms = int(time.time() * 1000)
                be_stop = self._gw.format_be_price(symbol, be_raw, direction=direction)
                if sign * (mark - be_stop) > 0:
                    target_tp = orig_tp
                    if sign * (orig_tp - mark) <= 0:
                        risk_dist = max(abs(avg_entry - orig_sl), avg_entry * 0.005)
                        target_tp = self._gw.format_price(symbol, mark + sign * 3.0 * risk_dist)
                    ok = await self.verify_or_repair_protection(
                        symbol=symbol,
                        direction=direction,
                        expected_qty=qty,
                        sl_price=be_stop,
                        tp_price=target_tp,
                        plan_id=plan,
                        entry_coid=coid,
                        fallback_sl_price=orig_sl,
                    )
                    if ok and (symbol, plan) not in self._used_fallback_sl:
                        self._writer.execute(
                            """UPDATE orders SET recovery_be_sent=2, sl_price=?, tp_price=?,
                                                 updated_at_ms=?
                            WHERE account_id=? AND mode=? AND symbol=? AND position_side=?
                              AND client_order_id=?""",
                            (
                                be_stop,
                                target_tp,
                                now_ms,
                                self.account_id,
                                self.mode,
                                symbol,
                                ps,
                                coid,
                            ),
                        )
                        record_oms_event(
                            self._writer,
                            account_id=self.account_id,
                            mode=self.mode,
                            severity="INFO",
                            event_type="RECOVERY_BE_ON_RETEST",
                            symbol=symbol,
                            message=f"{plan} promoted SL to BE={be_stop} (mark={mark})",
                            now_ms=now_ms,
                        )
                        actions += 1
                    continue
                if recovery_sent >= 1 or mark == be_stop:
                    continue
                be_tp = be_stop
                ok = await self.verify_or_repair_protection(
                    symbol=symbol,
                    direction=direction,
                    expected_qty=qty,
                    sl_price=orig_sl,
                    tp_price=be_tp,
                    plan_id=plan,
                    entry_coid=coid,
                )
                if ok:
                    self._writer.execute(
                        """UPDATE orders SET recovery_be_sent=1, tp_price=?, updated_at_ms=?
                        WHERE account_id=? AND mode=? AND symbol=? AND position_side=?
                          AND client_order_id=?""",
                        (be_tp, now_ms, self.account_id, self.mode, symbol, ps, coid),
                    )
                    record_oms_event(
                        self._writer,
                        account_id=self.account_id,
                        mode=self.mode,
                        severity="INFO",
                        event_type="RECOVERY_BE_ON_RETEST",
                        symbol=symbol,
                        message=f"{plan} armed BE TP={be_tp} keeping SL={orig_sl} (mark={mark})",
                        now_ms=now_ms,
                    )
                    actions += 1
        return actions

    async def _cancel_entry_row_locked(
        self,
        *,
        sym: str,
        ps: str,
        coid: str,
        event_type: str,
        log_reason: str,
    ) -> bool:
        """Fill-safe cancel of an unfilled WORKING/SUBMITTED BOT ENTRY under symbol_lock."""
        cur = self._writer.fetchone(
            """SELECT status, filled, exchange_order_id, sl_price, tp_price, side, plan_id
               FROM orders
               WHERE account_id=? AND mode=? AND symbol=? AND position_side=?
                 AND client_order_id=?""",
            (self.account_id, self.mode, sym, ps, coid),
        )
        if cur is None:
            return False
        cur_filled = float(cur["filled"] or 0.0)
        cur_status = str(cur["status"] or "")
        if cur_filled > 0.0 or cur_status not in ("WORKING", "SUBMITTED"):
            return False
        ex_id = str(cur["exchange_order_id"] or "")
        if not ex_id:
            LOGGER.warning(
                "Skipping blind local cancel for %s (%s): missing exchange_order_id",
                coid,
                sym,
            )
            return False
        try:
            await self._gw.cancel_order(ex_id, sym)
        except ccxt.OrderNotFound:
            LOGGER.info("Order %s already absent on %s (%s)", ex_id, sym, event_type)
        except _EXCHANGE_ERRORS as exc:
            LOGGER.warning("Cancel order %s on %s failed (%s): %s", ex_id, sym, event_type, exc)
        now_ms = int(time.time() * 1000)
        try:
            final_ord = await self._gw.fetch_order(ex_id, sym)
            with self._writer.transaction() as conn:
                _, final_filled, _ = upsert_order_conn(
                    conn,
                    final_ord,
                    account_id=self.account_id,
                    mode=self.mode,
                    now_ms=now_ms,
                    hedged=self._gw.hedged,
                )
        except _RECONCILIATION_ERRORS as f_exc:
            self.reconciled = False
            LOGGER.warning(
                "Post-cancel fetch failed for %s (%s); keeping IN_FLIGHT: %s",
                coid,
                sym,
                f_exc,
            )
            update_order_status(
                self._writer,
                account_id=self.account_id,
                mode=self.mode,
                symbol=sym,
                position_side=ps,
                client_order_id=coid,
                status=OrderStatus.IN_FLIGHT,
                now_ms=now_ms,
                raw_error=f"cancel_fetch_uncertain: {f_exc}",
            )
            return False
        updated = self._writer.fetchone(
            """SELECT status, filled FROM orders
               WHERE account_id=? AND mode=? AND symbol=? AND position_side=?
                 AND client_order_id=?""",
            (self.account_id, self.mode, sym, ps, coid),
        )
        final_status = str(updated["status"]) if updated is not None else ""
        final_filled = float(updated["filled"] or 0.0) if updated is not None else final_filled
        sl_p = parse_positive_float(cur["sl_price"])
        tp_p = parse_positive_float(cur["tp_price"])
        if final_filled > 0.0:
            if sl_p is None or tp_p is None:
                self.reconciled = False
            else:
                direction: Literal["LONG", "SHORT"] = (
                    "LONG" if str(cur["side"] or "").upper() == "BUY" else "SHORT"
                )
                if not await self.verify_or_repair_protection(
                    symbol=sym,
                    direction=direction,
                    expected_qty=final_filled,
                    sl_price=sl_p,
                    tp_price=tp_p,
                    plan_id=str(cur["plan_id"] or coid),
                    entry_coid=coid,
                ):
                    self.reconciled = False
            return False
        if final_status not in (OrderStatus.CANCELLED.value, OrderStatus.EXPIRED.value):
            return False
        record_oms_event(
            self._writer,
            account_id=self.account_id,
            mode=self.mode,
            severity="INFO",
            event_type=event_type,
            symbol=sym,
            message=log_reason,
            now_ms=now_ms,
        )
        return True

    async def cancel_unfilled_grid_legs(
        self, base_plan_id: str, *, held_symbol: str | None = None
    ) -> int:
        """Cancel unfilled grid ENTRY legs belonging to `base_plan_id` when leg 1 moves to BE."""
        rows = self._writer.fetchall(
            """SELECT client_order_id, symbol, position_side, plan_id
               FROM orders
               WHERE account_id=? AND mode=? AND owner='BOT' AND role='ENTRY'
                 AND filled = 0 AND status IN ('WORKING', 'SUBMITTED')""",
            (self.account_id, self.mode),
        )
        prefix = f"{base_plan_id}:leg"
        cancelled = 0
        for row in rows:
            pid = str(row["plan_id"] or "")
            if not pid.startswith(prefix):
                continue
            sym = str(row["symbol"])
            ps = str(row["position_side"])
            coid = str(row["client_order_id"])
            reason = f"Cancelled unfilled grid leg {pid} ({coid}) on BE transition"
            if held_symbol is not None and sym == held_symbol:
                ok = await self._cancel_entry_row_locked(
                    sym=sym, ps=ps, coid=coid, event_type="GRID_BE_CANCEL", log_reason=reason
                )
            else:
                async with self.symbol_lock(sym):
                    ok = await self._cancel_entry_row_locked(
                        sym=sym, ps=ps, coid=coid, event_type="GRID_BE_CANCEL", log_reason=reason
                    )
            if ok:
                cancelled += 1
        return cancelled

    async def cancel_weekend_cme_orders(self, *, cme_schedule: Mapping[str, Any]) -> int:
        """Cancel unfilled BTC/ETH BOT ENTRY orders ahead of 5-day CME Sunday open (R-19)."""
        if not bool(cme_schedule.get("cancel_weekend_orders")):
            return 0
        rows = self._writer.fetchall(
            """SELECT client_order_id, symbol, position_side, plan_id
               FROM orders
               WHERE account_id=? AND mode=? AND owner='BOT' AND role='ENTRY'
                 AND symbol IN ('BTC/USDT:USDT', 'ETH/USDT:USDT')
                 AND filled = 0 AND status IN ('WORKING', 'SUBMITTED')""",
            (self.account_id, self.mode),
        )
        cancelled = 0
        epoch_start = self.reconcile_epoch
        for row in rows:
            if self.auth_locked or self.reconcile_epoch != epoch_start:
                break
            sym = str(row["symbol"])
            ps = str(row["position_side"])
            coid = str(row["client_order_id"])
            reason = f"Cancelled weekend entry {row['plan_id']} ahead of 5-day CME open"
            async with self.symbol_lock(sym):
                if await self._cancel_entry_row_locked(
                    sym=sym, ps=ps, coid=coid, event_type="CME_WEEKEND_CANCEL", log_reason=reason
                ):
                    cancelled += 1
        return cancelled
