"""pt-executor service: sole writer to execution.db, mode=ro on market.db.

Design invariants:
- Separate high-priority protection & TTL loop vs paginated plan-poll loop.
- Immediate entry block on WS error until full reconciliation completes.
- Re-checks expires_at_ms, kill_switch, auth_locked, and atomic risk reservation
  strictly inside per-symbol lock right before network send.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Callable
from dataclasses import replace

from pt_platform.config import PlatformConfig
from pt_platform.core.types import Direction, EntryMode, Timeframe, TradePlan
from pt_platform.execution.bingx_gateway import BingXGateway
from pt_platform.execution.oms import OrderManagementSystem
from pt_platform.execution.risk import BingXQuote, evaluate_pre_trade_risk
from pt_platform.storage.db import DBWriter, ReadOnlyPool
from pt_platform.storage.execution_store import (
    ensure_execution_schema,
    update_consumed_plan,
    write_executor_heartbeat,
)

LOGGER = logging.getLogger("pt_platform.execution.service")

_MAX_BALANCE_AGE_MS = 120_000


class ExecutorService:
    """Autonomous OMS runner reading TradePlans from market.db (mode=ro)."""

    def __init__(
        self,
        config: PlatformConfig,
        *,
        on_p0_alert: Callable[[str], None] | None = None,
    ) -> None:
        self._cfg = config
        self._writer = DBWriter(config.dbs.execution_db)
        ensure_execution_schema(self._writer)
        self._market_pool = ReadOnlyPool(config.dbs.market_db, pool_size=2)
        self._gw = BingXGateway(config.execution)
        self._oms = OrderManagementSystem(
            writer=self._writer,
            gateway=self._gw,
            on_p0_alert=on_p0_alert,
            enable_tp1_breakeven=config.execution.enable_tp1_breakeven,
        )
        self._stop_evt = asyncio.Event()
        self._reconcile_lock = asyncio.Lock()
        self._last_market_dv = -1
        self._free_balance_usdt = 0.0
        self._balance_updated_ms = 0
        self._ws_orders_ok = False
        self._ws_positions_ok = False
        self._critical_task_failed = False
        self._last_error = ""

    def request_stop(self) -> None:
        self._stop_evt.set()

    def _recover_interrupted_claims(self) -> None:
        with self._writer.transaction() as conn:
            conn.execute(
                """
                DELETE FROM consumed_plans
                WHERE account_id=? AND mode=? AND status = 'CLAIMED'
                  AND plan_id NOT IN (
                      SELECT DISTINCT plan_id FROM orders WHERE plan_id IS NOT NULL
                          AND account_id=? AND mode=?
                  );
                """,
                (self._gw.account_id, self._gw.mode_label) * 2,
            )

    def _write_heartbeat(self) -> None:
        now_ms = int(time.time() * 1000)
        can_enter, block_reason = self._can_accept_new_entries(now_ms)
        write_executor_heartbeat(
            self._writer,
            updated_at_ms=now_ms,
            mode=self._gw.mode_label,
            reconciled=self._oms.reconciled,
            last_reconcile_ms=self._oms.last_reconcile_ms,
            ws_orders_ok=self._ws_orders_ok,
            ws_positions_ok=self._ws_positions_ok,
            position_mode_synced=self._gw.position_mode_synced,
            free_balance_usdt=self._free_balance_usdt,
            last_error=self._last_error,
            account_id=self._gw.account_id,
            auth_locked=self._oms.auth_locked,
            balance_updated_ms=self._balance_updated_ms,
            entry_allowed=can_enter,
            block_reason="" if can_enter else block_reason,
        )

    async def _refresh_balance(self) -> None:
        self._free_balance_usdt = await self._gw.fetch_free_balance_usdt()
        self._balance_updated_ms = int(time.time() * 1000)

    async def _reconcile_after_disconnect(self, reason: str) -> None:
        self._oms.reconciled = False
        async with self._reconcile_lock:
            self._last_error = reason
            self._write_heartbeat()
            try:
                ok = await self._oms.startup_reconciliation()
                await self._refresh_balance()
                self._last_error = "" if ok else "protection_unverified"
            except Exception as exc:
                self._last_error = f"reconcile: {exc}"
                LOGGER.warning("Post-disconnect reconciliation failed: %s", exc)
            finally:
                self._write_heartbeat()

    async def run(self, *, duration_s: float | None = None) -> None:
        tasks: list[asyncio.Task[None]] = []
        try:
            self._recover_interrupted_claims()
            await self._gw.start()
            await self._oms.startup_reconciliation()
            await self._refresh_balance()
            self._write_heartbeat()
            LOGGER.info(
                "BingX %s ready | hedged=%s | reconciled=%s | free=%.2f",
                self._gw.mode_label,
                self._gw.hedged,
                self._oms.reconciled,
                self._free_balance_usdt,
            )

            tasks = [
                asyncio.create_task(self._watch_orders_loop(), name="watch-orders"),
                asyncio.create_task(self._watch_positions_loop(), name="watch-positions"),
                asyncio.create_task(self._watch_balance_loop(), name="watch-balance"),
                asyncio.create_task(self._protection_and_ttl_loop(), name="protection-ttl"),
                asyncio.create_task(self._plan_poll_loop(), name="plan-poll"),
                asyncio.create_task(self._heartbeat_loop(), name="heartbeat"),
            ]
            if duration_s is not None and duration_s > 0:
                tasks.append(asyncio.create_task(self._stop_after(duration_s), name="stop-timer"))

            stop_task = asyncio.create_task(self._stop_evt.wait(), name="stop-wait")
            try:
                active = set(tasks)
                while not stop_task.done():
                    if not active:
                        break
                    done, _ = await asyncio.wait(
                        [*active, stop_task],
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    active.difference_update(done)
                    for t in done:
                        if t is stop_task or t.get_name() == "stop-timer":
                            continue
                        exc = t.exception() if not t.cancelled() else None
                        self._critical_task_failed = True
                        self._last_error = f"task_{t.get_name()}: {exc or 'exited'}"
                        LOGGER.error(
                            "Critical executor task %s stopped (new entries blocked): %s",
                            t.get_name(),
                            exc or "unexpected exit",
                        )
                        self._write_heartbeat()
            finally:
                stop_task.cancel()
                await asyncio.gather(stop_task, return_exceptions=True)
        finally:
            self._stop_evt.set()
            for t in tasks:
                t.cancel()
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)
            await self._gw.close()
            self._market_pool.close()
            self._writer.close()
            LOGGER.info("ExecutorService stopped cleanly")

    async def _stop_after(self, duration_s: float) -> None:
        await asyncio.sleep(duration_s)
        self._stop_evt.set()

    async def _heartbeat_loop(self) -> None:
        while not self._stop_evt.is_set():
            self._write_heartbeat()
            await asyncio.sleep(5.0)

    async def _protection_and_ttl_loop(self) -> None:
        """Dedicated high-priority loop for SL/TP verification, TTL expiry, and fill sync."""
        last_fill_sync = time.monotonic()
        while not self._stop_evt.is_set():
            try:
                async with self._reconcile_lock:
                    if not await self._oms.process_protection_pending():
                        self._oms.reconciled = False
                    await self._oms.poll_and_expire_orders()
                    if self._cfg.execution.enable_tp1_breakeven:
                        await self._oms.process_tp1()
                    if not self._oms.reconciled and not self._oms.auth_locked:
                        await self._oms.startup_reconciliation()
                    if int(time.time() * 1000) - self._balance_updated_ms > 60_000:
                        await self._refresh_balance()
                    if time.monotonic() - last_fill_sync >= 30.0:
                        await self._oms.sync_recent_fills()
                        last_fill_sync = time.monotonic()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._last_error = f"prot_ttl: {exc}"
                LOGGER.warning("Protection/TTL loop error: %s", exc)
            await asyncio.sleep(3.0)

    async def _watch_orders_loop(self) -> None:
        while not self._stop_evt.is_set():
            try:
                orders = await self._gw.watch_orders()
                async with self._reconcile_lock:
                    self._ws_orders_ok = True
                    if orders:
                        triggers = self._oms.handle_ws_orders(orders)
                        for sym, direction, filled_qty, sl_p, tp_p, plan_id, coid in triggers:
                            async with self._oms.symbol_lock(sym):
                                await self._oms.verify_or_repair_protection(
                                    symbol=sym,
                                    direction=direction,
                                    expected_qty=filled_qty,
                                    sl_price=sl_p,
                                    tp_price=tp_p,
                                    plan_id=plan_id,
                                    entry_coid=coid,
                                )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                # P0.8: Immediately block entries on WS disconnect before sleeping
                self._ws_orders_ok = False
                self._oms.reconciled = False
                LOGGER.warning("watch_orders disconnected (entries blocked): %s", exc)
                await asyncio.sleep(2.0)
                if not self._stop_evt.is_set():
                    await self._reconcile_after_disconnect(f"watch_orders: {exc}")

    async def _watch_positions_loop(self) -> None:
        while not self._stop_evt.is_set():
            try:
                positions = await self._gw.watch_positions()
                async with self._reconcile_lock:
                    self._ws_positions_ok = True
                    if positions:
                        closed_syms = self._oms.handle_ws_positions(positions)
                        for c_sym in closed_syms:
                            await self._oms.sync_recent_fills(c_sym)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._ws_positions_ok = False
                self._oms.reconciled = False
                LOGGER.warning("watch_positions disconnected (entries blocked): %s", exc)
                await asyncio.sleep(2.0)
                if not self._stop_evt.is_set():
                    await self._reconcile_after_disconnect(f"watch_positions: {exc}")

    async def _watch_balance_loop(self) -> None:
        while not self._stop_evt.is_set():
            try:
                bal = await self._gw.watch_balance()
                for code in ("VST", "USDT"):
                    entry = bal.get(code)
                    if isinstance(entry, dict) and entry.get("free") is not None:
                        self._free_balance_usdt = float(entry["free"])
                        self._balance_updated_ms = int(time.time() * 1000)
                        break
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                LOGGER.debug("watch_balance retry: %s", exc)
                await asyncio.sleep(5.0)
                if not self._stop_evt.is_set():
                    try:
                        await self._refresh_balance()
                    except Exception as bal_exc:
                        LOGGER.debug("Balance fallback refresh failed: %s", bal_exc)

    async def _plan_poll_loop(self) -> None:
        while not self._stop_evt.is_set():
            try:
                dv = self._market_pool.data_version()
                if dv != self._last_market_dv:
                    self._last_market_dv = dv
                    await self._consume_new_trade_plans()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._last_error = f"plan_poll: {exc}"
                LOGGER.warning("Plan poll error: %s", exc)
            await asyncio.sleep(self._cfg.execution.plan_poll_interval_s)

    def _can_accept_new_entries(self, now_ms: int) -> tuple[bool, str]:
        if self._cfg.execution.kill_switch:
            return False, "KILL_SWITCH"
        if self._critical_task_failed:
            return False, "CRITICAL_TASK_FAILED"
        if self._oms.auth_locked:
            return False, "AUTH_LOCKED"
        if not self._gw.position_mode_synced:
            return False, "POS_MODE_UNSYNCED"
        if self._oms.fill_gaps:
            return False, "FILL_HISTORY_GAP"
        if not self._oms.reconciled:
            return False, "NOT_RECONCILED"
        if (now_ms - self._balance_updated_ms) > _MAX_BALANCE_AGE_MS:
            return False, "STALE_BALANCE"
        return True, "OK"

    async def _consume_new_trade_plans(self) -> None:
        """Paginate ALL active trade_plans by (created_at_ms, plan_id) to prevent starvation."""
        now_ms = int(time.time() * 1000)
        can_enter, gate_reason = self._can_accept_new_entries(now_ms)
        if not can_enter:
            LOGGER.debug("Skipping plan poll: %s", gate_reason)
            return

        cursor_ts = 0
        cursor_id = ""
        page_size = 50
        while not self._stop_evt.is_set():
            rows = self._market_pool.fetchall(
                """
                SELECT plan_id, symbol, tf, strategy, strategy_bar_ts, direction, entry_mode,
                       entry_price, sl_price, tp_price, created_at_ms, expires_at_ms,
                       risk_scale, reason, meta_json
                FROM trade_plans
                WHERE expires_at_ms > ?
                  AND (created_at_ms > ? OR (created_at_ms = ? AND plan_id > ?))
                ORDER BY created_at_ms ASC, plan_id ASC
                LIMIT ?;
                """,
                (now_ms, cursor_ts, cursor_ts, cursor_id, page_size),
            )
            if not rows:
                break
            for r in rows:
                cursor_ts = int(r["created_at_ms"])
                cursor_id = str(r["plan_id"])
                async with self._reconcile_lock:
                    if not self._can_accept_new_entries(int(time.time() * 1000))[0]:
                        return
                    await self._process_single_plan(r)
            if len(rows) < page_size:
                break

    async def _process_single_plan(self, r: object) -> None:
        row: dict[str, object] = dict(r)  # type: ignore[call-overload]
        plan_id = str(row["plan_id"])
        now_ms = int(time.time() * 1000)
        if not self._writer.try_consume_plan(
            plan_id=plan_id,
            status="CLAIMED",
            ts_ms=now_ms,
            account_id=self._gw.account_id,
            mode=self._gw.mode_label,
        ):
            return

        sym = str(row["symbol"])
        tf_val: Timeframe = str(row["tf"])  # type: ignore[assignment]
        dir_val: Direction = "LONG" if str(row["direction"]) == "LONG" else "SHORT"
        em_raw = str(row["entry_mode"])
        entry_mode: EntryMode = (
            "POST_ONLY" if em_raw == "POST_ONLY" else ("MARKET" if em_raw == "MARKET" else "LIMIT")
        )
        plan = TradePlan(
            plan_id=plan_id,
            symbol=sym,
            tf=tf_val,
            strategy=str(row["strategy"]),
            strategy_bar_ts=int(row["strategy_bar_ts"]),  # type: ignore[arg-type]
            direction=dir_val,
            entry_mode=entry_mode,
            entry_price=float(row["entry_price"]),  # type: ignore[arg-type]
            sl_price=float(row["sl_price"]),  # type: ignore[arg-type]
            tp_price=float(row["tp_price"]),  # type: ignore[arg-type]
            created_at_ms=int(row["created_at_ms"]),  # type: ignore[arg-type]
            expires_at_ms=int(row["expires_at_ms"]),  # type: ignore[arg-type]
            risk_scale=float(row["risk_scale"]),  # type: ignore[arg-type]
            reason=str(row["reason"]),
            meta_json=str(row["meta_json"]),
        )

        try:
            if not self._gw.has_market(sym):
                update_consumed_plan(
                    self._writer,
                    plan_id=plan_id,
                    status="REJECTED",
                    reason="NO_BINGX_MARKET",
                    ts_ms=now_ms,
                    account_id=self._gw.account_id,
                    mode=self._gw.mode_label,
                )
                return

            plan = replace(
                plan,
                entry_price=self._gw.format_price(sym, plan.entry_price),
                sl_price=self._gw.format_price(sym, plan.sl_price),
                tp_price=self._gw.format_price(sym, plan.tp_price),
            )
            rejection = ""

            async def _locked_recheck() -> tuple[float, str]:
                nonlocal rejection
                min_qty, step_size, _, min_notional = self._gw.market_rules(sym)
                bid, ask, mark, ts, mark_ts = await self._gw.fetch_quote(sym)
                now = int(time.time() * 1000)
                allowed, reason = self._can_accept_new_entries(now)
                if not allowed or plan.expires_at_ms <= now:
                    rejection = reason if not allowed else "EXPIRED_BEFORE_SEND"
                    return 0.0, rejection
                known, slots, exposure, conflict = self._oms.compute_reserved_risk(
                    symbol=sym,
                    target_pos_side=dir_val if self._gw.hedged else "BOTH",
                    quote_mark=mark,
                )
                if not known:
                    rejection = "UNKNOWN_OPEN_EXPOSURE"
                    return 0.0, rejection
                decision = evaluate_pre_trade_risk(
                    plan=plan,
                    quote=BingXQuote(bid, ask, mark, ts, mark_ts),
                    free_balance_usdt=self._free_balance_usdt,
                    open_positions_count=slots,
                    open_exposure_usdt=exposure,
                    has_symbol_position=conflict,
                    min_qty=min_qty,
                    min_notional=min_notional,
                    cfg=self._cfg.execution,
                    now_ms=now,
                    step_size=step_size,
                    tradable_on_bingx=self._gw.has_market(sym),
                )
                if not decision.approved:
                    rejection = decision.reason
                    return 0.0, rejection
                amount = self._gw.format_amount(sym, decision.amount)
                if (
                    amount > decision.amount
                    or amount < min_qty
                    or amount * decision.notional_usdt / decision.amount < max(5, min_notional)
                ):
                    rejection = "INVALID_ROUNDED_AMOUNT"
                    return 0.0, rejection
                return amount, "OK"

            status = await self._oms.execute_plan(plan=plan, recheck_before_send=_locked_recheck)
            update_consumed_plan(
                self._writer,
                plan_id=plan_id,
                status=status.value,
                reason=rejection,
                ts_ms=int(time.time() * 1000),
                account_id=self._gw.account_id,
                mode=self._gw.mode_label,
            )
            LOGGER.info("Plan %s (%s %s) -> %s", plan_id[:10], sym, dir_val, status.value)
        except Exception as exc:
            update_consumed_plan(
                self._writer,
                plan_id=plan_id,
                status="ERROR",
                reason=str(exc)[:200],
                ts_ms=int(time.time() * 1000),
                account_id=self._gw.account_id,
                mode=self._gw.mode_label,
            )
            LOGGER.warning("Plan %s (%s) processing error: %s", plan_id[:10], sym, exc)
