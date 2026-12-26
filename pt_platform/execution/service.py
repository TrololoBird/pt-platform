"""pt-executor service: sole writer to execution.db, mode=ro on market.db.

Design invariants:
- Separate high-priority protection & TTL loop vs paginated plan-poll loop.
- Immediate entry block on WS error until full reconciliation completes.
- Re-checks expires_at_ms, kill_switch, auth_locked, and atomic risk reservation
  strictly inside per-symbol lock right before network send.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import math
import sqlite3
import time
from collections.abc import Callable
from dataclasses import replace
from typing import cast

import ccxt

from pt_platform.config import PlatformConfig
from pt_platform.core.types import OrderStatus, TradePlan, cme_market_schedule
from pt_platform.execution.bingx_gateway import BingXGateway
from pt_platform.execution.entry_policy import intraday_slot_blocked, profile_rejection
from pt_platform.execution.grid_planner import (
    compute_safe_add_qty,
    evaluate_hedge_or_pyramid_admission,
)
from pt_platform.execution.oms import OrderManagementSystem
from pt_platform.execution.position_sampling import sample_open_positions
from pt_platform.execution.risk import BingXQuote
from pt_platform.execution.sizing import size_entry
from pt_platform.storage.db import DBWriter, ReadOnlyPool
from pt_platform.storage.execution_store import (
    ensure_execution_schema,
    parse_positive_float,
    update_consumed_plan,
    write_executor_heartbeat,
)
from pt_platform.storage.recovery import recovery_trigger
from pt_platform.strategies.common import StrategyPolicy, round_tick

LOGGER = logging.getLogger("pt_platform.execution.service")

_SERVICE_ERRORS = (
    ccxt.BaseError, OSError, RuntimeError, sqlite3.Error, ValueError, TypeError,
    ArithmeticError, KeyError,
)
_MAX_BALANCE_AGE_MS = 120_000
_TRANSIENT_REJECTIONS = frozenset({
    "INTRADAY_SLOT_OCCUPIED", "SYMBOL_POSITION_ALREADY_OPEN", "MAX_OPEN_POSITIONS_REACHED",
    "UNKNOWN_OPEN_EXPOSURE", "MAX_EXPOSURE_EXCEEDED", "MAX_CONCURRENT_RISK_EXCEEDED",
    "INSUFFICIENT_FREE_MARGIN", "ZERO_FREE_BALANCE", "STALE_BALANCE",
    "STALE_MARKET_DATA", "STALE_BINGX_QUOTE", "STALE_BINGX_MARK_QUOTE",
    "MISSING_BINGX_MARK_TIMESTAMP", "INVALID_BINGX_QUOTE", "BINGX_QUOTE_CLOCK_SKEW",
    "NOT_RECONCILED", "FILL_HISTORY_GAP", "POS_MODE_UNSYNCED", "AUTH_LOCKED",
    "CRITICAL_TASK_FAILED", "WS_ORDERS_NOT_READY", "WS_POSITIONS_NOT_READY",
    "ADMISSION_EPOCH_CHANGED", "NETWORK_ERROR", "KILL_SWITCH", "KILL_SWITCH_ACTIVE",
    "COLLECTOR_STALE", "EXCHANGE_TRANSIENT",
})
_TF_PRIORITY = {"1d": 0, "4h": 1, "1h": 2}
_TRANSIENT_EXCHANGE_ERRORS = (
    ccxt.NetworkError,
    ccxt.ExchangeNotAvailable,
    ccxt.RequestTimeout,
    ccxt.RateLimitExceeded,
    ccxt.DDoSProtection,
    ccxt.OperationFailed,
    OSError,
)


def _is_ws_account_update(payload: object) -> bool:
    return isinstance(payload, dict) and isinstance(
        cast(dict[str, object], payload).get("info"), list
    )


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
        market_pool: ReadOnlyPool | None = None
        try:
            ensure_execution_schema(self._writer)
            market_pool = ReadOnlyPool(config.dbs.market_db, pool_size=2)
            self._gw = BingXGateway(config.execution)
        except BaseException:
            if market_pool is not None:
                market_pool.close()
            self._writer.close()
            raise
        self._market_pool: ReadOnlyPool = market_pool
        self._oms = OrderManagementSystem(
            writer=self._writer,
            gateway=self._gw,
            on_p0_alert=on_p0_alert,
            on_reconcile_invalidated=self._on_oms_reconcile_invalidated,
            enable_tp1_breakeven=config.execution.enable_tp1_breakeven,
            single_intraday_slot=config.execution.single_intraday_slot,
            leverage=config.execution.leverage,
            cancel_unfilled_grid_on_be=config.execution.cancel_unfilled_grid_on_be,
            enable_multi_order_grid=config.execution.enable_multi_order_grid,
            grid_weighting_mode=config.execution.grid_weighting_mode,
            stop_slippage_bps=config.execution.stop_slippage_bps,
            max_exposure_usdt=config.execution.max_exposure_usdt,
        )
        self._gw.set_ws_state_callback(self._on_ws_transport_event)
        self._stop_evt = asyncio.Event()
        self._reconcile_run_lock = asyncio.Lock()
        self._admission_epoch = 0
        self._startup_ms = int(time.time() * 1000)
        self._last_market_dv = -1
        self._retry_at: dict[str, float] = {}
        self._free_balance_usdt = 0.0
        self._balance_updated_ms = 0
        self._ws_orders_ok = False
        self._ws_positions_ok = False
        self._critical_task_failed = False
        self._last_error = ""

    def _on_oms_reconcile_invalidated(self) -> None:
        self._admission_epoch += 1

    def _admission_snapshot_epoch(self) -> tuple[int, int]:
        return (self._admission_epoch, self._oms.reconcile_epoch)

    def _invalidate_admission(
        self,
        *,
        orders_ok: bool | None = None,
        positions_ok: bool | None = None,
        reason: str = "",
    ) -> None:
        if orders_ok is not None:
            self._ws_orders_ok = orders_ok
        if positions_ok is not None:
            self._ws_positions_ok = positions_ok
        self._admission_epoch += 1
        self._oms.reconciled = False
        if reason:
            self._last_error = reason

    def _on_ws_transport_event(self, event: str) -> None:
        if event == "connected":
            self._sync_ws_readiness()
        elif event in ("closed", "error"):
            self._invalidate_admission(
                orders_ok=False, positions_ok=False, reason=f"ws_{event}"
            )

    def _sync_ws_readiness(self) -> None:
        if self._gw.private_ws_client_unhealthy():
            if self._ws_orders_ok or self._ws_positions_ok or self._oms.reconciled:
                self._invalidate_admission(
                    orders_ok=False, positions_ok=False, reason="ws_client_unhealthy"
                )
            return
        if self._gw.private_ws_feed_ready("orders"):
            self._ws_orders_ok = True
        if self._gw.private_ws_feed_ready("positions"):
            self._ws_positions_ok = True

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
        self._invalidate_admission(reason=reason)
        async with self._reconcile_run_lock:
            adm_before, rec_before = self._admission_snapshot_epoch()
            self._last_error = reason
            await asyncio.to_thread(self._write_heartbeat)
            try:
                ok = await self._oms.startup_reconciliation(
                    expected_epoch=rec_before, commit_reconciled=False
                )
                if ok:
                    await self._refresh_balance()
                if not ok:
                    self._oms.reconciled = False
                    self._last_error = (
                        "auth_locked"
                        if self._oms.auth_locked
                        else "protection_unverified"
                    )
                elif self._admission_snapshot_epoch() != (
                    adm_before,
                    rec_before,
                ) or not self._oms.commit_reconciled(expected_epoch=rec_before):
                    self._oms.reconciled = False
                    self._last_error = (
                        "auth_locked"
                        if self._oms.auth_locked
                        else "reconcile_superseded_by_disconnect"
                    )
                else:
                    self._last_error = ""
            except _SERVICE_ERRORS as exc:
                self._oms.reconciled = False
                self._last_error = f"reconcile: {exc}"
                LOGGER.warning("Post-disconnect reconciliation failed: %s", exc)
            finally:
                await asyncio.to_thread(self._write_heartbeat)

    async def run(self, *, duration_s: float | None = None) -> None:
        tasks: list[asyncio.Task[None]] = []
        try:
            await asyncio.to_thread(self._recover_interrupted_claims)
            await self._gw.start()
            await self._oms.startup_reconciliation()
            await self._refresh_balance()
            await asyncio.to_thread(self._write_heartbeat)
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
                asyncio.create_task(
                    sample_open_positions(self._writer, self._gw, self._oms, self._stop_evt),
                    name="position-marks",
                ),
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
                        if self._stop_evt.is_set() and exc is None:
                            continue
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
            try:
                await self._gw.close()
            finally:
                self._market_pool.close()
                self._writer.close()
            LOGGER.info("ExecutorService stopped cleanly")

    async def _stop_after(self, duration_s: float) -> None:
        await asyncio.sleep(duration_s)
        self._stop_evt.set()

    async def _heartbeat_loop(self) -> None:
        while not self._stop_evt.is_set():
            await asyncio.to_thread(self._write_heartbeat)
            await asyncio.sleep(5.0)

    def _collector_stale(self, now_ms: int) -> bool:
        max_stale_ms = self._cfg.execution.max_collector_stale_s * 1000.0
        if not math.isfinite(max_stale_ms) or max_stale_ms <= 0.0:
            return False
        try:
            row = self._market_pool.fetchone(
                "SELECT updated_at_ms FROM collector_health ORDER BY updated_at_ms DESC LIMIT 1;"
            )
        except sqlite3.OperationalError as exc:
            if "no such table" in str(exc).lower():
                return False
            LOGGER.warning("Collector health check failed: %s", exc)
            return True
        if row is None or row["updated_at_ms"] is None:
            return False
        return (now_ms - int(row["updated_at_ms"])) > max_stale_ms

    def _cancelled_entry_plans(self) -> frozenset[str]:
        rows = self._writer.fetchall(
            """SELECT DISTINCT plan_id FROM orders WHERE account_id=? AND mode=?
               AND owner='BOT' AND role='ENTRY' AND plan_id IS NOT NULL
               AND status IN ('WORKING','PARTIALLY_FILLED','IN_FLIGHT','SUBMITTED')""",
            (self._gw.account_id, self._gw.mode_label),
        )
        if rows and self._collector_stale(int(time.time() * 1000)):
            LOGGER.warning(
                "Collector stale (>%.1fs): cancelling %d open BOT entry plan(s)",
                self._cfg.execution.max_collector_stale_s,
                len(rows),
            )
            return frozenset(str(row[0]) for row in rows)
        return frozenset(
            str(row[0])
            for row in rows
            if self._market_pool.fetchone(
                "SELECT 1 FROM signal_outcomes "
                "WHERE plan_id=? "
                "AND status IN ('CANCELLED_BEFORE_FILL','HIT_SL','HIT_TP','INCOMPLETE')",
                (str(row[0]).split(":leg", 1)[0],),
            )
        )

    def _recovery_be_plan_ids(self) -> frozenset[str]:
        """Detect open BOT positions whose structural zone broke without hitting SL."""
        open_rows = self._writer.fetchall(
            """SELECT o.plan_id, o.symbol, o.side, o.sl_price, o.recovery_be_sent,
                      MIN(f.ts_ms) AS filled_at_ms
               FROM orders o
               JOIN positions p USING(account_id, mode, symbol, position_side)
               JOIN fills f USING(account_id, mode, symbol, position_side)
               WHERE o.account_id=? AND o.mode=? AND o.owner='BOT' AND o.role='ENTRY'
                 AND p.amount > 0 AND o.tp1_sent < 2 AND o.recovery_be_sent < 2
                 AND f.amount > 0 AND f.ts_ms > 0 AND f.side=o.side
                 AND (
                     (o.exchange_order_id IS NOT NULL AND o.exchange_order_id <> ''
                      AND o.exchange_order_id = f.exchange_order_id)
                     OR ((f.exchange_order_id IS NULL OR o.exchange_order_id IS NULL)
                         AND o.client_order_id = f.client_order_id)
                 )
                 AND o.plan_id IS NOT NULL AND o.plan_id <> '' AND o.sl_price > 0
               GROUP BY o.symbol, o.position_side, o.client_order_id""",
            (self._oms.account_id, self._oms.mode),
        )
        now_ms = int(time.time() * 1000)
        broken: set[str] = set()
        for row in open_rows:
            pid = str(row["plan_id"])
            base_pid = pid.split(":leg", 1)[0]
            if row["recovery_be_sent"]:
                broken.add(pid)
                continue
            plan = self._market_pool.fetchone(
                "SELECT tf, meta_json FROM trade_plans WHERE plan_id=? AND symbol=?",
                (base_pid, row["symbol"]),
            )
            if plan is None:
                continue
            trigger = recovery_trigger(
                self._market_pool, symbol=str(row["symbol"]), tf=str(plan["tf"]),
                meta_json=str(plan["meta_json"]), filled_at_ms=int(row["filled_at_ms"]),
                as_of_ms=now_ms, is_long=row["side"] == "BUY", stop=float(row["sl_price"]),
            )
            if trigger is not None:
                broken.add(pid)
        return frozenset(broken)

    async def _protection_and_ttl_loop(self) -> None:
        """Dedicated high-priority loop for SL/TP verification, TTL expiry, and fill sync."""
        last_fill_sync = time.monotonic()
        while not self._stop_evt.is_set():
            try:
                if not await self._oms.process_protection_pending():
                    self._oms.reconciled = False
                try:
                    cancelled: frozenset[str] = await asyncio.to_thread(self._cancelled_entry_plans)
                except sqlite3.Error as exc:
                    LOGGER.warning("Signal outcome check failed, retaining TTL checks: %s", exc)
                    cancelled = frozenset()
                await self._oms.poll_and_expire_orders(cancelled)
                if self._cfg.execution.enable_tp1_breakeven:
                    await self._oms.process_tp1()
                try:
                    recovery_ids: frozenset[str] = await asyncio.to_thread(
                        self._recovery_be_plan_ids
                    )
                except sqlite3.Error as exc:
                    LOGGER.warning("Recovery BE zone check failed: %s", exc)
                    recovery_ids = frozenset()
                await self._oms.process_recovery_be(recovery_ids)
                if (
                    self._cfg.collector.cme_session_mode == "5-day"
                    and self._oms.reconciled
                    and not self._oms.auth_locked
                ):
                    sched = cme_market_schedule(
                        int(time.time() * 1000),
                        session_mode="5-day",
                        weekend_cancel_before_open_hours=(
                            self._cfg.execution.weekend_cancel_before_open_hours
                        ),
                    )
                    await self._oms.cancel_weekend_cme_orders(cme_schedule=sched)
                if (
                    not self._oms.reconciled
                    and not self._oms.auth_locked
                    and not self._reconcile_run_lock.locked()
                ):
                    async with self._reconcile_run_lock:
                        adm_before, rec_before = self._admission_snapshot_epoch()
                        ok = await self._oms.startup_reconciliation(
                            expected_epoch=rec_before, commit_reconciled=False
                        )
                        if ok:
                            await self._refresh_balance()
                        if (
                            not ok
                            or self._admission_snapshot_epoch() != (adm_before, rec_before)
                            or not self._oms.commit_reconciled(expected_epoch=rec_before)
                        ):
                            self._oms.reconciled = False
                            if self._admission_snapshot_epoch() != (adm_before, rec_before):
                                self._last_error = "reconcile_superseded_by_disconnect"
                        else:
                            self._last_error = ""
                if int(time.time() * 1000) - self._balance_updated_ms > 60_000:
                    await self._refresh_balance()
                if time.monotonic() - last_fill_sync >= 30.0:
                    await self._oms.sync_recent_fills()
                    last_fill_sync = time.monotonic()
            except asyncio.CancelledError:
                raise
            except _SERVICE_ERRORS as exc:
                self._last_error = f"prot_ttl: {exc}"
                LOGGER.warning("Protection/TTL loop error: %s", exc)
            if not self._stop_evt.is_set():
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(self._stop_evt.wait(), timeout=3.0)

    async def _watch_orders_loop(self) -> None:
        while not self._stop_evt.is_set():
            try:
                orders = await self._gw.watch_orders()
                self._ws_orders_ok = True
                if orders:
                    triggers = self._oms.handle_ws_orders(orders)
                    for sym, direction, filled_qty, sl_p, tp_p, plan_id, coid in triggers:
                        async with self._oms.symbol_lock(sym):
                            if not await self._oms.verify_or_repair_protection(
                                symbol=sym,
                                direction=direction,
                                expected_qty=filled_qty,
                                sl_price=sl_p,
                                tp_price=tp_p,
                                plan_id=plan_id,
                                entry_coid=coid,
                            ):
                                self._oms.reconciled = False
            except asyncio.CancelledError:
                raise
            except _SERVICE_ERRORS as exc:
                # P0.8: Immediately block entries on WS disconnect before sleeping
                self._invalidate_admission(orders_ok=False, reason=f"watch_orders: {exc}")
                LOGGER.warning("watch_orders disconnected (entries blocked): %s", exc)
                await asyncio.sleep(2.0)
                if not self._stop_evt.is_set():
                    await self._reconcile_after_disconnect(f"watch_orders: {exc}")

    async def _watch_positions_loop(self) -> None:
        while not self._stop_evt.is_set():
            try:
                positions = await self._gw.watch_positions()
                self._ws_positions_ok = True
                if positions:
                    closed_syms = self._oms.handle_ws_positions(positions)
                    for c_sym in closed_syms:
                        await self._oms.sync_recent_fills(c_sym)
            except asyncio.CancelledError:
                raise
            except _SERVICE_ERRORS as exc:
                self._invalidate_admission(positions_ok=False, reason=f"watch_positions: {exc}")
                LOGGER.warning("watch_positions disconnected (entries blocked): %s", exc)
                await asyncio.sleep(2.0)
                if not self._stop_evt.is_set():
                    await self._reconcile_after_disconnect(f"watch_positions: {exc}")

    async def _watch_balance_loop(self) -> None:
        last_refresh_s = 0.0
        while not self._stop_evt.is_set():
            try:
                bal = await self._gw.watch_balance()
                # BingX swap WS ACCOUNT_UPDATE pushes wallet balance (info is a list),
                # not availableMargin; refresh via REST in that case (debounced).
                if _is_ws_account_update(bal):
                    now_s = time.monotonic()
                    if now_s - last_refresh_s >= 2.0:
                        await self._refresh_balance()
                        last_refresh_s = now_s
                else:
                    free = self._gw.free_balance(bal)
                    if free is not None:
                        self._free_balance_usdt = free
                        self._balance_updated_ms = int(time.time() * 1000)
            except asyncio.CancelledError:
                raise
            except _SERVICE_ERRORS as exc:
                LOGGER.debug("watch_balance retry: %s", exc)
                await asyncio.sleep(5.0)
                if not self._stop_evt.is_set():
                    try:
                        await self._refresh_balance()
                        last_refresh_s = time.monotonic()
                    except _SERVICE_ERRORS as bal_exc:
                        LOGGER.debug("Balance fallback refresh failed: %s", bal_exc)

    async def _plan_poll_loop(self) -> None:
        while not self._stop_evt.is_set():
            try:
                dv = self._market_pool.data_version()
                now = time.monotonic()
                due = [key for key, deadline in self._retry_at.items() if deadline <= now]
                if dv != self._last_market_dv or due:
                    for key in due:
                        del self._retry_at[key]
                    self._last_market_dv = -1
                    if await self._consume_new_trade_plans():
                        self._last_market_dv = dv
            except asyncio.CancelledError:
                raise
            except _SERVICE_ERRORS as exc:
                self._last_error = f"plan_poll: {exc}"
                LOGGER.warning("Plan poll error: %s", exc)
            await asyncio.sleep(self._cfg.execution.plan_poll_interval_s)

    def _can_accept_new_entries(self, now_ms: int) -> tuple[bool, str]:
        self._sync_ws_readiness()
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
        if not self._ws_orders_ok:
            return False, "WS_ORDERS_NOT_READY"
        if not self._ws_positions_ok:
            return False, "WS_POSITIONS_NOT_READY"
        if self._balance_updated_ms <= 0 or not -1_000 <= (
            now_ms - self._balance_updated_ms
        ) <= _MAX_BALANCE_AGE_MS:
            return False, "STALE_BALANCE"
        if self._collector_stale(now_ms):
            return False, "COLLECTOR_STALE"
        return True, "OK"

    def _effective_min_plan_created_at_ms(self) -> int:
        configured = self._cfg.execution.min_plan_created_at_ms
        return configured if configured > 0 else self._startup_ms

    def _check_pre_send_gate(self, expected_epoch: tuple[int, int]) -> str | None:
        if self._admission_snapshot_epoch() != expected_epoch:
            return "ADMISSION_EPOCH_CHANGED"
        allowed, reason = self._can_accept_new_entries(int(time.time() * 1000))
        return None if allowed else reason

    async def _consume_new_trade_plans(self) -> bool:
        """Paginate ALL active trade_plans prioritizing 1d/4h and newer plans."""
        now_ms = int(time.time() * 1000)
        can_enter, gate_reason = self._can_accept_new_entries(now_ms)
        if not can_enter:
            LOGGER.debug("Skipping plan poll: %s", gate_reason)
            return False

        min_created_ms = self._effective_min_plan_created_at_ms()
        cursor_rank = -1
        cursor_ts = 0
        cursor_id = ""
        page_size = 50
        while not self._stop_evt.is_set():
            rows = await asyncio.to_thread(
                self._market_pool.fetchall,
                """
                SELECT plan_id, symbol, tf, strategy, strategy_bar_ts, direction, entry_mode,
                       entry_price, sl_price, tp_price, created_at_ms, expires_at_ms,
                       risk_scale, reason, meta_json
                FROM (
                    SELECT p.plan_id, p.symbol, p.tf, p.strategy, p.strategy_bar_ts, p.direction,
                           p.entry_mode, p.entry_price, p.sl_price, p.tp_price, p.created_at_ms,
                           p.expires_at_ms, p.risk_scale, p.reason, p.meta_json
                    FROM trade_plans p
                    WHERE p.expires_at_ms > ?
                    UNION
                    SELECT p.plan_id, p.symbol, p.tf, p.strategy, p.strategy_bar_ts, p.direction,
                           p.entry_mode, p.entry_price, p.sl_price, p.tp_price, p.created_at_ms,
                           p.expires_at_ms, p.risk_scale, p.reason, p.meta_json
                    FROM signal_outcomes o
                    JOIN trade_plans p ON p.plan_id = o.plan_id
                    WHERE o.status = 'PENDING' AND COALESCE(p.expires_at_ms, 0) = 0
                )
                WHERE created_at_ms >= ?
                  AND (
                      ? < 0
                      OR (CASE tf WHEN '1d' THEN 0 WHEN '4h' THEN 1
                                   WHEN '1h' THEN 2 ELSE 3 END) > ?
                      OR (
                          (CASE tf WHEN '1d' THEN 0 WHEN '4h' THEN 1
                                   WHEN '1h' THEN 2 ELSE 3 END) = ?
                          AND (created_at_ms < ? OR (created_at_ms = ? AND plan_id > ?))
                      )
                  )
                ORDER BY CASE tf WHEN '1d' THEN 0 WHEN '4h' THEN 1 WHEN '1h' THEN 2 ELSE 3 END,
                         created_at_ms DESC, plan_id ASC
                LIMIT ?;
                """,
                (
                    now_ms,
                    min_created_ms,
                    cursor_rank,
                    cursor_rank,
                    cursor_rank,
                    cursor_ts,
                    cursor_ts,
                    cursor_id,
                    page_size,
                ),
            )
            if not rows:
                break
            for r in rows:
                cursor_rank = _TF_PRIORITY.get(str(r["tf"]), 3)
                cursor_ts = int(r["created_at_ms"])
                cursor_id = str(r["plan_id"])
                if not self._can_accept_new_entries(int(time.time() * 1000))[0]:
                    return False
                await self._process_single_plan(r, expected_epoch=self._admission_snapshot_epoch())
            if len(rows) < page_size:
                break

        return True

    def _claim_plan(self, plan_id: str) -> bool:
        if self._retry_at.get(plan_id, 0) > time.monotonic():
            return False
        self._retry_at.pop(plan_id, None)
        return self._writer.try_consume_plan(
            plan_id=plan_id, status="CLAIMED", ts_ms=int(time.time() * 1000),
            account_id=self._gw.account_id, mode=self._gw.mode_label,
        )

    def _evaluate_existing_position_admission(
        self, plan: TradePlan
    ) -> tuple[str, float | None, str | None]:
        """Check BE-protected hedge (R-44) or safe pyramid add (q1) when a BOT position exists."""
        target_ps = plan.direction if self._cfg.execution.hedged else "BOTH"
        same_row = self._writer.fetchone(
            """SELECT p.side, p.amount, p.entry_price, o.sl_price, o.tp1_sent, o.plan_id
               FROM positions p
               LEFT JOIN orders o
                 ON o.account_id=p.account_id AND o.mode=p.mode
                AND o.symbol=p.symbol AND o.position_side=p.position_side
                AND o.owner='BOT' AND o.role='ENTRY' AND o.status IN ('FILLED', 'PARTIALLY_FILLED')
               WHERE p.account_id=? AND p.mode=? AND p.symbol=?
                 AND p.position_side=? AND p.amount > 0
               ORDER BY o.updated_at_ms DESC LIMIT 1""",
            (self._oms.account_id, self._oms.mode, plan.symbol, target_ps),
        )
        opp_row = (
            self._writer.fetchone(
                """SELECT p.side, p.amount, p.entry_price, o.sl_price, o.tp1_sent, o.plan_id
                   FROM positions p
                   LEFT JOIN orders o
                     ON o.account_id=p.account_id AND o.mode=p.mode
                    AND o.symbol=p.symbol AND o.position_side=p.position_side
                    AND o.owner='BOT' AND o.role='ENTRY'
                    AND o.status IN ('FILLED', 'PARTIALLY_FILLED')
                   WHERE p.account_id=? AND p.mode=? AND p.symbol=?
                     AND p.position_side<>? AND p.amount > 0
                   ORDER BY o.updated_at_ms DESC LIMIT 1""",
                (self._oms.account_id, self._oms.mode, plan.symbol, target_ps),
            )
            if self._cfg.execution.hedged
            else None
        )
        row = same_row if same_row is not None else opp_row
        if row is None:
            return "ALLOW", None, None
        pos_side = str(row["side"]).upper()
        existing_side: str | None = (
            "LONG"
            if pos_side in ("LONG", "BUY")
            else ("SHORT" if pos_side in ("SHORT", "SELL") else None)
        )
        if existing_side is None:
            return "HEDGE_BLOCKED", 0.0, None
        parent_plan_id = str(row["plan_id"]) if row["plan_id"] else None
        pol = StrategyPolicy()
        entry0 = float(row["entry_price"] or 0.0)
        q0 = float(row["amount"] or 0.0)
        sl0 = float(row["sl_price"] or 0.0)
        sign0 = 1 if existing_side == "LONG" else -1
        fee_be = entry0 * (1.0 + sign0 * pol.round_trip_cost_rate)
        in_be = int(row["tp1_sent"] or 0) >= 2 or (
            sl0 > 0.0 and entry0 > 0.0 and sign0 * (sl0 - fee_be) >= 0.0
        )
        max_trade_risk = min(
            self._cfg.execution.risk_usdt,
            max(self._free_balance_usdt * self._cfg.execution.risk_pct, 0.0),
        )
        existing_risk = (
            0.0
            if in_be or sl0 <= 0.0
            else max(0.0, sign0 * (entry0 - sl0)) * q0
        )
        new_risk = max(0.0, abs(plan.entry_price - plan.sl_price)) * (
            max_trade_risk / max(abs(plan.entry_price - plan.sl_price), 1e-12)
            if max_trade_risk > 0.0
            else 0.0
        )
        decision = evaluate_hedge_or_pyramid_admission(
            existing_side="LONG" if existing_side == "LONG" else "SHORT",
            existing_in_be=in_be,
            new_direction=plan.direction,
            hedged=self._cfg.execution.hedged,
            enable_hedge_on_be=self._cfg.execution.enable_hedge_on_be,
            combined_risk_usdt=existing_risk + (0.0 if in_be else new_risk),
            max_trade_risk_usdt=max_trade_risk,
        )
        if decision == "PYRAMID_ALLOW":
            if parent_plan_id is None:
                return "PYRAMID_BLOCKED", 0.0, None
            slip = max(0.0, self._cfg.execution.stop_slippage_bps) / 10_000.0
            guard_raw = (sl0 if sl0 > 0.0 else fee_be) * (1.0 - sign0 * slip)
            safe_q1 = compute_safe_add_qty(
                q0=q0,
                entry0=entry0,
                entry1=plan.entry_price,
                guard_price=guard_raw,
                direction="LONG" if existing_side == "LONG" else "SHORT",
                fee_in_rate=pol.maker_fee_rate,
                fee_out_rate=pol.taker_fee_rate,
            )
            return (
                ("PYRAMID_ALLOW", safe_q1, parent_plan_id)
                if safe_q1 > 0.0
                else ("PYRAMID_BLOCKED", 0.0, None)
            )
        return decision, None, None

    def _finish_plan(self, plan_id: str, status: str, reason: str) -> None:
        if status == "REJECTED" and (
            reason in _TRANSIENT_REJECTIONS or reason.startswith("BELOW_MIN_ORDER_SIZE(")
        ):
            released = self._writer.execute(
                """DELETE FROM consumed_plans WHERE account_id=? AND mode=? AND plan_id=?
                   AND status='CLAIMED' AND NOT EXISTS (
                     SELECT 1 FROM orders WHERE account_id=consumed_plans.account_id
                     AND mode=consumed_plans.mode AND plan_id=consumed_plans.plan_id)""",
                (self._gw.account_id, self._gw.mode_label, plan_id),
            )
            if released.rowcount:
                self._retry_at[plan_id] = time.monotonic() + 20
                return
        update_consumed_plan(
            self._writer, plan_id=plan_id, status=status, reason=reason,
            ts_ms=int(time.time() * 1000), account_id=self._gw.account_id, mode=self._gw.mode_label,
        )

    async def _process_single_plan(
        self,
        row: sqlite3.Row,
        *,
        expected_epoch: tuple[int, int] | None = None,
    ) -> None:
        plan_id = str(row["plan_id"])
        if not self._claim_plan(plan_id):
            return
        entry_epoch = (
            expected_epoch if expected_epoch is not None else self._admission_snapshot_epoch()
        )
        try:
            plan = TradePlan(**dict(row))
            sym = plan.symbol
            if rejection := profile_rejection(plan):
                self._finish_plan(plan_id, "REJECTED", rejection)
                return
            if not self._gw.has_market(sym):
                self._finish_plan(plan_id, "REJECTED", "NO_BINGX_MARKET")
                return

            if not all(
                math.isfinite(p) and p > 0 for p in (plan.entry_price, plan.sl_price, plan.tp_price)
            ):
                self._finish_plan(plan_id, "REJECTED", "INVALID_PROFILE_PRICE")
                return
            _, _, tick_size, _ = self._gw.market_rules(sym)
            if math.isfinite(tick_size) and tick_size > 0:
                sl_mode = "floor" if plan.direction == "LONG" else "ceil"
                plan = replace(
                    plan,
                    entry_price=round_tick(plan.entry_price, tick_size),
                    sl_price=round_tick(plan.sl_price, tick_size, mode=sl_mode),
                    tp_price=round_tick(plan.tp_price, tick_size),
                )
            rejection = ""
            pyramid_parent_plan_id: str | None = None

            async def _locked_recheck() -> tuple[float, str]:
                nonlocal rejection, pyramid_parent_plan_id
                pre_err = self._check_pre_send_gate(entry_epoch)
                if pre_err is not None:
                    rejection = pre_err
                    return 0.0, rejection
                bid, ask, mark, ts, mark_ts = await self._gw.fetch_quote(sym)
                now = int(time.time() * 1000)
                if self._admission_snapshot_epoch() != entry_epoch:
                    rejection = "ADMISSION_EPOCH_CHANGED"
                    return 0.0, rejection
                allowed, reason = self._can_accept_new_entries(now)
                if not allowed or (plan.expires_at_ms and plan.expires_at_ms <= now):
                    rejection = reason if not allowed else "EXPIRED_BEFORE_SEND"
                    return 0.0, rejection
                if not plan.expires_at_ms and not await asyncio.to_thread(
                    self._market_pool.fetchone,
                    "SELECT 1 FROM signal_outcomes WHERE plan_id=? AND status='PENDING'",
                    (plan_id,),
                ):
                    rejection = "SIGNAL_NO_LONGER_PENDING"
                    return 0.0, rejection
                ticker = await asyncio.to_thread(
                    self._market_pool.fetchone,
                    """SELECT volume_24h_usdt, ts_ticker_ms, mark_price
                       FROM latest_quotes WHERE symbol=?""",
                    (sym,),
                )
                now = int(time.time() * 1000)
                if self._admission_snapshot_epoch() != entry_epoch:
                    rejection = "ADMISSION_EPOCH_CHANGED"
                    return 0.0, rejection
                allowed, reason = self._can_accept_new_entries(now)
                if not allowed:
                    rejection = reason
                    return 0.0, rejection
                if ticker is None or ticker["volume_24h_usdt"] is None:
                    rejection = "STALE_MARKET_DATA"
                    return 0.0, rejection
                adm_decision, safe_q1, parent_pid = self._evaluate_existing_position_admission(plan)
                if adm_decision == "PYRAMID_ALLOW":
                    pyramid_parent_plan_id = parent_pid
                if adm_decision in ("HEDGE_BLOCKED", "PYRAMID_BLOCKED"):
                    rejection = adm_decision
                    return 0.0, rejection
                allow_existing = adm_decision in ("HEDGE_ALLOW", "PYRAMID_ALLOW")
                amount, rejection = size_entry(
                    plan,
                    BingXQuote(bid, ask, mark, ts, mark_ts),
                    now,
                    self._free_balance_usdt,
                    self._cfg.execution,
                    self._gw,
                    self._oms,
                    live_volume_24h_usdt=ticker["volume_24h_usdt"],
                    live_ticker_ts_ms=ticker["ts_ticker_ms"],
                    binance_mark=parse_positive_float(ticker["mark_price"]),
                    allow_existing_position=allow_existing,
                )
                if not rejection and adm_decision == "PYRAMID_ALLOW" and safe_q1 is not None:
                    capped = self._gw.format_amount(sym, safe_q1)
                    if capped <= 0.0:
                        rejection = "PYRAMID_BLOCKED"
                        return 0.0, rejection
                    min_qty_r, _, _, min_notional_r = self._gw.market_rules(sym)
                    amount = min(amount, capped)
                    if amount < min_qty_r or amount * plan.entry_price < max(5.0, min_notional_r):
                        rejection = "PYRAMID_BELOW_MIN_SIZE"
                        return 0.0, rejection
                return amount, rejection

            def _pre_send() -> str | None:
                nonlocal rejection
                err = self._check_pre_send_gate(entry_epoch)
                if err is not None:
                    rejection = err
                return err

            status = await self._oms.execute_plan(
                plan=plan,
                recheck_before_send=_locked_recheck,
                single_intraday_slot=self._cfg.execution.single_intraday_slot,
                pre_send_gate=_pre_send,
                cycle_plan_id_fn=lambda: pyramid_parent_plan_id,
            )
            if status == OrderStatus.REJECTED and not rejection and self._oms.auth_locked:
                rejection = "AUTH_LOCKED"
            if (
                status == OrderStatus.REJECTED
                and not rejection
                and intraday_slot_blocked(
                    self._writer,
                    tf=plan.tf,
                    account_id=self._gw.account_id,
                    mode=self._gw.mode_label,
                    single_intraday_slot=self._cfg.execution.single_intraday_slot,
                )
            ):
                rejection = "INTRADAY_SLOT_OCCUPIED"
            self._finish_plan(plan_id, status.value, rejection)
            LOGGER.info("Plan %s (%s %s) -> %s", plan_id[:10], sym, plan.direction, status.value)
        except _TRANSIENT_EXCHANGE_ERRORS as exc:
            self._finish_plan(plan_id, "REJECTED", "EXCHANGE_TRANSIENT")
            LOGGER.warning("Plan %s transient exchange error: %s", plan_id[:10], exc)
        except _SERVICE_ERRORS as exc:
            self._finish_plan(plan_id, "ERROR", str(exc)[:200])
            LOGGER.warning("Plan %s processing error: %s", plan_id[:10], exc)
