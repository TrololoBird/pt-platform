"""pt-executor service: sole writer to execution.db, mode=ro on market.db."""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Callable

from pt_platform.config import PlatformConfig
from pt_platform.core.types import Direction, EntryMode, Timeframe, TradePlan
from pt_platform.execution.bingx_gateway import BingXGateway
from pt_platform.execution.oms import OrderManagementSystem
from pt_platform.execution.risk import BingXQuote, evaluate_pre_trade_risk
from pt_platform.execution.store import (
    ensure_execution_schema,
    update_consumed_plan,
    write_executor_heartbeat,
)
from pt_platform.storage.db import DBWriter, ReadOnlyPool

LOGGER = logging.getLogger("pt_platform.execution.service")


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
        )
        self._stop_evt = asyncio.Event()
        self._reconcile_lock = asyncio.Lock()
        self._last_market_dv = -1
        self._free_balance_usdt = 0.0
        self._ws_orders_ok = False
        self._ws_positions_ok = False
        self._last_error = ""

    def request_stop(self) -> None:
        self._stop_evt.set()

    def _recover_interrupted_claims(self) -> None:
        with self._writer.transaction() as conn:
            conn.execute(
                """
                DELETE FROM consumed_plans
                WHERE status = 'CLAIMED'
                  AND plan_id NOT IN (
                      SELECT DISTINCT plan_id FROM orders WHERE plan_id IS NOT NULL
                  );
                """
            )

    def _write_heartbeat(self) -> None:
        write_executor_heartbeat(
            self._writer,
            updated_at_ms=int(time.time() * 1000),
            mode=self._gw.mode_label,
            reconciled=self._oms.reconciled,
            last_reconcile_ms=self._oms.last_reconcile_ms,
            ws_orders_ok=self._ws_orders_ok,
            ws_positions_ok=self._ws_positions_ok,
            position_mode_synced=self._gw.position_mode_synced,
            free_balance_usdt=self._free_balance_usdt,
            last_error=self._last_error,
        )

    async def _reconcile_after_disconnect(self, reason: str) -> None:
        async with self._reconcile_lock:
            self._oms.reconciled = False
            self._last_error = reason
            self._write_heartbeat()
            try:
                await self._oms.startup_reconciliation()
                self._free_balance_usdt = await self._gw.fetch_free_balance_usdt()
                self._last_error = ""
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
            self._free_balance_usdt = await self._gw.fetch_free_balance_usdt()
            self._write_heartbeat()
            LOGGER.info(
                "BingX %s ready | hedged=%s | free=%.2f USDT/VST",
                self._gw.mode_label, self._gw.hedged, self._free_balance_usdt,
            )

            tasks = [
                asyncio.create_task(self._watch_orders_loop(), name="watch-orders"),
                asyncio.create_task(self._watch_positions_loop(), name="watch-positions"),
                asyncio.create_task(self._watch_balance_loop(), name="watch-balance"),
                asyncio.create_task(self._plan_poll_loop(), name="plan-poll"),
                asyncio.create_task(self._heartbeat_loop(), name="heartbeat"),
            ]
            if duration_s is not None and duration_s > 0:
                tasks.append(asyncio.create_task(self._stop_after(duration_s), name="stop-timer"))

            await self._stop_evt.wait()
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

    async def _watch_orders_loop(self) -> None:
        while not self._stop_evt.is_set():
            try:
                orders = await self._gw.watch_orders()
                self._ws_orders_ok = True
                if orders:
                    triggers = self._oms.handle_ws_orders(orders)
                    for sym, direction, qty, sl_p, tp_p, plan_id in triggers:
                        async with self._oms.symbol_lock(sym):
                            await self._oms.verify_or_repair_protection(
                                symbol=sym, direction=direction, expected_qty=qty,
                                sl_price=sl_p, tp_price=tp_p, plan_id=plan_id,
                            )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._ws_orders_ok = False
                LOGGER.warning("watch_orders error: %s", exc)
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
                    if closed_syms:
                        await self._oms.sync_recent_fills(closed_syms)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._ws_positions_ok = False
                LOGGER.warning("watch_positions error: %s", exc)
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
                        break
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                LOGGER.warning("watch_balance error: %s", exc)
                await asyncio.sleep(2.0)

    async def _plan_poll_loop(self) -> None:
        interval = self._cfg.execution.plan_poll_interval_s
        last_maint = time.monotonic()
        while not self._stop_evt.is_set():
            try:
                dv = self._market_pool.data_version()
                if dv != self._last_market_dv and self._oms.reconciled:
                    self._last_market_dv = dv
                    await self._process_pending_plans()
                if time.monotonic() - last_maint >= 30.0:
                    last_maint = time.monotonic()
                    await self._oms.reconcile_in_flight_and_stale()
                    await self._oms.sync_recent_fills()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._last_error = f"plan_poll: {exc}"
                LOGGER.warning("Plan poll error: %s", exc)
            await asyncio.sleep(interval)

    async def _process_pending_plans(self) -> None:
        now_ms = int(time.time() * 1000)
        cursor_ts = -1
        cursor_id = ""
        page_size = 50
        while not self._stop_evt.is_set():
            rows = self._market_pool.fetchall(
                """
                SELECT plan_id, symbol, tf, strategy, strategy_bar_ts, direction, entry_mode,
                       entry_price, sl_price, tp_price, created_at_ms, expires_at_ms,
                       risk_scale, reason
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
                plan_id = cursor_id
                tf_str = str(r["tf"])
                dir_str = str(r["direction"])
                mode_str = str(r["entry_mode"])
                plan = TradePlan(
                    plan_id=plan_id,
                    symbol=str(r["symbol"]),
                    tf=tf_str,  # type: ignore[arg-type]
                    strategy=str(r["strategy"]),
                    strategy_bar_ts=int(r["strategy_bar_ts"]),
                    direction=dir_str,  # type: ignore[arg-type]
                    entry_mode=mode_str,  # type: ignore[arg-type]
                    entry_price=float(r["entry_price"]),
                    sl_price=float(r["sl_price"]),
                    tp_price=float(r["tp_price"]),
                    created_at_ms=cursor_ts,
                    expires_at_ms=int(r["expires_at_ms"]),
                    risk_scale=float(r["risk_scale"]),
                    reason=str(r["reason"]),
                )
                if not self._writer.try_consume_plan(
                    plan_id=plan.plan_id, status="CLAIMED", ts_ms=now_ms, reason=plan.reason
                ):
                    continue
                try:
                    await self._evaluate_and_execute(plan)
                except Exception as exc:
                    update_consumed_plan(
                        self._writer, plan_id=plan.plan_id, status="ERROR",
                        reason=str(exc)[:200], ts_ms=int(time.time() * 1000),
                    )
                    LOGGER.warning("Plan %s (%s) exec error: %s", plan.plan_id, plan.symbol, exc)
            if len(rows) < page_size:
                break

    async def _compute_reserved_risk(self, symbol: str) -> tuple[int, float, bool, bool]:
        """Return `(slots, exposure_usdt, has_symbol, exposure_unknown)` across positions+orders."""
        pos_rows = self._writer.fetchall(
            "SELECT symbol, amount, mark_price, entry_price FROM positions;"
        )
        ord_rows = self._writer.fetchall(
            """
            SELECT symbol, amount, filled, price
            FROM orders
            WHERE owner = 'BOT' AND role = 'ENTRY' AND reduce_only = 0
              AND status IN ('QUEUED', 'IN_FLIGHT', 'SUBMITTED', 'WORKING', 'PARTIALLY_FILLED');
            """
        )
        active_syms: set[str] = set()
        exposure = 0.0
        unknown = False

        for p in pos_rows:
            p_sym = str(p["symbol"])
            amt = float(p["amount"])
            mark = float(p["mark_price"]) if p["mark_price"] is not None else 0.0
            if mark <= 0.0:
                try:
                    _b, _a, fetched_mark = await self._gw.fetch_quote(p_sym)
                    mark = fetched_mark
                except Exception:
                    mark = 0.0
            if mark <= 0.0:
                unknown = True
            else:
                exposure += amt * mark
            active_syms.add(p_sym)

        for o in ord_rows:
            o_sym = str(o["symbol"])
            rem = max(float(o["amount"]) - float(o["filled"]), 0.0)
            ref_p = float(o["price"]) if o["price"] is not None else 0.0
            if rem > 0.0:
                if ref_p <= 0.0:
                    try:
                        _b, _a, ref_p = await self._gw.fetch_quote(o_sym)
                    except Exception:
                        ref_p = 0.0
                if ref_p <= 0.0:
                    unknown = True
                else:
                    exposure += rem * ref_p
            active_syms.add(o_sym)

        return len(active_syms), exposure, symbol in active_syms, unknown

    async def _evaluate_and_execute(self, plan: TradePlan) -> None:
        now_ms = int(time.time() * 1000)
        if plan.expires_at_ms <= now_ms:
            update_consumed_plan(
                self._writer, plan_id=plan.plan_id, status="REJECTED_EXPIRED",
                reason="EXPIRED_BEFORE_SEND", ts_ms=now_ms,
            )
            return
        if not self._gw.position_mode_synced or not self._oms.reconciled:
            update_consumed_plan(
                self._writer, plan_id=plan.plan_id, status="REJECTED_RISK",
                reason="POSITION_MODE_OR_RECONCILE_NOT_READY", ts_ms=now_ms,
            )
            return

        inst = self._market_pool.fetchone(
            "SELECT tradable_on_bingx FROM instruments WHERE symbol = ?;",
            (plan.symbol,),
        )
        tradable = bool(inst["tradable_on_bingx"]) if inst is not None else False
        try:
            min_qty, _step, _tick, min_notional = self._gw.market_rules(plan.symbol)
        except Exception:
            tradable = False
            min_qty, min_notional = 0.0, 5.0

        bid, ask, mark = await self._gw.fetch_quote(plan.symbol)
        open_count, open_exp, has_sym, unknown_exp = await self._compute_reserved_risk(plan.symbol)
        if unknown_exp:
            update_consumed_plan(
                self._writer, plan_id=plan.plan_id, status="REJECTED_RISK",
                reason="UNKNOWN_POSITION_EXPOSURE", ts_ms=int(time.time() * 1000),
            )
            return

        risk_eval = evaluate_pre_trade_risk(
            plan=plan,
            tradable_on_bingx=tradable,
            quote=BingXQuote(bid=bid, ask=ask, mark=mark),
            free_balance_usdt=self._free_balance_usdt,
            open_positions_count=open_count,
            open_exposure_usdt=open_exp,
            has_symbol_position=has_sym,
            min_qty=min_qty,
            min_notional=min_notional,
            cfg=self._cfg.execution,
        )
        if not risk_eval.approved:
            update_consumed_plan(
                self._writer, plan_id=plan.plan_id, status="REJECTED_RISK",
                reason=risk_eval.reason, ts_ms=int(time.time() * 1000),
            )
            LOGGER.info("Plan %s (%s) rejected: %s", plan.plan_id, plan.symbol, risk_eval.reason)
            return

        final_status = await self._oms.execute_plan(plan, amount=risk_eval.amount)
        update_consumed_plan(
            self._writer, plan_id=plan.plan_id, status=f"ACCEPTED_{final_status.value}",
            reason="OK", ts_ms=int(time.time() * 1000),
        )


_DIR_TYPE: type[Direction] | None = None
_MODE_TYPE: type[EntryMode] | None = None
_TF_TYPE: type[Timeframe] | None = None
