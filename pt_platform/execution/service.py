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
from pt_platform.storage.db import DBWriter, ReadOnlyPool
from pt_platform.storage.schemas import EXECUTION_SCHEMA_SQL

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
        self._writer.init_schema(EXECUTION_SCHEMA_SQL)
        self._market_pool = ReadOnlyPool(config.dbs.market_db, pool_size=2)
        self._gw = BingXGateway(config.execution)
        self._oms = OrderManagementSystem(
            writer=self._writer,
            gateway=self._gw,
            on_p0_alert=on_p0_alert,
        )
        self._stop_evt = asyncio.Event()
        self._last_market_dv = -1
        self._free_balance_usdt = 0.0

    def request_stop(self) -> None:
        self._stop_evt.set()

    async def run(self, *, duration_s: float | None = None) -> None:
        tasks: list[asyncio.Task[None]] = []
        try:
            await self._gw.start()
            await self._oms.startup_reconciliation()
            self._free_balance_usdt = await self._gw.fetch_free_balance_usdt()
            LOGGER.info("BingX VST free balance: %.2f USDT/VST", self._free_balance_usdt)

            tasks = [
                asyncio.create_task(self._watch_orders_loop(), name="watch-orders"),
                asyncio.create_task(self._watch_positions_loop(), name="watch-positions"),
                asyncio.create_task(self._watch_balance_loop(), name="watch-balance"),
                asyncio.create_task(self._plan_poll_loop(), name="plan-poll"),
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

    async def _watch_orders_loop(self) -> None:
        while not self._stop_evt.is_set():
            try:
                orders = await self._gw.watch_orders()
                if orders:
                    self._oms.handle_ws_orders(orders)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                LOGGER.warning("watch_orders error: %s", exc)
                await asyncio.sleep(2.0)

    async def _watch_positions_loop(self) -> None:
        while not self._stop_evt.is_set():
            try:
                positions = await self._gw.watch_positions()
                if positions:
                    self._oms.handle_ws_positions(positions)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                LOGGER.warning("watch_positions error: %s", exc)
                await asyncio.sleep(2.0)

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
                if dv != self._last_market_dv:
                    self._last_market_dv = dv
                    await self._process_pending_plans()
                if time.monotonic() - last_maint >= 30.0:
                    last_maint = time.monotonic()
                    await self._oms.reconcile_in_flight_and_stale()
                    await self._oms.sync_recent_fills()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                LOGGER.warning("Plan poll error: %s", exc)
            await asyncio.sleep(interval)

    async def _process_pending_plans(self) -> None:
        now_ms = int(time.time() * 1000)
        rows = self._market_pool.fetchall(
            """
            SELECT plan_id, symbol, tf, strategy, strategy_bar_ts, direction, entry_mode,
                   entry_price, sl_price, tp_price, created_at_ms, expires_at_ms, risk_scale, reason
            FROM trade_plans
            WHERE expires_at_ms > ?
            ORDER BY created_at_ms ASC
            LIMIT 25;
            """,
            (now_ms,),
        )
        for r in rows:
            plan_id = str(r["plan_id"])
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
                created_at_ms=int(r["created_at_ms"]),
                expires_at_ms=int(r["expires_at_ms"]),
                risk_scale=float(r["risk_scale"]),
                reason=str(r["reason"]),
            )
            claimed = self._writer.try_consume_plan(
                plan_id=plan.plan_id,
                status="CLAIMED",
                ts_ms=now_ms,
                reason=plan.reason,
            )
            if not claimed:
                continue
            await self._evaluate_and_execute(plan)

    async def _evaluate_and_execute(self, plan: TradePlan) -> None:
        inst = self._market_pool.fetchone(
            "SELECT tradable_on_bingx, min_qty, min_notional FROM instruments WHERE symbol = ?;",
            (plan.symbol,),
        )
        tradable = bool(inst["tradable_on_bingx"]) if inst is not None else False
        min_qty = float(inst["min_qty"]) if inst is not None else 0.0
        min_notional = float(inst["min_notional"]) if inst is not None else 5.0

        bid, ask, mark = await self._gw.fetch_quote(plan.symbol)
        pos_rows = self._writer.fetchall("SELECT symbol, amount, mark_price FROM positions;")
        open_count = len(pos_rows)
        open_exp = sum(float(p["amount"]) * float(p["mark_price"]) for p in pos_rows)
        has_sym = any(str(p["symbol"]) == plan.symbol for p in pos_rows)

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
            LOGGER.info(
                "Plan %s (%s) rejected by risk gate: %s",
                plan.plan_id,
                plan.symbol,
                risk_eval.reason,
            )
            return

        await self._oms.execute_plan(plan, amount=risk_eval.amount)


# Keep static typing references explicit for Literal imports
_DIR_TYPE: type[Direction] | None = None
_MODE_TYPE: type[EntryMode] | None = None
_TF_TYPE: type[Timeframe] | None = None
