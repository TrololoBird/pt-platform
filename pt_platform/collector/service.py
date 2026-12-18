"""Layer A pt-collector service: WS buffering, REST backfill, OI/funding, pruning, health."""

from __future__ import annotations

import asyncio
import logging
import time
from typing import Any

from pt_platform.collector.backfill import BinanceRestBackfill
from pt_platform.collector.backfill_runner import (
    heal_reconnected_series,
    parse_reconnected_kline_series,
    run_initial_backfill,
    run_oi_funding_cycle,
)
from pt_platform.collector.binance_ws import BinanceMarketWS
from pt_platform.collector.orderbook_worker import OrderBookWorker
from pt_platform.collector.signal_engine import SignalEngine
from pt_platform.collector.telemetry import CollectorTelemetry
from pt_platform.config import PlatformConfig
from pt_platform.core.types import (
    Candle,
    CollectorHealthDict,
    ForceOrderEvent,
    Instrument,
    TickerSnapshot,
    Timeframe,
)
from pt_platform.indicators.orderbook_radar import OrderBookRadarResult
from pt_platform.storage.db import DBWriter
from pt_platform.storage.market_store import (
    load_median_5m_quote_volume,
    prune_auxiliary_tables,
    prune_candles_window,
    write_candles,
    write_collector_health,
    write_force_orders,
    write_instruments,
    write_ticker_snapshots,
)
from pt_platform.storage.schemas import MARKET_SCHEMA_SQL
from pt_platform.strategies.common import StrategyPolicy

LOGGER = logging.getLogger("pt_platform.collector.service")
_MAX_PENDING_CANDLES = 20_000
_MAX_PENDING_FORCE_ORDERS = 10_000


class CollectorService:
    """Sole writer to data/market.db: collects full-market candles, tickers, and OI."""

    def __init__(self, config: PlatformConfig) -> None:
        self._cfg = config
        busy_ms = config.collector.sqlite_busy_timeout_ms
        self._writer = DBWriter(config.dbs.market_db, busy_timeout_ms=busy_ms)
        self._rest = BinanceRestBackfill(oi_requests_per_sec=config.collector.oi_requests_per_sec)
        self._ws: BinanceMarketWS | None = None
        self._instruments: list[Instrument] = []
        self._inst_map: dict[str, Instrument] = {}
        self._ex_id_to_inst: dict[str, Instrument] = {}
        self._signals = SignalEngine(
            writer=self._writer,
            policy=StrategyPolicy(
                min_short_volume_24h_usdt=config.execution.min_short_volume_24h_usdt,
                max_stop_pct=config.execution.max_stop_pct,
                cooldown_ms=config.execution.strategy_cooldown_ms,
            ),
        )
        self._ob_worker = OrderBookWorker(
            ws_public_url=config.collector.ws_public_url,
            delivery_db_path=config.dbs.delivery_db,
            max_symbols=4,
            on_radar_update=self._on_radar_update,
        )
        self._latest_radar: dict[str, OrderBookRadarResult] = {}
        self._backfill_complete = False
        self._stop_evt = asyncio.Event()
        self._telemetry = CollectorTelemetry()

        self._ws_candle_buffer: list[Candle] = []
        self._live_candles: list[Candle] = []
        self._force_orders: list[ForceOrderEvent] = []
        self._latest_tickers: dict[str, TickerSnapshot] = {}
        self._unhealed_series: set[tuple[str, str]] = set()
        self._heal_queue: asyncio.Queue[list[tuple[str, Timeframe]]] = asyncio.Queue()

        self._candles_written = 0
        self._force_orders_written = 0
        self._oi_points_written = 0
        self._oi_cursor = 0

    def _on_radar_update(self, exchange_id: str, result: OrderBookRadarResult) -> None:
        self._latest_radar[exchange_id] = result

    def health_snapshot(self) -> CollectorHealthDict:
        busy, log_frames, ckpt_frames = self._telemetry.wal_checkpoint
        return CollectorHealthDict(
            symbols_total=len(self._instruments),
            symbols_bingx=sum(1 for inst in self._instruments if inst.tradable_on_bingx),
            ws_shards_connected=self._ws.shards_connected if self._ws is not None else 0,
            ws_shards_total=self._ws.shards_total if self._ws is not None else 0,
            ws_reconnects=self._ws.reconnect_count if self._ws is not None else 0,
            candles_written=self._candles_written,
            force_orders_written=self._force_orders_written,
            oi_points_written=self._oi_points_written,
            cpu_pct=round(self._telemetry.sample_cpu_pct(), 2),
            loop_lag_p95_ms=round(self._telemetry.loop_lag_p95_ms(), 2),
            loop_lag_max_ms=round(self._telemetry.loop_lag_max_ms(), 2),
            gc_pause_max_ms=round(self._telemetry.gc_pause_max_ms, 2),
            last_exchange_event_ms=self._ws.last_exchange_event_ms if self._ws is not None else 0,
            backfill_complete=self._backfill_complete,
            degraded=self._telemetry.degraded,
            wal_busy=busy,
            wal_log=log_frames,
            wal_checkpointed=ckpt_frames,
            runtime_errors=dict(self._telemetry.runtime_errors),
        )

    def _on_closed_candle(self, candle: Candle) -> None:
        if not self._backfill_complete:
            self._ws_candle_buffer.append(candle)
        else:
            self._live_candles.append(candle)
            if len(self._live_candles) > _MAX_PENDING_CANDLES:
                dropped = self._live_candles[:-_MAX_PENDING_CANDLES]
                del self._live_candles[:-_MAX_PENDING_CANDLES]
                self._telemetry.degraded = True
                self._telemetry.record_error("candle_buffer_overflow")
                series: list[tuple[str, Timeframe]] = list({(c.symbol, c.tf) for c in dropped})
                for sym, tf in series:
                    self._unhealed_series.add((sym, tf))
                self._heal_queue.put_nowait(series)

    def _on_ticker_update(self, snap: TickerSnapshot) -> None:
        self._latest_tickers[snap.symbol] = snap

    def _on_force_order(self, event: ForceOrderEvent) -> None:
        self._force_orders.append(event)
        if len(self._force_orders) > _MAX_PENDING_FORCE_ORDERS:
            del self._force_orders[:-_MAX_PENDING_FORCE_ORDERS]

    def _on_subscribe_error(self, shard_id: int, _err: Any) -> None:
        self._telemetry.record_error("ws_subscribe")
        LOGGER.warning("WS shard %d subscribe error recorded", shard_id)

    def _on_shard_reconnected(self, shard_id: int, streams: list[str]) -> None:
        if not self._backfill_complete:
            return
        affected = parse_reconnected_kline_series(streams, self._ex_id_to_inst)
        for pair in affected:
            self._unhealed_series.add(pair)
        if affected:
            LOGGER.info("WS shard %d reconnected; healing %d series", shard_id, len(affected))
            self._heal_queue.put_nowait(affected)

    async def run(self, *, duration_s: float | None = None) -> None:
        """Start collector, execute zero-gap backfill, and supervise live loops."""
        self._writer.init_schema(MARKET_SCHEMA_SQL)
        self._telemetry.install_gc_hook()
        bg_tasks: list[asyncio.Task[None]] = []
        try:
            self._instruments = await self._rest.discover_instruments()
            self._inst_map = {inst.symbol: inst for inst in self._instruments}
            self._ex_id_to_inst = {inst.exchange_id.upper(): inst for inst in self._instruments}
            write_instruments(self._writer, self._instruments)

            id_to_symbol = {inst.exchange_id: inst.symbol for inst in self._instruments}
            self._ws = BinanceMarketWS(
                ws_url=self._cfg.collector.ws_market_url,
                exchange_id_to_symbol=id_to_symbol,
                timeframes=self._cfg.collector.timeframes,
                max_streams_per_shard=self._cfg.collector.ws_max_streams_per_shard,
                connect_timeout_s=self._cfg.collector.ws_connect_timeout_s,
                auto_ping_idle_s=self._cfg.collector.ws_auto_ping_idle_s,
                auto_ping_reply_s=self._cfg.collector.ws_auto_ping_reply_s,
                reconnect_min_s=self._cfg.collector.ws_reconnect_min_s,
                reconnect_max_s=self._cfg.collector.ws_reconnect_max_s,
                on_closed_candle=self._on_closed_candle,
                on_ticker_update=self._on_ticker_update,
                on_force_order=self._on_force_order,
                on_shard_reconnected=self._on_shard_reconnected,
                on_subscribe_error=self._on_subscribe_error,
            )

            await self._ws.start()
            all_acked = await self._ws.wait_connected(timeout_s=35.0)
            if not all_acked:
                self._telemetry.degraded = True
                self._telemetry.record_error("ws_initial_ack_timeout")
            ws_ready_ms = int(time.time() * 1000)
            LOGGER.info(
                "WS shards ACKed (%d/%d) at %d; starting REST backfill",
                self._ws.shards_connected, self._ws.shards_total, ws_ready_ms,
            )

            bg_tasks = [
                asyncio.create_task(self._lag_probe_loop(), name="lag-probe"),
                asyncio.create_task(self._health_log_loop(), name="health-log"),
                asyncio.create_task(self._flush_loop(), name="flush-loop"),
                asyncio.create_task(self._context_flush_loop(), name="context-flush"),
                asyncio.create_task(self._oi_funding_loop(), name="oi-funding"),
                asyncio.create_task(self._prune_loop(), name="prune-loop"),
                asyncio.create_task(self._layer_b_focus_loop(), name="layer-b-focus"),
                asyncio.create_task(self._reconnect_heal_loop(), name="reconnect-heal"),
            ]
            if duration_s is not None and duration_s > 0:
                bg_tasks.append(
                    asyncio.create_task(self._stop_after(duration_s), name="stop-timer")
                )

            self._candles_written += await run_initial_backfill(
                rest=self._rest,
                writer=self._writer,
                instruments=self._instruments,
                timeframes=self._cfg.collector.timeframes,
                bar_limits=self._cfg.bar_limits,
                concurrency=self._cfg.collector.backfill_concurrency,
                ws_ready_ms=ws_ready_ms,
                stop_evt=self._stop_evt,
                telemetry=self._telemetry,
            )

            if not self._stop_evt.is_set():
                if self._ws_candle_buffer:
                    buffered = list(self._ws_candle_buffer)
                    written = write_candles(self._writer, buffered)
                    del self._ws_candle_buffer[: len(buffered)]
                    self._candles_written += written
                    LOGGER.info("Drained %d buffered WS candles after backfill", len(buffered))
                self._backfill_complete = True
                pruned = prune_candles_window(self._writer, self._cfg.bar_limits)
                aux_pruned, ckpt = prune_auxiliary_tables(self._writer, int(time.time() * 1000))
                self._telemetry.wal_checkpoint = ckpt
                self._persist_health()
                LOGGER.info(
                    "Backfill complete (candles=%d, pruned=%d, aux=%d, wal=%s)",
                    self._candles_written, pruned, aux_pruned, ckpt,
                )

            stop_task = asyncio.create_task(self._stop_evt.wait(), name="stop-wait")
            try:
                done, _pending = await asyncio.wait(
                    [*bg_tasks, stop_task],
                    return_when=asyncio.FIRST_EXCEPTION,
                )
                for task in done:
                    if task is stop_task:
                        continue
                    exc = task.exception()
                    if exc is not None:
                        LOGGER.error("Critical collector task %s crashed: %s", task.get_name(), exc)
                        self._telemetry.degraded = True
                        self._telemetry.record_error(f"task_{task.get_name()}")
                        self._persist_health()
                        raise exc
                if not stop_task.done():
                    await stop_task
            finally:
                stop_task.cancel()
                await asyncio.gather(stop_task, return_exceptions=True)
        finally:
            self._stop_evt.set()
            for task in bg_tasks:
                task.cancel()
            if bg_tasks:
                await asyncio.gather(*bg_tasks, return_exceptions=True)
            if self._ws is not None:
                await self._ws.stop()
            self._ob_worker.stop()
            await self._rest.close()
            try:
                self._flush_pending_writes()
                self._persist_health()
            except Exception as exc:
                LOGGER.warning("Final flush error during shutdown: %s", exc)
            self._telemetry.uninstall_gc_hook()
            self._writer.close()
            LOGGER.info("CollectorService stopped cleanly")

    def request_stop(self) -> None:
        self._stop_evt.set()

    async def _stop_after(self, duration_s: float) -> None:
        await asyncio.sleep(duration_s)
        LOGGER.info("Reached configured duration_s=%.1f; stopping collector", duration_s)
        self._stop_evt.set()

    async def _reconnect_heal_loop(self) -> None:
        while not self._stop_evt.is_set():
            series_list = await self._heal_queue.get()
            if not series_list:
                continue
            self._candles_written += await heal_reconnected_series(
                rest=self._rest,
                writer=self._writer,
                inst_map=self._inst_map,
                bar_limits=self._cfg.bar_limits,
                series_list=series_list,
                unhealed_series=self._unhealed_series,
                concurrency=max(self._cfg.collector.backfill_concurrency // 2, 2),
                telemetry=self._telemetry,
            )
            if not self._unhealed_series and self._telemetry.degraded:
                self._telemetry.degraded = False

    async def _flush_loop(self) -> None:
        interval = self._cfg.collector.candle_flush_interval_s
        while not self._stop_evt.is_set():
            await asyncio.sleep(interval)
            self._flush_pending_writes()

    def _flush_pending_writes(self) -> None:
        if self._live_candles:
            batch = list(self._live_candles)
            try:
                written = write_candles(self._writer, batch)
            except Exception as exc:
                self._telemetry.degraded = True
                self._telemetry.record_error("candle_write")
                LOGGER.error("Failed to commit %d candles to market.db: %s", len(batch), exc)
                raise
            del self._live_candles[: len(batch)]
            self._candles_written += written
            if self._backfill_complete:
                try:
                    plans_n, alerts_n = self._signals.process_closed_candles(
                        batch,
                        self._inst_map,
                        latest_tickers=self._latest_tickers,
                        excluded_series=self._unhealed_series,
                    )
                    if plans_n > 0 or alerts_n > 0:
                        LOGGER.info("SignalEngine emitted plans=%d alerts=%d", plans_n, alerts_n)
                except Exception as exc:
                    self._telemetry.record_error("signal_engine")
                    LOGGER.exception("SignalEngine isolated error: %s", exc)
        if self._force_orders:
            fo_batch = list(self._force_orders)
            written_fo = write_force_orders(self._writer, fo_batch)
            del self._force_orders[: len(fo_batch)]
            self._force_orders_written += written_fo

    async def _layer_b_focus_loop(self) -> None:
        current_ex_id: str | None = None
        worker_task: asyncio.Task[None] | None = None
        try:
            while not self._stop_evt.is_set():
                focus_sym = self._ob_worker.read_ui_focus_symbol() or "BTC/USDT:USDT"
                inst = self._inst_map.get(focus_sym) or (
                    self._instruments[0] if self._instruments else None
                )
                target_ex = inst.exchange_id.upper() if inst is not None else None
                if target_ex is not None and target_ex != current_ex_id:
                    if worker_task is not None:
                        self._ob_worker.stop()
                        worker_task.cancel()
                        await asyncio.gather(worker_task, return_exceptions=True)
                    current_ex_id = target_ex
                    med_vol = load_median_5m_quote_volume(
                        self._writer,
                        inst.symbol if inst is not None else focus_sym,
                        fallback_24h_vol=inst.volume_24h_usdt if inst is not None else 0.0,
                    )
                    worker_task = asyncio.create_task(
                        self._ob_worker.run_for_symbols(
                            [target_ex],
                            median_5m_vol_map={target_ex: med_vol},
                        ),
                        name=f"layer-b-{target_ex}",
                    )
                    LOGGER.info("Layer B focus switched to %s (med5m=%.0f)", target_ex, med_vol)
                await asyncio.sleep(1.5)
        finally:
            if worker_task is not None:
                self._ob_worker.stop()
                worker_task.cancel()
                await asyncio.gather(worker_task, return_exceptions=True)

    async def _context_flush_loop(self) -> None:
        interval = self._cfg.collector.context_flush_interval_s
        while not self._stop_evt.is_set():
            await asyncio.sleep(interval)
            if self._latest_tickers:
                write_ticker_snapshots(self._writer, list(self._latest_tickers.values()))

    async def _oi_funding_loop(self) -> None:
        interval = self._cfg.collector.oi_poll_interval_s
        batch_size = max(self._cfg.collector.oi_batch_max_symbols, 1)
        while not self._stop_evt.is_set():
            started = time.monotonic()
            try:
                written, self._oi_cursor = await run_oi_funding_cycle(
                    rest=self._rest,
                    writer=self._writer,
                    instruments=self._instruments,
                    latest_tickers=self._latest_tickers,
                    cursor=self._oi_cursor,
                    batch_size=batch_size,
                    stop_evt=self._stop_evt,
                )
                self._oi_points_written += written
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._telemetry.record_error("oi_funding")
                LOGGER.warning("OI/funding poll cycle error: %s", exc)
            await asyncio.sleep(max(interval - (time.monotonic() - started), 5.0))

    async def _prune_loop(self) -> None:
        interval = self._cfg.collector.prune_interval_s
        while not self._stop_evt.is_set():
            await asyncio.sleep(interval)
            if self._backfill_complete:
                deleted = prune_candles_window(self._writer, self._cfg.bar_limits)
                aux_del, ckpt = prune_auxiliary_tables(self._writer, int(time.time() * 1000))
                self._telemetry.wal_checkpoint = ckpt
                if deleted > 0 or aux_del > 0:
                    LOGGER.info("Pruned candles=%d aux_rows=%d wal=%s", deleted, aux_del, ckpt)

    async def _lag_probe_loop(self) -> None:
        probe_s = 0.1
        while not self._stop_evt.is_set():
            t0 = time.perf_counter()
            await asyncio.sleep(probe_s)
            self._telemetry.record_lag_ms((time.perf_counter() - t0 - probe_s) * 1000.0)

    def _persist_health(self) -> None:
        now_ms = int(time.time() * 1000)
        write_collector_health(self._writer, self.health_snapshot(), updated_at_ms=now_ms)

    async def _health_log_loop(self) -> None:
        interval = self._cfg.collector.health_log_interval_s
        while not self._stop_evt.is_set():
            await asyncio.sleep(interval)
            h = self.health_snapshot()
            self._persist_health()
            LOGGER.info(
                "HEALTH syms=%d(bx=%d) ws=%d/%d(rc=%d) bf=%s deg=%s c=%d oi=%d "
                "cpu=%.2f%% lag95=%.2fms lagMax=%.2fms gcMax=%.2fms",
                h["symbols_total"], h["symbols_bingx"], h["ws_shards_connected"],
                h["ws_shards_total"], h["ws_reconnects"], h["backfill_complete"],
                h["degraded"], h["candles_written"], h["oi_points_written"],
                h["cpu_pct"], h["loop_lag_p95_ms"], h["loop_lag_max_ms"], h["gc_pause_max_ms"],
            )
