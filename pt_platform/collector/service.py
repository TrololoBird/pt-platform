"""Layer A pt-collector service: WS buffering, REST backfill, OI/funding, pruning, health."""

from __future__ import annotations

import asyncio
import logging
import os
import resource
import time
from collections import deque

from pt_platform.collector.backfill import BinanceRestBackfill
from pt_platform.collector.binance_ws import BinanceMarketWS
from pt_platform.collector.orderbook_worker import OrderBookWorker
from pt_platform.collector.signal_engine import SignalEngine
from pt_platform.config import PlatformConfig
from pt_platform.core.types import (
    TF_MS,
    Candle,
    CollectorHealthDict,
    ForceOrderEvent,
    Instrument,
    OiFundingPoint,
    TickerSnapshot,
    Timeframe,
)
from pt_platform.storage.db import DBWriter
from pt_platform.storage.market_store import (
    get_candle_series_state,
    prune_auxiliary_tables,
    prune_candles_window,
    write_candles,
    write_force_orders,
    write_instruments,
    write_oi_funding,
    write_ticker_snapshots,
)
from pt_platform.storage.schemas import MARKET_SCHEMA_SQL
from pt_platform.strategies.common import StrategyPolicy

LOGGER = logging.getLogger("pt_platform.collector.service")


class CollectorService:
    """Sole writer to data/market.db: collects full-market candles, tickers, and OI."""

    def __init__(self, config: PlatformConfig) -> None:
        self._cfg = config
        self._writer = DBWriter(
            config.dbs.market_db,
            busy_timeout_ms=config.collector.sqlite_busy_timeout_ms,
        )
        self._rest = BinanceRestBackfill(
            oi_requests_per_sec=config.collector.oi_requests_per_sec,
        )
        self._ws: BinanceMarketWS | None = None
        self._instruments: list[Instrument] = []
        self._inst_map: dict[str, Instrument] = {}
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
        )
        self._backfill_complete = False
        self._stop_evt = asyncio.Event()

        self._ws_candle_buffer: list[Candle] = []
        self._live_candles: list[Candle] = []
        self._force_orders: list[ForceOrderEvent] = []
        self._latest_tickers: dict[str, TickerSnapshot] = {}

        self._candles_written = 0
        self._force_orders_written = 0
        self._oi_points_written = 0
        self._lag_samples_ms: deque[float] = deque(maxlen=600)
        self._last_cpu_time = self._proc_cpu_time()
        self._last_wall_time = time.monotonic()
        self._last_cpu_pct = 0.0

    @staticmethod
    def _proc_cpu_time() -> float:
        usage = resource.getrusage(resource.RUSAGE_SELF)
        return float(usage.ru_utime + usage.ru_stime)

    def _sample_cpu_pct(self) -> float:
        now_wall = time.monotonic()
        now_cpu = self._proc_cpu_time()
        dt = now_wall - self._last_wall_time
        if dt > 0.05:
            cpus = max(os.cpu_count() or 1, 1)
            self._last_cpu_pct = ((now_cpu - self._last_cpu_time) / (dt * cpus)) * 100.0
            self._last_cpu_time = now_cpu
            self._last_wall_time = now_wall
        return self._last_cpu_pct

    def _loop_lag_p95_ms(self) -> float:
        if not self._lag_samples_ms:
            return 0.0
        ordered = sorted(self._lag_samples_ms)
        idx = min(int(0.95 * len(ordered)), len(ordered) - 1)
        return ordered[idx]

    def health_snapshot(self) -> CollectorHealthDict:
        return CollectorHealthDict(
            symbols_total=len(self._instruments),
            symbols_bingx=sum(1 for inst in self._instruments if inst.tradable_on_bingx),
            ws_shards_connected=self._ws.shards_connected if self._ws is not None else 0,
            ws_shards_total=self._ws.shards_total if self._ws is not None else 0,
            candles_written=self._candles_written,
            force_orders_written=self._force_orders_written,
            oi_points_written=self._oi_points_written,
            cpu_pct=round(self._sample_cpu_pct(), 2),
            loop_lag_p95_ms=round(self._loop_lag_p95_ms(), 2),
            backfill_complete=self._backfill_complete,
        )

    def _on_closed_candle(self, candle: Candle) -> None:
        if not self._backfill_complete:
            self._ws_candle_buffer.append(candle)
        else:
            self._live_candles.append(candle)

    def _on_ticker_update(self, snap: TickerSnapshot) -> None:
        self._latest_tickers[snap.symbol] = snap

    def _on_force_order(self, event: ForceOrderEvent) -> None:
        self._force_orders.append(event)

    async def run(self, *, duration_s: float | None = None) -> None:
        """Start collector, execute zero-gap backfill, and stream live market data."""
        self._writer.init_schema(MARKET_SCHEMA_SQL)
        bg_tasks: list[asyncio.Task[None]] = []
        try:
            self._instruments = await self._rest.discover_instruments()
            self._inst_map = {inst.symbol: inst for inst in self._instruments}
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
            )

            await self._ws.start()
            await self._ws.wait_connected(timeout_s=30.0)
            ws_ready_ms = int(time.time() * 1000)
            LOGGER.info(
                "WS shards ready (%d/%d) at ws_ready_ms=%d; starting REST backfill",
                self._ws.shards_connected,
                self._ws.shards_total,
                ws_ready_ms,
            )

            bg_tasks = [
                asyncio.create_task(self._lag_probe_loop(), name="lag-probe"),
                asyncio.create_task(self._health_log_loop(), name="health-log"),
                asyncio.create_task(self._flush_loop(), name="flush-loop"),
                asyncio.create_task(self._context_flush_loop(), name="context-flush"),
                asyncio.create_task(self._oi_funding_loop(), name="oi-funding"),
                asyncio.create_task(self._prune_loop(), name="prune-loop"),
                asyncio.create_task(self._layer_b_focus_loop(), name="layer-b-focus"),
            ]

            if duration_s is not None and duration_s > 0:
                bg_tasks.append(
                    asyncio.create_task(self._stop_after(duration_s), name="stop-timer")
                )

            await self._run_backfill(ws_ready_ms)

            if not self._stop_evt.is_set():
                buffered = self._ws_candle_buffer
                self._ws_candle_buffer = []
                self._backfill_complete = True
                if buffered:
                    self._candles_written += write_candles(self._writer, buffered)
                    LOGGER.info("Drained %d buffered WS candles after backfill", len(buffered))
                pruned = prune_candles_window(self._writer, self._cfg.bar_limits)
                aux_pruned = prune_auxiliary_tables(self._writer, int(time.time() * 1000))
                LOGGER.info(
                    "Backfill complete (total candles written=%d, pruned=%d, aux_pruned=%d)",
                    self._candles_written,
                    pruned,
                    aux_pruned,
                )

            await self._stop_evt.wait()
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
            self._flush_pending_writes()
            self._writer.close()
            LOGGER.info("CollectorService stopped cleanly")

    def request_stop(self) -> None:
        self._stop_evt.set()

    async def _stop_after(self, duration_s: float) -> None:
        await asyncio.sleep(duration_s)
        LOGGER.info("Reached configured duration_s=%.1f; stopping collector", duration_s)
        self._stop_evt.set()

    async def _run_backfill(self, ws_ready_ms: int) -> None:
        sem = asyncio.Semaphore(max(self._cfg.collector.backfill_concurrency, 1))
        tfs = self._cfg.collector.timeframes
        existing = get_candle_series_state(self._writer)
        total_jobs = len(self._instruments) * len(tfs)
        done_jobs = 0
        skipped_jobs = 0
        pending_batch: list[Candle] = []

        async def _worker(inst: Instrument, tf: Timeframe) -> None:
            nonlocal done_jobs, skipped_jobs
            if self._stop_evt.is_set():
                return
            target_limit = self._cfg.bar_limits[tf]
            tf_ms = TF_MS[tf]
            fetch_limit = target_limit
            prev_state = existing.get((inst.symbol, tf))
            if prev_state is not None:
                cnt, max_ts = prev_state
                missing = int(max((ws_ready_ms - max_ts) // tf_ms, 0))
                if cnt >= target_limit - 2 and missing == 0:
                    skipped_jobs += 1
                    done_jobs += 1
                    return
                if cnt >= target_limit - 2 and missing < target_limit:
                    fetch_limit = min(missing + 3, target_limit)

            async with sem:
                if self._stop_evt.is_set():
                    return
                try:
                    candles, _gaps = await self._rest.fetch_klines_window(
                        symbol=inst.symbol,
                        exchange_id=inst.exchange_id,
                        tf=tf,
                        limit=fetch_limit,
                        end_ms=ws_ready_ms,
                    )
                    if candles:
                        pending_batch.extend(candles)
                        if len(pending_batch) >= 5_000:
                            batch = pending_batch[:]
                            pending_batch.clear()
                            self._candles_written += write_candles(self._writer, batch)
                except Exception as exc:
                    LOGGER.warning("Backfill failed for %s %s: %s", inst.symbol, tf, exc)
                finally:
                    done_jobs += 1
                    if done_jobs % 300 == 0 or done_jobs == total_jobs:
                        LOGGER.info(
                            "Backfill progress: %d/%d series (skipped=%d)",
                            done_jobs,
                            total_jobs,
                            skipped_jobs,
                        )

        tasks = [
            asyncio.create_task(_worker(inst, tf))
            for inst in self._instruments
            for tf in tfs
        ]
        try:
            await asyncio.gather(*tasks)
        except asyncio.CancelledError:
            for t in tasks:
                t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            raise
        if pending_batch:
            self._candles_written += write_candles(self._writer, pending_batch)
            pending_batch.clear()

    async def _flush_loop(self) -> None:
        interval = self._cfg.collector.candle_flush_interval_s
        while not self._stop_evt.is_set():
            await asyncio.sleep(interval)
            self._flush_pending_writes()

    def _flush_pending_writes(self) -> None:
        if self._live_candles:
            batch = self._live_candles
            self._live_candles = []
            self._candles_written += write_candles(self._writer, batch)
            if self._backfill_complete:
                plans_n, alerts_n = self._signals.process_closed_candles(batch, self._inst_map)
                if plans_n > 0 or alerts_n > 0:
                    LOGGER.info("SignalEngine emitted plans=%d alerts=%d", plans_n, alerts_n)
        if self._force_orders:
            fo_batch = self._force_orders
            self._force_orders = []
            self._force_orders_written += write_force_orders(self._writer, fo_batch)

    async def _layer_b_focus_loop(self) -> None:
        focus_sym = self._ob_worker.read_ui_focus_symbol() or "BTC/USDT:USDT"
        inst = self._inst_map.get(focus_sym)
        if inst is None and self._instruments:
            inst = self._instruments[0]
        if inst is None:
            return
        await self._ob_worker.run_for_symbols([inst.exchange_id])

    async def _context_flush_loop(self) -> None:
        interval = self._cfg.collector.context_flush_interval_s
        while not self._stop_evt.is_set():
            await asyncio.sleep(interval)
            if not self._latest_tickers:
                continue
            write_ticker_snapshots(self._writer, list(self._latest_tickers.values()))

    async def _oi_funding_loop(self) -> None:
        interval = self._cfg.collector.oi_poll_interval_s
        max_syms = self._cfg.collector.oi_batch_max_symbols
        while not self._stop_evt.is_set():
            started = time.monotonic()
            try:
                funding_map = await self._rest.fetch_funding_rates_bulk()
                if funding_map:
                    write_oi_funding(self._writer, list(funding_map.values()))

                targets = self._instruments[:max_syms]
                oi_batch: list[OiFundingPoint] = []
                for inst in targets:
                    if self._stop_evt.is_set():
                        break
                    f_pt = funding_map.get(inst.symbol)
                    snap = self._latest_tickers.get(inst.symbol)
                    mark_p = (
                        f_pt.mark_price
                        if f_pt is not None and f_pt.mark_price > 0
                        else (snap.mark_price if snap is not None else 0.0)
                    )
                    pt = await self._rest.fetch_open_interest_symbol(
                        inst.symbol,
                        mark_price=mark_p,
                        funding_rate=f_pt.funding_rate if f_pt is not None else 0.0,
                        index_price=f_pt.index_price if f_pt is not None else 0.0,
                        next_funding_ts=f_pt.next_funding_ts if f_pt is not None else 0,
                    )
                    if pt is not None:
                        oi_batch.append(pt)
                        if len(oi_batch) >= 25:
                            self._oi_points_written += write_oi_funding(self._writer, oi_batch)
                            oi_batch.clear()
                if oi_batch:
                    self._oi_points_written += write_oi_funding(self._writer, oi_batch)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                LOGGER.warning("OI/funding poll cycle error: %s", exc)

            elapsed = time.monotonic() - started
            await asyncio.sleep(max(interval - elapsed, 5.0))

    async def _prune_loop(self) -> None:
        interval = self._cfg.collector.prune_interval_s
        while not self._stop_evt.is_set():
            await asyncio.sleep(interval)
            if self._backfill_complete:
                deleted = prune_candles_window(self._writer, self._cfg.bar_limits)
                aux_del = prune_auxiliary_tables(self._writer, int(time.time() * 1000))
                if deleted > 0 or aux_del > 0:
                    LOGGER.info("Pruned candles=%d aux_rows=%d", deleted, aux_del)

    async def _lag_probe_loop(self) -> None:
        probe_s = 0.1
        while not self._stop_evt.is_set():
            t0 = time.perf_counter()
            await asyncio.sleep(probe_s)
            lag_ms = max((time.perf_counter() - t0 - probe_s) * 1000.0, 0.0)
            self._lag_samples_ms.append(lag_ms)

    async def _health_log_loop(self) -> None:
        interval = self._cfg.collector.health_log_interval_s
        while not self._stop_evt.is_set():
            await asyncio.sleep(interval)
            h = self.health_snapshot()
            LOGGER.info(
                "HEALTH symbols=%d(bingx=%d) ws=%d/%d backfill=%s "
                "candles=%d oi=%d force_orders=%d cpu=%.2f%% lag_p95=%.2fms",
                h["symbols_total"],
                h["symbols_bingx"],
                h["ws_shards_connected"],
                h["ws_shards_total"],
                h["backfill_complete"],
                h["candles_written"],
                h["oi_points_written"],
                h["force_orders_written"],
                h["cpu_pct"],
                h["loop_lag_p95_ms"],
            )
