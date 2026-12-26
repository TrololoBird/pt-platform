"""Layer A & B pt-collector service: WS buffering, REST backfill, OI/funding, signals, telemetry."""

from __future__ import annotations

import asyncio
import contextlib
import gc
import hashlib
import logging
import multiprocessing
import os
import resource
import sqlite3
import time
from collections import deque
from collections.abc import Sequence
from concurrent.futures import ProcessPoolExecutor
from typing import Any

import ccxt.async_support as ccxt_async

from pt_platform.collector.backfill import (
    BinanceRestBackfill,
    BinanceSpotBackfill,
    OiRotation,
    cached_bingx_catalog,
    heal_reconnected_series,
    parse_reconnected_kline_series,
    run_initial_backfill,
    run_oi_funding_cycle,
    run_spot_1d_backfill,
)
from pt_platform.collector.binance_ws import BinanceMarketWS
from pt_platform.collector.close_batch import PRIORITY, CloseBatch, CloseTiming, QueueItem
from pt_platform.collector.external_feeds import refresh_external_feeds
from pt_platform.collector.orderbook_worker import OrderBookWorker
from pt_platform.collector.scanners import publish_spot, refresh_futures
from pt_platform.collector.signal_tracker import track_signals
from pt_platform.config import (
    PlatformConfig,
    capture_build_info,
    is_symbol_in_monitoring_denylist,
    monitoring_denylist_age_days,
)
from pt_platform.core.json_codec import JSONDecodeError, dumps_str, loads
from pt_platform.core.types import (
    TF_MS,
    Candle,
    CollectorHealthDict,
    DecisionTraceRecord,
    DecisionVerdict,
    ForceOrderEvent,
    Instrument,
    SpotInstrument,
    TickerSnapshot,
    Timeframe,
)
from pt_platform.indicators.common import OHLCVArrays
from pt_platform.indicators.disbalance_zones import compute_disbalance_zones
from pt_platform.indicators.neon_channel import compute_neon_channel
from pt_platform.indicators.reversal_zones import compute_reversal_zones
from pt_platform.storage.db import DBWriter
from pt_platform.storage.market_store import (
    CANONICAL_CALC_WINDOW,
    load_median_5m_quote_volume,
    load_pending_evaluations,
    load_spot_market_snapshot,
    prune_auxiliary_tables,
    prune_candles_for_tf,
    record_eval_failure,
    registered_zones,
    write_alert,
    write_candles,
    write_collector_health,
    write_instruments,
    write_latest_quotes_tickers,
    write_ticker_snapshots,
)
from pt_platform.storage.schemas import MARKET_SCHEMA_SQL, migrate_market_schema
from pt_platform.storage.structural_zones import prune_terminal_structural_zones
from pt_platform.strategies.btc_context import btc_context
from pt_platform.strategies.common import (
    RejectionFunnel,
    StrategyPolicy,
    build_indicator_facts_and_metrics,
    publish_trade_plan_and_alert,
)
from pt_platform.strategies.higher_timeframes import HigherTimeframes
from pt_platform.strategies.profile_strategy import evaluate_profile_strategy_detailed

LOGGER = logging.getLogger("pt_platform.collector.service")

_MAX_STARTUP_CANDLES = 50_000
_MAX_PENDING_CANDLES = 20_000
_MAX_PENDING_FORCE_ORDERS = 10_000
_HEAL_RETRY_S = 15.0
_MAX_HEAL_QUEUE = 64
_SIGNAL_CHUNK_SIZE = 24
_MAX_EVAL_ATTEMPTS = 3
_STALL_PENDING_THRESHOLD = 50
_STALL_DURATION_S = 120.0


def _alert_id(module: str, symbol: str, tf: str, bar_ts: int, tag: str) -> str:
    raw = f"{module}|{symbol}|{tf}|{bar_ts}|{tag}".encode()
    return hashlib.sha256(raw).hexdigest()[:24]


class CollectorTelemetry:
    """Tracks event-loop lag (p95 & max), GC pauses, CPU %, WAL checkpoint, degraded reasons."""

    def __init__(self) -> None:
        self._lag_samples_ms: deque[float] = deque(maxlen=600)
        self._gc_pause_max_ms: float = 0.0
        self._gc_start_mono: float = 0.0
        self._gc_cb_installed: bool = False
        self._last_cpu_time = self._process_cpu_time()
        self._last_wall_time = time.monotonic()
        self.wal_checkpoint: tuple[int, int, int] = (0, 0, 0)
        self.degraded_reasons: set[str] = set()
        self.runtime_errors: dict[str, int] = {}

    @property
    def degraded(self) -> bool:
        return bool(self.degraded_reasons)

    def add_degraded(self, reason: str) -> None:
        self.degraded_reasons.add(reason)

    def clear_degraded(self, reason: str) -> None:
        self.degraded_reasons.discard(reason)

    def _on_gc(self, phase: str, _info: dict[str, Any]) -> None:
        if phase == "start":
            self._gc_start_mono = time.perf_counter()
        elif phase == "stop" and self._gc_start_mono > 0.0:
            pause_ms = (time.perf_counter() - self._gc_start_mono) * 1000.0
            if pause_ms > self._gc_pause_max_ms:
                self._gc_pause_max_ms = pause_ms

    def install_gc_hook(self) -> None:
        if not self._gc_cb_installed:
            gc.callbacks.append(self._on_gc)
            self._gc_cb_installed = True

    def uninstall_gc_hook(self) -> None:
        if self._gc_cb_installed and self._on_gc in gc.callbacks:
            gc.callbacks.remove(self._on_gc)
            self._gc_cb_installed = False

    def record_error(self, key: str) -> None:
        self.runtime_errors[key] = self.runtime_errors.get(key, 0) + 1

    def record_lag_ms(self, lag_ms: float) -> None:
        self._lag_samples_ms.append(max(lag_ms, 0.0))

    @property
    def gc_pause_max_ms(self) -> float:
        return self._gc_pause_max_ms

    def loop_lag_p95_ms(self) -> float:
        if not self._lag_samples_ms:
            return 0.0
        ordered = sorted(self._lag_samples_ms)
        idx = min(int(0.95 * (len(ordered) - 1)), len(ordered) - 1)
        return ordered[idx]

    def loop_lag_max_ms(self) -> float:
        return max(self._lag_samples_ms) if self._lag_samples_ms else 0.0

    @staticmethod
    def _process_cpu_time() -> float:
        usage = resource.getrusage(resource.RUSAGE_SELF)
        return usage.ru_utime + usage.ru_stime

    def sample_cpu_pct(self) -> float:
        now_wall = time.monotonic()
        now_cpu = self._process_cpu_time()
        dt = max(now_wall - self._last_wall_time, 1e-6)
        dcpu = max(now_cpu - self._last_cpu_time, 0.0)
        self._last_wall_time = now_wall
        self._last_cpu_time = now_cpu
        return (dcpu / dt) * 100.0


class CollectorService:
    """Sole writer to data/market.db: collects full-market candles, tickers, OI, and signals."""

    def __init__(self, config: PlatformConfig) -> None:
        self._cfg = config
        busy_ms = config.collector.sqlite_busy_timeout_ms
        self._writer = DBWriter(config.dbs.market_db, busy_timeout_ms=busy_ms)
        self._rest = BinanceRestBackfill(oi_requests_per_sec=config.collector.oi_requests_per_sec)
        self._spot_rest = BinanceSpotBackfill()
        self._ws: BinanceMarketWS | None = None
        self._instruments: list[Instrument] = []
        self._spot_instruments: list[SpotInstrument] = []
        self._spot_1d_ready = False
        self._tf_last_close_ms: dict[str, int] = {}
        self._tf_batch_state: dict[str, dict[str, int]] = {}
        self._tf_ready_symbols: dict[str, tuple[int, set[str]]] = {}
        self._incomplete_eval_bars: dict[tuple[str, str, int], Candle] = {}
        self._eval_queue: asyncio.PriorityQueue[QueueItem] = asyncio.PriorityQueue()
        self._close_timing = CloseTiming()
        self._prepare_next: set[tuple[str, Timeframe]] = set()
        self._batch = CloseBatch()
        self._analysis = ProcessPoolExecutor(
            max_workers=1, mp_context=multiprocessing.get_context("spawn")
        )
        self._scanner_refresh: set[tuple[str, Timeframe]] = set()
        self._flushed_quote_ts: dict[str, tuple[int, int]] = {}
        self._inst_map: dict[str, Instrument] = {}
        self._ex_id_to_inst: dict[str, Instrument] = {}

        self._policy = StrategyPolicy(
            max_stop_pct=config.execution.effective_max_stop_pct,
            min_stop_pct=config.execution.min_stop_pct,
            enable_setup2_range=config.execution.enable_setup2_range,
            setup2_min_rr=config.execution.setup2_min_rr,
            setup2_enforce_first_touch_side=config.execution.setup2_enforce_first_touch_side,
            enable_pp_early=config.execution.enable_pp_early,
            enable_mtf_retest_entry=config.execution.enable_mtf_retest_entry,
            enable_multi_order_grid=config.execution.enable_multi_order_grid,
            cancel_unfilled_grid_on_be=config.execution.cancel_unfilled_grid_on_be,
            grid_weighting_mode=config.execution.grid_weighting_mode,
        )
        self._btc_context: dict[str, dict[str, Any]] = {}
        self._higher = HigherTimeframes(self._writer)
        self._funnel = RejectionFunnel()

        self._ob_worker = OrderBookWorker(
            ws_public_url=config.collector.ws_public_url,
            ws_market_url=config.collector.ws_market_url,
            delivery_db_path=config.dbs.delivery_db,
            max_symbols=4,
        )
        self._backfill_ready = asyncio.Event()
        self._stop_evt = asyncio.Event()
        self._telemetry = CollectorTelemetry()
        self._build_info = capture_build_info(config.base_dir)

        self._ws_candle_buffer: list[Candle] = []
        self._live_candles: list[Candle] = []
        self._force_orders: list[ForceOrderEvent] = []
        self._latest_tickers: dict[str, TickerSnapshot] = {}
        self._unhealed_series: set[tuple[str, Timeframe]] = set()
        self._last_closed_open_ts: dict[tuple[str, Timeframe], int] = {}
        self._disconnect_watermark: dict[tuple[str, Timeframe], int] = {}
        self._heal_attempts: dict[tuple[str, Timeframe], int] = {}
        self._heal_next_retry: dict[tuple[str, Timeframe], float] = {}
        self._blocked_evals: dict[tuple[str, Timeframe], list[QueueItem]] = {}
        self._next_blocked_retry_s = 0.0
        self._heal_queue: asyncio.Queue[list[tuple[str, Timeframe]]] = asyncio.Queue(
            maxsize=_MAX_HEAL_QUEUE
        )

        self._candles_written = 0
        self._candles_overflow_dropped = 0
        self._force_orders_written = 0
        self._force_orders_dropped = 0
        self._write_errors = 0
        self._write_dropped_candles = 0
        self._write_dropped_force_orders = 0
        self._oi_points_written = 0
        self._oi_errors = 0
        self._worker_errors = 0
        self._dead_letter_count = 0
        self._last_chunk_failures = 0
        self._eval_stall_since_s = 0.0
        self._last_pending_count = 0
        self._last_completed_evals = 0
        self._eval_error_streak = 0
        self._eval_inflight_task: asyncio.Task[Any] | None = None

    def health_snapshot(self) -> CollectorHealthDict:
        now_ms = int(time.time() * 1000)
        busy, log_frames, ckpt_frames = self._telemetry.wal_checkpoint
        return CollectorHealthDict(
            symbols_total=len(self._instruments),
            symbols_bingx=sum(1 for inst in self._instruments if inst.tradable_on_bingx),
            ws_shards_connected=self._ws.shards_connected if self._ws is not None else 0,
            ws_shards_total=self._ws.shards_total if self._ws is not None else 0,
            ws_reconnects=self._ws.reconnect_count if self._ws is not None else 0,
            candles_written=self._candles_written,
            force_orders_written=self._force_orders_written,
            force_orders_dropped=self._force_orders_dropped,
            oi_points_written=self._oi_points_written,
            oi_errors=self._oi_errors,
            cpu_pct=round(self._telemetry.sample_cpu_pct(), 2),
            loop_lag_p95_ms=round(self._telemetry.loop_lag_p95_ms(), 2),
            loop_lag_max_ms=round(self._telemetry.loop_lag_max_ms(), 2),
            gc_pause_max_ms=round(self._telemetry.gc_pause_max_ms, 2),
            last_exchange_event_ms=self._ws.last_exchange_event_ms if self._ws is not None else 0,
            backfill_complete=self._backfill_ready.is_set(),
            degraded=self._telemetry.degraded,
            degraded_reasons=sorted(self._telemetry.degraded_reasons),
            wal_busy=busy,
            wal_log=log_frames,
            wal_checkpointed=ckpt_frames,
            runtime_errors=dict(self._telemetry.runtime_errors),
            channel_ages_ms=self._ws.channel_ages_ms(now_ms) if self._ws is not None else {},
            orderbook_status=self._ob_worker.status_snapshot(),
            spot_1d_ready=self._spot_1d_ready,
            spot_symbols_total=len(self._spot_instruments),
            tf_last_close_ms=dict(self._tf_last_close_ms),
            close_metrics=self._close_timing.snapshot(len(self._incomplete_eval_bars)),
            tf_batch_state={k: dict(v) for k, v in self._tf_batch_state.items()},
            build_info=dict(self._build_info),
            worker_errors=self._worker_errors,
            dead_letter_count=self._dead_letter_count,
            pending_evaluations=len(self._incomplete_eval_bars),
        )

    def _enqueue_heal(self, series: list[tuple[str, Timeframe]]) -> None:
        if not series:
            return
        for pair in series:
            self._unhealed_series.add(pair)
        self._telemetry.add_degraded("unhealed_series")
        try:
            self._heal_queue.put_nowait(series)
        except asyncio.QueueFull:
            self._telemetry.record_error("heal_queue_full")
            LOGGER.warning("Heal queue full; %d series remain marked unhealed", len(series))

    def _on_closed_candle(self, candle: Candle) -> None:
        if not candle.is_closed:
            return
        pair = (candle.symbol, candle.tf)
        prev_open = self._last_closed_open_ts.get(pair, -1)
        if prev_open >= 0 and candle.open_ts > prev_open + TF_MS[candle.tf]:
            self._disconnect_watermark.setdefault(pair, prev_open)
            self._enqueue_heal([pair])
        if candle.open_ts > prev_open:
            self._last_closed_open_ts[pair] = candle.open_ts
        self._close_timing.received(candle, int(time.time() * 1000))
        if not self._backfill_ready.is_set():
            self._ws_candle_buffer.append(candle)
            if len(self._ws_candle_buffer) > _MAX_STARTUP_CANDLES:
                dropped = self._ws_candle_buffer[:-_MAX_STARTUP_CANDLES]
                del self._ws_candle_buffer[:-_MAX_STARTUP_CANDLES]
                self._telemetry.record_error("startup_buffer_overflow")
                self._enqueue_heal(list({(c.symbol, c.tf) for c in dropped}))
        else:
            self._live_candles.append(candle)
            if len(self._live_candles) > _MAX_PENDING_CANDLES:
                excess = len(self._live_candles) - _MAX_PENDING_CANDLES
                dropped = self._live_candles[:excess]
                del self._live_candles[:excess]
                self._candles_overflow_dropped += excess
                self._telemetry.record_error("candle_buffer_overflow")
                self._enqueue_heal(list({(c.symbol, c.tf) for c in dropped}))

    def _on_ticker_update(self, snap: TickerSnapshot) -> None:
        self._latest_tickers[snap.symbol] = snap

    def _on_force_order(self, event: ForceOrderEvent) -> None:
        self._force_orders.append(event)
        if len(self._force_orders) > _MAX_PENDING_FORCE_ORDERS:
            excess = len(self._force_orders) - _MAX_PENDING_FORCE_ORDERS
            del self._force_orders[:excess]
            self._force_orders_dropped += excess
            self._telemetry.record_error("force_order_buffer_overflow")

    def _on_subscribe_error(self, shard_id: int, _err: Any) -> None:
        self._telemetry.record_error("ws_subscribe")
        self._telemetry.add_degraded("ws_subscribe_error")
        LOGGER.warning("WS shard %d subscribe error recorded", shard_id)

    def _on_shard_disconnected(self, shard_id: int, streams: list[str]) -> None:
        affected = parse_reconnected_kline_series(streams, self._ex_id_to_inst)
        for pair in affected:
            self._unhealed_series.add(pair)
            wm = self._last_closed_open_ts.get(pair)
            if wm is not None:
                self._disconnect_watermark.setdefault(pair, wm)
        if affected:
            self._telemetry.add_degraded("ws_shard_disconnected")
            LOGGER.info(
                "WS shard %d disconnected; marked %d series unhealed", shard_id, len(affected)
            )

    def _on_all_shards_connected(self) -> None:
        self._telemetry.clear_degraded("ws_subscribe_error")
        self._telemetry.clear_degraded("ws_shard_disconnected")
        self._telemetry.clear_degraded("ws_initial_ack_timeout")

    def _on_shard_reconnected(self, shard_id: int, streams: list[str]) -> None:
        affected = parse_reconnected_kline_series(streams, self._ex_id_to_inst)
        if affected:
            LOGGER.info("WS shard %d reconnected; healing %d series", shard_id, len(affected))
            self._enqueue_heal(affected)
        if self._ws is not None and self._ws.shards_connected >= self._ws.shards_total:
            self._on_all_shards_connected()

    async def run(self, *, duration_s: float | None = None) -> None:
        """Start collector, supervise background tasks from launch, and run zero-gap backfill."""
        await asyncio.to_thread(
            self._writer.init_schema, MARKET_SCHEMA_SQL, migrate_fn=migrate_market_schema
        )
        self._telemetry.install_gc_hook()
        denylist_age = monitoring_denylist_age_days(
            self._cfg.execution.monitoring_denylist_updated_at
        )
        if denylist_age is None or denylist_age > 14:
            age_label = "unknown" if denylist_age is None else f"{denylist_age} > 14"
            LOGGER.warning(
                "monitoring_denylist is stale (updated_at=%r age_days=%s); review denylist",
                self._cfg.execution.monitoring_denylist_updated_at,
                age_label,
            )
        bg_tasks: list[asyncio.Task[None]] = []
        try:
            catalog = await asyncio.to_thread(cached_bingx_catalog, self._writer)
            self._instruments = await self._rest.discover_instruments(
                catalog,
                refresh=os.environ.get("PT_BINGX_CATALOG_OFFLINE") != "1",
                monitoring_denylist=(
                    self._cfg.execution.monitoring_denylist
                    if self._cfg.execution.delisting_filter_enabled
                    else ()
                ),
            )
            self._inst_map = {inst.symbol: inst for inst in self._instruments}
            self._ex_id_to_inst = {inst.exchange_id.upper(): inst for inst in self._instruments}
            await asyncio.to_thread(write_instruments, self._writer, self._instruments)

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
                on_shard_disconnected=self._on_shard_disconnected,
                on_subscribe_error=self._on_subscribe_error,
                on_all_shards_connected=self._on_all_shards_connected,
                on_invalid_candle=lambda sym, tf: self._enqueue_heal([(sym, tf)]),
            )

            await self._ws.start()
            all_acked = await self._ws.wait_connected(timeout_s=35.0)
            if not all_acked:
                self._telemetry.add_degraded("ws_initial_ack_timeout")
                self._telemetry.record_error("ws_initial_ack_timeout")
                unacked = parse_reconnected_kline_series(
                    self._ws.unacked_shard_streams(), self._ex_id_to_inst
                )
                self._enqueue_heal(unacked)
            ws_ready_ms = await self._rest.exchange_time()
            LOGGER.info(
                "WS shards ACKed (%d/%d) at %d; starting supervised loops + backfill",
                self._ws.shards_connected,
                self._ws.shards_total,
                ws_ready_ms,
            )

            bg_tasks = [
                asyncio.create_task(self._lag_probe_loop(), name="lag-probe"),
                asyncio.create_task(self._health_log_loop(), name="health-log"),
                asyncio.create_task(self._flush_loop(), name="flush-loop"),
                asyncio.create_task(self._evaluation_loop(), name="closed-bar-evaluation"),
                asyncio.create_task(self._scanner_refresh_loop(), name="scanner-refresh"),
                asyncio.create_task(self._latest_quotes_flush_loop(), name="latest-quotes-flush"),
                asyncio.create_task(self._context_flush_loop(), name="context-flush"),
                asyncio.create_task(self._oi_funding_loop(), name="oi-funding"),
                asyncio.create_task(self._prune_loop(), name="prune-loop"),
                asyncio.create_task(self._layer_b_focus_loop(), name="layer-b-focus"),
                asyncio.create_task(self._reconnect_heal_loop(), name="reconnect-heal"),
                asyncio.create_task(self._spot_1d_loop(), name="spot-1d-loop"),
                asyncio.create_task(self._external_feeds_loop(), name="external-feeds"),
            ]
            if duration_s is not None and duration_s > 0:
                bg_tasks.append(
                    asyncio.create_task(self._stop_after(duration_s), name="stop-timer")
                )

            # Supervise background tasks even during initial backfill
            backfill_task = asyncio.create_task(
                run_initial_backfill(
                    rest=self._rest,
                    writer=self._writer,
                    instruments=self._instruments,
                    timeframes=self._cfg.collector.timeframes,
                    bar_limits=self._cfg.bar_limits,
                    concurrency=self._cfg.collector.backfill_concurrency,
                    ws_ready_ms=ws_ready_ms,
                    stop_evt=self._stop_evt,
                    on_error=self._telemetry.record_error,
                ),
                name="initial-backfill",
            )
            stop_task = asyncio.create_task(self._stop_evt.wait(), name="stop-wait")
            try:
                while not backfill_task.done() and not stop_task.done():
                    done, _ = await asyncio.wait(
                        [*bg_tasks, backfill_task, stop_task],
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    for t in done:
                        if t in (backfill_task, stop_task):
                            continue
                        exc = t.exception()
                        if exc is not None:
                            self._raise_task_crash(t, exc)
                if backfill_task.done() and not backfill_task.cancelled():
                    written, failed = backfill_task.result()
                    self._candles_written += written
                    if failed:
                        self._enqueue_heal(failed)
                else:
                    backfill_task.cancel()
                    await asyncio.gather(backfill_task, return_exceptions=True)

                if not self._stop_evt.is_set():
                    seeded = await asyncio.to_thread(
                        self._catchup_track_signals_sync, ws_ready_ms
                    )
                    LOGGER.info("Signal outcome catch-up: %d published plans added", seeded)
                    # Transfer on the event loop without an await so no WS closes are stranded.
                    self._live_candles.extend(self._ws_candle_buffer)
                    self._ws_candle_buffer.clear()
                    self._scanner_refresh.update(
                        (inst.symbol, tf)
                        for inst in self._instruments
                        if inst.is_active
                        for tf in self._cfg.collector.timeframes
                    )
                    self._backfill_ready.set()
                    await self._run_chunked_prune()
                    await asyncio.to_thread(self._persist_health)
                    LOGGER.info(
                        "Backfill complete (candles=%d, wal=%s)",
                        self._candles_written,
                        self._telemetry.wal_checkpoint,
                    )

                while not stop_task.done():
                    done, _ = await asyncio.wait(
                        [*bg_tasks, stop_task],
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    for t in done:
                        if t is stop_task:
                            continue
                        exc = t.exception()
                        if exc is not None:
                            self._raise_task_crash(t, exc)
            finally:
                stop_task.cancel()
                await asyncio.gather(stop_task, return_exceptions=True)
        finally:
            self._stop_evt.set()
            for task in bg_tasks:
                task.cancel()
            if bg_tasks:
                await asyncio.gather(*bg_tasks, return_exceptions=True)
            if self._eval_inflight_task is not None and not self._eval_inflight_task.done():
                await asyncio.gather(self._eval_inflight_task, return_exceptions=True)
            if self._ws is not None:
                await self._ws.stop()
            self._ob_worker.close()
            await self._rest.close()
            await self._spot_rest.close()
            try:
                if self._backfill_ready.is_set():
                    self._live_candles.extend(self._ws_candle_buffer)
                self._ws_candle_buffer.clear()
                await asyncio.wait_for(self._flush_pending_writes(), timeout=10.0)
                await asyncio.to_thread(self._persist_health)
            except (sqlite3.Error, OSError, RuntimeError) as exc:
                LOGGER.warning("Final flush error during shutdown: %s", exc)
            self._telemetry.uninstall_gc_hook()
            await asyncio.to_thread(self._analysis.shutdown, cancel_futures=True)
            self._writer.close()
            LOGGER.info("CollectorService stopped cleanly")

    def _raise_task_crash(self, task: asyncio.Task[Any], exc: BaseException) -> None:
        LOGGER.error("Critical collector task %s crashed: %s", task.get_name(), exc)
        self._telemetry.add_degraded(f"task_{task.get_name()}")
        self._telemetry.record_error(f"task_{task.get_name()}")
        self._persist_health()
        raise exc

    def request_stop(self) -> None:
        self._stop_evt.set()

    async def _stop_after(self, duration_s: float) -> None:
        await asyncio.sleep(duration_s)
        LOGGER.info("Reached configured duration_s=%.1f; stopping collector", duration_s)
        self._stop_evt.set()

    async def _reconnect_heal_loop(self) -> None:
        while not self._stop_evt.is_set():
            now_s = time.monotonic()
            due_retries = [
                pair
                for pair in self._unhealed_series
                if self._heal_next_retry.get(pair, 0.0) <= now_s
            ]
            timeout_s = _HEAL_RETRY_S
            if self._unhealed_series and not due_retries:
                next_due = min(
                    self._heal_next_retry.get(p, now_s + _HEAL_RETRY_S)
                    for p in self._unhealed_series
                )
                timeout_s = max(0.005, min(next_due - now_s, _HEAL_RETRY_S))
            queued: list[tuple[str, Timeframe]] = []
            with contextlib.suppress(TimeoutError):
                queued = await asyncio.wait_for(self._heal_queue.get(), timeout=timeout_s)
            now_s = time.monotonic()
            due_retries = [
                pair
                for pair in self._unhealed_series
                if self._heal_next_retry.get(pair, 0.0) <= now_s
            ]
            series_list = list(dict.fromkeys([*queued, *due_retries]))
            if not series_list:
                continue
            healed_max_close = 0

            def _on_healed_closes(candles: Sequence[Candle]) -> None:
                nonlocal healed_max_close
                for c in candles:
                    if c.close_ts > healed_max_close:
                        healed_max_close = c.close_ts
                self._enqueue_evaluations(candles)

            try:
                healed = await heal_reconnected_series(
                    rest=self._rest,
                    writer=self._writer,
                    inst_map=self._inst_map,
                    bar_limits=self._cfg.bar_limits,
                    series_list=series_list,
                    unhealed_series=self._unhealed_series,
                    queue_new_closes=self._backfill_ready.is_set(),
                    on_new_closes=_on_healed_closes,
                    concurrency=max(self._cfg.collector.backfill_concurrency // 2, 2),
                    on_error=self._telemetry.record_error,
                    queue_after_ts=self._disconnect_watermark,
                )
            except Exception:
                self._telemetry.record_error("reconnect_heal")
                LOGGER.exception("Reconnect batch failed, retaining series for retry")
                for pair in series_list:
                    attempts = self._heal_attempts.get(pair, 0) + 1
                    self._heal_attempts[pair] = attempts
                    self._heal_next_retry[pair] = time.monotonic() + min(
                        _HEAL_RETRY_S * (2 ** (attempts - 1)), max(300.0, _HEAL_RETRY_S)
                    )
                continue
            cleared_syms: set[str] = set()
            healed_pairs: list[tuple[str, Timeframe]] = []
            for pair in series_list:
                if pair not in self._unhealed_series:
                    self._disconnect_watermark.pop(pair, None)
                    self._heal_attempts.pop(pair, None)
                    self._heal_next_retry.pop(pair, None)
                    cleared_syms.add(pair[0])
                    healed_pairs.append(pair)
                else:
                    attempts = self._heal_attempts.get(pair, 0) + 1
                    self._heal_attempts[pair] = attempts
                    self._heal_next_retry[pair] = time.monotonic() + min(
                        _HEAL_RETRY_S * (2 ** (attempts - 1)), max(300.0, _HEAL_RETRY_S)
                    )
            if healed > 0 and healed_pairs:
                await asyncio.to_thread(self._invalidate_healed_htf, healed_pairs)
            if cleared_syms:
                self._release_blocked_evals(symbols=cleared_syms)
            self._candles_written += healed
            if healed > 0:
                self._scanner_refresh.update(series_list)
                if self._backfill_ready.is_set():
                    track_syms = {sym for sym, _ in series_list} - {
                        sym for sym, _ in self._unhealed_series
                    }
                    track_now = max(
                        self._ws.last_exchange_event_ms if self._ws else 0, healed_max_close
                    )
                    if track_syms and track_now > 0:
                        await asyncio.to_thread(
                            track_signals,
                            self._writer,
                            self._policy,
                            now_ms=track_now,
                            symbols=track_syms,
                        )
            if not self._unhealed_series:
                self._telemetry.clear_degraded("unhealed_series")

    def _invalidate_healed_htf(self, pairs: Sequence[tuple[str, Timeframe]]) -> None:
        for sym, tf in pairs:
            if tf in ("1h", "4h", "1d"):
                self._higher.invalidate(sym, tf)

    def _release_blocked_evals(self, *, symbols: set[str] | None = None) -> None:
        keys = (
            [k for k in self._blocked_evals if k[0] in symbols]
            if symbols is not None
            else list(self._blocked_evals)
        )
        for key in keys:
            if key in self._unhealed_series:
                continue
            sym, tf = key
            if any(s == sym and TF_MS[h] > TF_MS[tf] for s, h in self._unhealed_series):
                continue
            for item in self._blocked_evals.pop(key, ()):
                if item[-1] in self._incomplete_eval_bars:
                    self._eval_queue.put_nowait(item)

    async def _scanner_refresh_loop(self) -> None:
        """Compute startup and healed snapshots, leaving live closes to the signal loop."""
        while not self._stop_evt.is_set():
            if not self._backfill_ready.is_set() or not self._scanner_refresh:
                await asyncio.sleep(1)
                continue
            pending = {(sym, tf) for sym, tf, _ in self._incomplete_eval_bars}
            ready = self._scanner_refresh.difference(self._unhealed_series, pending)
            if not ready:
                await asyncio.sleep(1)
                continue
            chunk = list(ready)[:_SIGNAL_CHUNK_SIZE]
            self._scanner_refresh.difference_update(chunk)
            try:
                bars = await asyncio.to_thread(refresh_futures, self._writer, chunk)
            except Exception:
                self._scanner_refresh.update(chunk)
                self._telemetry.record_error("scanner_refresh")
                LOGGER.exception("Scanner refresh failed on %s", chunk)
                await asyncio.sleep(5)
                continue
            self._record_tf_batch_progress(bars)
            if not self._scanner_refresh:
                await asyncio.to_thread(self._persist_health, self.health_snapshot())

    def _record_tf_batch_progress(self, candles: Sequence[Candle]) -> None:
        """Advance tf_last_close_ms and tf_batch_state strictly for completed candles."""
        total = sum(inst.is_active for inst in self._instruments)
        touched: dict[str, int] = {}
        for c in candles:
            if not c.is_closed:
                continue
            cur_open, syms = self._tf_ready_symbols.get(c.tf, (-1, set()))
            if c.open_ts < cur_open:
                continue
            if c.open_ts > cur_open:
                syms = set()
                self._tf_ready_symbols[c.tf] = (c.open_ts, syms)
            syms.add(c.symbol)
            touched[c.tf] = c.close_ts

        for tf, close in touched.items():
            cur_open, syms = self._tf_ready_symbols[tf]
            generation = self._tf_batch_state.get(tf, {}).get("tf_batch_gen", 0)
            if len(syms) >= total and close > self._tf_last_close_ms.get(tf, -1):
                generation += 1
                self._tf_last_close_ms[tf] = close
            self._tf_batch_state[tf] = {
                "tf_batch_gen": generation,
                "ready_symbols": len(syms),
                "total_symbols": total,
                "bar_open_ms": cur_open,
                "bar_close_ms": close,
            }

    async def _flush_loop(self) -> None:
        interval = self._cfg.collector.candle_flush_interval_s
        while not self._stop_evt.is_set():
            await asyncio.sleep(interval)
            await self._flush_pending_writes()

    def _requeue_failed_flush(
        self, batch: list[Candle], orders: list[ForceOrderEvent]
    ) -> None:
        """Restore failed flush batch ahead of newer events without exceeding memory limits."""
        if batch:
            combined_c = [*batch, *self._live_candles]
            if len(combined_c) > _MAX_PENDING_CANDLES:
                evicted = combined_c[:-_MAX_PENDING_CANDLES]
                self._live_candles = combined_c[-_MAX_PENDING_CANDLES:]
                self._write_dropped_candles += len(evicted)
                self._telemetry.record_error("candle_write_dropped")
                self._enqueue_heal(list({(c.symbol, c.tf) for c in evicted}))
            else:
                self._live_candles = combined_c
        if orders:
            combined_o = [*orders, *self._force_orders]
            if len(combined_o) > _MAX_PENDING_FORCE_ORDERS:
                evicted_o = len(combined_o) - _MAX_PENDING_FORCE_ORDERS
                self._force_orders = combined_o[-_MAX_PENDING_FORCE_ORDERS:]
                self._write_dropped_force_orders += evicted_o
                self._telemetry.record_error("force_order_write_dropped")
            else:
                self._force_orders = combined_o

    async def _flush_pending_writes(self) -> None:
        """Atomically detach buffers before SQLite write so overflow never loses newer items."""
        if not self._live_candles and not self._force_orders:
            return
        batch = self._live_candles
        orders = self._force_orders
        self._live_candles = []
        self._force_orders = []
        t_write_start = time.monotonic()
        try:
            written = await asyncio.to_thread(
                write_candles, self._writer, batch, queue_evaluation=True, force_orders=orders
            )
        except Exception:
            self._telemetry.add_degraded("candle_write")
            self._telemetry.record_error("candle_write")
            self._write_errors += 1
            LOGGER.exception(
                "Failed to commit %d candles and %d force orders to market.db",
                len(batch),
                len(orders),
            )
            self._requeue_failed_flush(batch, orders)
            raise
        sqlite_write_ms = max(0, round((time.monotonic() - t_write_start) * 1000))
        committed = int(time.time() * 1000)
        self._candles_written += written
        self._force_orders_written += len(orders)
        self._telemetry.clear_degraded("candle_write")
        self._enqueue_evaluations(batch)
        self._close_timing.written(
            batch, committed, len(self._incomplete_eval_bars), sqlite_write_ms=sqlite_write_ms
        )
        symbols = {c.symbol for c in batch if c.is_closed} - {
            sym for sym, _ in self._unhealed_series
        }
        if symbols:
            await asyncio.to_thread(
                track_signals,
                self._writer,
                self._policy,
                now_ms=max(c.close_ts for c in batch if c.is_closed),
                symbols=symbols,
            )

    def _enqueue_evaluations(self, candles: Sequence[Candle]) -> None:
        now = int(time.time() * 1000)
        for c in candles:
            key = (c.symbol, c.tf, c.open_ts)
            if not c.is_closed or key in self._incomplete_eval_bars:
                continue
            self._incomplete_eval_bars[key] = c
            inst = self._inst_map.get(c.symbol)
            self._eval_queue.put_nowait(
                (
                    c.tf in ("5m", "30m"),
                    c.close_ts,
                    PRIORITY[c.tf],
                    not (inst and inst.tradable_on_bingx),
                    -(
                        self._fresh_volume_24h(c.symbol, now, 600_000)
                        or (inst.volume_24h_usdt if inst else 0.0)
                    ),
                    key,
                )
            )

    async def _recover_evaluations(self) -> None:
        pending = await asyncio.to_thread(load_pending_evaluations, self._writer)
        self._enqueue_evaluations(pending)

    async def _evaluation_loop(self) -> None:
        await self._backfill_ready.wait()
        if self._stop_evt.is_set():
            return
        await self._recover_evaluations()
        warmup = iter(inst.symbol for inst in self._instruments if inst.is_active)
        self._prepare_next.update(
            (inst.symbol, tf)
            for inst in self._instruments
            if inst.is_active
            for tf in self._cfg.collector.timeframes
            if tf in ("15m", "1h", "4h")
        )
        while not self._stop_evt.is_set():
            if self._blocked_evals and time.monotonic() >= self._next_blocked_retry_s:
                self._next_blocked_retry_s = time.monotonic() + _HEAL_RETRY_S
                self._release_blocked_evals()
            if self._eval_queue.empty() and (symbol := next(warmup, None)) is not None:
                if self._ws is None:
                    raise RuntimeError("Higher timeframe warmup requires market WS")
                await asyncio.to_thread(self._higher.warm, symbol, self._ws.last_exchange_event_ms)
                continue
            if self._eval_queue.empty() and self._prepare_next:
                await asyncio.to_thread(self._higher.prepare_next, *self._prepare_next.pop())
                continue
            if self._eval_queue.empty():
                await asyncio.sleep(0.035)
                continue
            # Allow concurrent WS shards to commit their higher frames first.
            await asyncio.sleep(0.32)
            await self._drain_evaluations()
            if self._incomplete_eval_bars:
                await asyncio.sleep(1)

    def _update_eval_stall_health(
        self, completed_count: int, failed_count: int = 0
    ) -> None:
        pending = len(self._incomplete_eval_bars)
        now_s = time.monotonic()
        if failed_count > 0:
            self._telemetry.add_degraded("signal_eval_errors")
        if completed_count > 0:
            self._last_completed_evals += completed_count
            self._eval_stall_since_s = 0.0
            if failed_count == 0:
                self._eval_error_streak = 0
                self._telemetry.clear_degraded("signal_eval_errors")
            self._telemetry.clear_degraded("pending_eval_stalled")
        elif pending >= _STALL_PENDING_THRESHOLD:
            if self._eval_stall_since_s <= 0.0:
                self._eval_stall_since_s = now_s
            elif (now_s - self._eval_stall_since_s) >= _STALL_DURATION_S:
                self._telemetry.add_degraded("pending_eval_stalled")
        else:
            self._eval_stall_since_s = 0.0
            self._telemetry.clear_degraded("pending_eval_stalled")
        self._last_pending_count = pending

    async def _drain_evaluations(self) -> None:
        self._release_blocked_evals()
        blocked = set(self._unhealed_series)
        retry: list[QueueItem] = []
        next_health = 0.0
        while not self._eval_queue.empty() and not self._stop_evt.is_set():
            items: list[QueueItem] = []
            while len(items) < _SIGNAL_CHUNK_SIZE and not self._eval_queue.empty():
                item = self._eval_queue.get_nowait()
                self._eval_queue.task_done()
                items.append(item)
            chunk = [self._incomplete_eval_bars[it[-1]] for it in items]
            try:
                task = asyncio.create_task(
                    asyncio.to_thread(self._eval_chunk_sync, chunk, blocked)
                )
                self._eval_inflight_task = task
                try:
                    plans, alerts, completed, quarantined = await asyncio.shield(task)
                finally:
                    if task.done():
                        self._eval_inflight_task = None
            except Exception:
                self._worker_errors += 1
                self._eval_error_streak += 1
                self._telemetry.record_error("signal_engine")
                self._telemetry.add_degraded("signal_eval_errors")
                LOGGER.exception("Failed to publish chunk, retrying durable pending closes")
                retry.extend(items)
                break
            for c in completed:
                self._incomplete_eval_bars.pop((c.symbol, c.tf, c.open_ts), None)
                if c.tf in ("15m", "1h", "4h"):
                    self._prepare_next.add((c.symbol, c.tf))
            for c in quarantined:
                self._incomplete_eval_bars.pop((c.symbol, c.tf, c.open_ts), None)
            self._update_eval_stall_health(len(completed), self._last_chunk_failures)
            retry_items = [it for it in items if it[-1] in self._incomplete_eval_bars]
            for it in retry_items:
                bar = self._incomplete_eval_bars[it[-1]]
                sym, tf = bar.symbol, bar.tf
                is_blocked = (sym, tf) in blocked or any(
                    s == sym and TF_MS[h] > TF_MS[tf] for s, h in blocked
                )
                if is_blocked:
                    self._blocked_evals.setdefault((sym, tf), []).append(it)
                else:
                    retry.append(it)
            self._close_timing.evaluated(completed, int(time.time() * 1000))
            self._record_tf_batch_progress(completed)
            if plans or alerts:
                LOGGER.info("SignalEngine emitted plans=%d alerts=%d", plans, alerts)
            if self._eval_queue.empty() or time.monotonic() >= next_health:
                await asyncio.to_thread(self._persist_health, self.health_snapshot())
                next_health = time.monotonic() + 0.5
        for item in retry:
            self._eval_queue.put_nowait(item)

    def _catchup_track_signals_sync(self, fallback_ms: int) -> int:
        ev_ms = self._ws.last_exchange_event_ms if self._ws is not None else 0
        now_ms = max(ev_ms, fallback_ms)
        for tf in self._cfg.collector.timeframes:
            row = self._writer.fetchone(
                "SELECT close_ts FROM candles WHERE tf=? ORDER BY open_ts DESC LIMIT 1",
                (tf,),
            )
            if row is not None and row[0] is not None:
                now_ms = max(now_ms, int(row[0]))
        if now_ms <= 0:
            now_ms = int(time.time() * 1000)
        return track_signals(self._writer, self._policy, now_ms=now_ms, catch_up=True)

    def _fresh_volume_24h(self, symbol: str, now_ms: int, max_age_ms: int) -> float:
        snap = self._latest_tickers.get(symbol)
        if (
            snap is not None
            and snap.volume_24h_usdt > 0.0
            and snap.ts_ticker_ms > 0
            and -1_000 <= now_ms - snap.ts_ticker_ms <= max_age_ms
        ):
            return snap.volume_24h_usdt
        return 0.0

    def _eval_chunk_sync(
        self,
        chunk: Sequence[Candle],
        blocked: set[tuple[str, Timeframe]],
    ) -> tuple[int, int, list[Candle], list[Candle]]:
        plans_written = 0
        alerts_written = 0
        ok_bars: list[Candle] = []
        quarantined_bars: list[Candle] = []
        failures: list[tuple[Candle, str, str, str]] = []
        effective_blocked = set(blocked)
        for c in chunk:
            if any(s == c.symbol and TF_MS[h] > TF_MS[c.tf] for s, h in blocked):
                effective_blocked.add((c.symbol, c.tf))
        self._batch = CloseBatch()
        recoverable_errors = (
            ValueError,
            KeyError,
            TypeError,
            ArithmeticError,
            IndexError,
            LookupError,
            JSONDecodeError,
            sqlite3.IntegrityError,
            sqlite3.DataError,
        )
        for c in chunk:
            if (c.symbol, c.tf) not in effective_blocked:
                try:
                    self._batch.prepare(self._writer, self._analysis, c)
                except recoverable_errors as exc:
                    LOGGER.exception(
                        "Cannot prepare %s %s open_ts=%d", c.symbol, c.tf, c.open_ts
                    )
                    effective_blocked.add((c.symbol, c.tf))
                    failures.append((c, "snapshot_load", type(exc).__name__, str(exc)))
        with self._writer.transaction():
            for c in chunk:
                if (c.symbol, c.tf) in effective_blocked:
                    continue
                before = len(self._batch.traces)
                try:
                    with self._writer.transaction():
                        p_w, a_w = self._evaluate_single_bar_sync(c, int(time.time() * 1000))
                    plans_written += p_w
                    alerts_written += a_w
                    ok_bars.append(c)
                except recoverable_errors as exc:
                    del self._batch.traces[before:]
                    effective_blocked.add((c.symbol, c.tf))
                    LOGGER.exception(
                        "Isolated bar evaluation error for %s %s open_ts=%d",
                        c.symbol,
                        c.tf,
                        c.open_ts,
                    )
                    failures.append((c, "signal_eval_bar", type(exc).__name__, str(exc)))
            if ok_bars:
                self._batch.publish(self._writer, ok_bars)
        # Persist poison-pill failure counts strictly outside the publish transaction
        # so a publish rollback never erases recorded attempts or dead-letter rows.
        self._last_chunk_failures = len(failures)
        now_fail_ms = int(time.time() * 1000)
        for c, err_bucket, err_type, err_msg in failures:
            self._worker_errors += 1
            self._telemetry.record_error(err_bucket)
            self._telemetry.add_degraded("signal_eval_errors")
            if record_eval_failure(
                self._writer,
                c,
                error_type=err_type,
                error_message=err_msg,
                max_attempts=_MAX_EVAL_ATTEMPTS,
                failed_at_ms=now_fail_ms,
            ):
                self._dead_letter_count += 1
                quarantined_bars.append(c)
        return plans_written, alerts_written, ok_bars, quarantined_bars

    def _evaluate_single_bar_sync(
        self,
        c: Candle,
        now_ms: int,
    ) -> tuple[int, int]:
        plans_written = 0
        alerts_written = 0
        snap, job = self._batch.pending[c.symbol, c.tf, c.open_ts]
        if c.tf in ("5m", "30m") or snap.n_bars < 30:
            result = job.result()
            self._batch.projections.append((snap, result.div, result.peak))
            return 0, 0
        ohlcv = OHLCVArrays.from_snapshot(snap)
        inst = self._inst_map.get(c.symbol)
        ticker = self._latest_tickers.get(c.symbol)
        ticker_age = now_ms - ticker.ts_ticker_ms if ticker and ticker.ts_ticker_ms > 0 else None
        vol_24h = self._fresh_volume_24h(c.symbol, now_ms, 600_000) or (
            inst.volume_24h_usdt if inst else 0.0
        )
        liq = self._higher.native_liquidity(
            c.symbol, c.tf, ohlcv, tick_size=inst.tick_size if inst else 0.0
        )
        context = self._higher.load(c.symbol, c.tf, c.close_ts)
        result = job.result()
        div, pd_res, hm = result.div, result.peak, result.heatmap
        if hm is None:
            raise RuntimeError(f"Missing heatmap for {c.symbol} {c.tf}")
        neon = compute_neon_channel(ohlcv)
        disb = compute_disbalance_zones(ohlcv)
        last_idx = len(ohlcv) - 1
        bar_open_ts = int(ohlcv.open_ts[last_idx])
        bar_close_ts = (
            int(ohlcv.close_ts[last_idx])
            if ohlcv.close_ts is not None
            else bar_open_ts + TF_MS[c.tf] - 1
        )

        bar_funnel = RejectionFunnel()
        prof_eval = evaluate_profile_strategy_detailed(
            symbol=c.symbol,
            tf=c.tf,
            ohlcv=ohlcv,
            volume_24h_usdt=vol_24h,
            now_ms=now_ms,
            policy=self._policy,
            tick_size=inst.tick_size if inst else 0.0,
            price_precision=inst.price_precision if inst else 8,
            registered=registered_zones(self._writer, c.symbol, c.tf),
            funnel=bar_funnel,
            context=context,
            precomputed_liq=liq,
            ticker_age_ms=ticker_age,
            lower_zones=lambda: self._higher.intermediate(c.symbol, c.tf, c.close_ts),
        )
        for k, cnt in bar_funnel.counts.items():
            self._funnel.counts[k] = self._funnel.counts.get(k, 0) + cnt

        # Single canonical fact & metric projection shared with delivery (A2)
        observations, metrics = build_indicator_facts_and_metrics(
            ohlcv=ohlcv,
            liq=liq,
            hm=hm,
            neon=neon,
            disb=disb,
            div=div,
            pd_res=pd_res,
            oi_valid_last=bool(snap.oi_available),
            tf=c.tf,
            price_precision=inst.price_precision if inst else 8,
            candidate_id=prof_eval.best_candidate_zone_id,
            target_price=(
                prof_eval.plan.tp_price if prof_eval.plan else prof_eval.nearest_obstacle_price
            ),
            market="futures",
            volume_24h_usdt=vol_24h,
        )
        self._btc_context = btc_context(self._writer, bar_close_ts, self._btc_context)
        metrics["btc"] = self._btc_context
        ft_last = [ft for ft in liq.first_touch_events if ft.bar_idx == last_idx]
        disb_val = float(metrics["disbalance"])
        pd_code = int(metrics["peak_dump_code"])
        div_last = [s for s in div.signals if s.confirmed_idx == last_idx]

        metrics["higher_timeframes"] = context.summary(float(ohlcv.close[-1]))
        metrics["candidate_stats"] = bar_funnel.counts
        chosen = prof_eval.plan
        metrics["ticker_age_ms"] = ticker_age
        pre_pub_reject: dict[str, Any] | None = None
        if chosen is not None:
            min_vol = (
                self._cfg.execution.min_long_volume_24h_usdt
                if chosen.direction == "LONG"
                else max(25_000_000.0, self._cfg.execution.min_short_volume_24h_usdt)
            )
            if (
                self._cfg.execution.delisting_filter_enabled
                and is_symbol_in_monitoring_denylist(
                    c.symbol, self._cfg.execution.monitoring_denylist
                )
            ):
                pre_pub_reject = {
                    "strategy": prof_eval.strategy,
                    "status": "REJECTED",
                    "direction": chosen.direction,
                    "reason_code": "MONITORING_TAG",
                    "detail": f"{c.symbol} заблокирован списком Monitoring/Delisting",
                    "observed": {"symbol": c.symbol},
                    "threshold": {"delisting_filter_enabled": True},
                }
                chosen = None
            elif inst is None or not inst.tradable_on_bingx:
                pre_pub_reject = {
                    "strategy": prof_eval.strategy,
                    "status": "REJECTED",
                    "direction": chosen.direction,
                    "reason_code": "NOT_ON_BINGX",
                    "detail": f"{c.symbol} недоступен для LIVE торговли на BingX",
                    "observed": {"tradable_on_bingx": bool(inst and inst.tradable_on_bingx)},
                    "threshold": {"tradable_on_bingx": True},
                }
                chosen = None
            elif vol_24h < min_vol:
                pre_pub_reject = {
                    "strategy": prof_eval.strategy,
                    "status": "REJECTED",
                    "direction": chosen.direction,
                    "reason_code": "LOW_VOLUME",
                    "detail": (
                        f"Оборот 24ч {vol_24h:,.0f} USDT ниже минимума "
                        f"{min_vol:,.0f} USDT для {chosen.direction}"
                    ),
                    "observed": {"volume_24h_usdt": vol_24h},
                    "threshold": {"min_volume_24h_usdt": min_vol},
                }
                chosen = None
        if pre_pub_reject is not None:
            rcode = str(pre_pub_reject["reason_code"])
            self._funnel.counts[rcode] = self._funnel.counts.get(rcode, 0) + 1
            reasons = [pre_pub_reject]
        else:
            if chosen:
                meta = loads(chosen.meta_json)
                if "ma_confluence" in meta:
                    metrics["ma_confluence"] = meta["ma_confluence"]
                else:
                    LOGGER.warning(
                        "Plan %s (%s %s) missing ma_confluence metadata",
                        chosen.plan_id,
                        c.symbol,
                        c.tf,
                    )
                    metrics["ma_confluence"] = []
                metrics["risk_scale"] = chosen.risk_scale
            reasons = [prof_eval.to_reason_dict()]
        trace_id = DecisionTraceRecord.make_trace_id(
            symbol=c.symbol, market="futures", tf=c.tf, bar_open_ts=bar_open_ts
        )

        if chosen is not None:
            trace = DecisionTraceRecord(
                trace_id=trace_id,
                symbol=c.symbol,
                market="futures",
                tf=c.tf,
                bar_open_ts=bar_open_ts,
                bar_close_ts=bar_close_ts,
                evaluated_at_ms=now_ms,
                verdict="PLAN_FORMED",
                plan_id=chosen.plan_id,
                expires_at_ms=chosen.expires_at_ms,
                observations_json=dumps_str(observations),
                reasons_json=dumps_str(reasons),
                metrics_json=dumps_str(metrics),
                calc_window=CANONICAL_CALC_WINDOW,
            )
            prefix = "Profile"
            p_ok, a_ok = publish_trade_plan_and_alert(
                self._writer,
                chosen,
                title=f"{prefix} {chosen.direction} | {c.symbol} ({c.tf})",
                trace=trace,
            )
            if p_ok:
                plans_written += 1
            if a_ok:
                alerts_written += 1
        else:
            verdict: DecisionVerdict
            if pre_pub_reject is not None:
                verdict = "REJECTED"
            elif prof_eval.status == "WATCH" or prof_eval.linked_plan_id:
                verdict = "WATCH"
            elif bar_funnel.counts:
                verdict = "REJECTED"
            elif ft_last or div_last or pd_code != 0 or abs(disb_val) >= 55.0:
                verdict = "WATCH"
            else:
                verdict = "NO_SETUP"
            trace = DecisionTraceRecord(
                trace_id=trace_id,
                symbol=c.symbol,
                market="futures",
                tf=c.tf,
                bar_open_ts=bar_open_ts,
                bar_close_ts=bar_close_ts,
                evaluated_at_ms=now_ms,
                verdict=verdict,
                plan_id=prof_eval.linked_plan_id,
                expires_at_ms=0,
                observations_json=dumps_str(observations),
                reasons_json=dumps_str(reasons),
                metrics_json=dumps_str(metrics),
                calc_window=CANONICAL_CALC_WINDOW,
            )
            self._batch.traces.append(trace)

        if c.tf in ("15m", "1h", "4h", "1d"):
            for sig in div_last:
                aid = _alert_id(
                    "divergences", c.symbol, c.tf, bar_open_ts, f"{sig.kind}_{sig.metric}"
                )
                if write_alert(
                    self._writer,
                    alert_id=aid,
                    symbol=c.symbol,
                    tf=c.tf,
                    module="divergences",
                    severity="P2",
                    title=f"{sig.kind} ({sig.metric}) | {c.symbol} ({c.tf})",
                    body=f"Price {sig.price1:.6g}->{sig.price2:.6g} | Str {sig.strength}",
                    payload_json=dumps_str(sig),
                    bar_ts=bar_open_ts,
                    created_at_ms=now_ms,
                ):
                    alerts_written += 1
        self._batch.projections.append((snap, div, pd_res))
        return plans_written, alerts_written

    async def _spot_1d_loop(self) -> None:
        """Backfill real Binance Spot 1D candles on startup and refresh daily after 00:00 UTC."""
        # Wait briefly so futures startup isn't contended
        await asyncio.sleep(3.0)
        while not self._stop_evt.is_set():
            try:
                spot_insts, _written, updated_syms = await run_spot_1d_backfill(
                    spot_rest=self._spot_rest,
                    writer=self._writer,
                    futures_instruments=self._instruments,
                    stop_evt=self._stop_evt,
                    limit=CANONICAL_CALC_WINDOW,
                    concurrency=6,
                    on_error=self._telemetry.record_error,
                )
                if spot_insts:
                    self._spot_instruments = spot_insts
                    was_ready = self._spot_1d_ready
                    failed = set(self._spot_rest.last_failed_symbols)
                    if failed:
                        self._spot_1d_ready = False
                        self._telemetry.add_degraded("spot_1d_incomplete")
                        self._telemetry.record_error("spot_1d_incomplete")
                    else:
                        self._telemetry.clear_degraded("spot_1d_incomplete")
                        self._spot_1d_ready = True
                    targets = [
                        sym
                        for sym in (
                            updated_syms
                            if was_ready
                            else [inst.symbol for inst in spot_insts if inst.is_active]
                        )
                        if sym not in failed
                    ]
                    if targets:
                        await asyncio.to_thread(
                            self._evaluate_spot_1d_alerts,
                            targets,
                            alert_symbols=set(updated_syms) - failed,
                        )
                else:
                    self._spot_1d_ready = False
                    self._telemetry.add_degraded("spot_1d_incomplete")
                    self._telemetry.record_error("spot_1d_incomplete")
            except asyncio.CancelledError:
                raise
            except (ccxt_async.BaseError, sqlite3.Error, OSError, ValueError, RuntimeError) as exc:
                self._spot_1d_ready = False
                self._telemetry.add_degraded("spot_1d_incomplete")
                self._telemetry.record_error("spot_1d_loop")
                LOGGER.warning("Spot 1D refresh loop error: %s", exc)
            # Re-check every 10 minutes (picks up 00:00 UTC daily close promptly)
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._stop_evt.wait(), timeout=600.0)

    async def _external_feeds_loop(self) -> None:
        """Poll CRYPTOCAP dominance/market cap and CME schedule via aiohttp."""
        if not self._cfg.collector.external_feeds_enabled:
            return
        import aiohttp

        await asyncio.sleep(2.0)
        async with aiohttp.ClientSession() as session:
            while not self._stop_evt.is_set():
                try:
                    btc_row = self._writer.fetchone(
                        "SELECT mark_price FROM latest_quotes WHERE symbol='BTC/USDT:USDT'"
                    )
                    btc_mark = (
                        float(btc_row[0])
                        if btc_row is not None and btc_row[0] is not None
                        else None
                    )
                    await refresh_external_feeds(
                        writer=self._writer,
                        session=session,
                        binance_btc_mark=btc_mark,
                        cme_session_mode=self._cfg.collector.cme_session_mode,
                        weekend_cancel_before_open_hours=(
                            self._cfg.execution.weekend_cancel_before_open_hours
                        ),
                    )
                except asyncio.CancelledError:
                    raise
                except (
                    sqlite3.Error,
                    aiohttp.ClientError,
                    OSError,
                    ValueError,
                    TypeError,
                    OverflowError,
                    RuntimeError,
                ) as exc:
                    self._telemetry.record_error("external_feeds_loop")
                    LOGGER.warning("External feeds loop error: %s", exc)
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(
                        self._stop_evt.wait(),
                        timeout=self._cfg.collector.external_feeds_poll_interval_s,
                    )

    def _evaluate_spot_1d_alerts(
        self, spot_symbols: Sequence[str], *, alert_symbols: set[str]
    ) -> int:
        """Evaluate PT Зоны разворота strictly on real Binance Spot 1D candles (>= 180 bars)."""
        now_ms = int(time.time() * 1000)
        alerts_written = 0
        mapping = {inst.symbol: inst.futures_symbol for inst in self._spot_instruments}
        for sym in spot_symbols:
            snap = load_spot_market_snapshot(self._writer, sym, limit=CANONICAL_CALC_WINDOW)
            if snap is None:
                continue
            ohlcv = OHLCVArrays.from_snapshot(snap, include_oi=False)
            rev = compute_reversal_zones(ohlcv)
            publish_spot(self._writer, snap, mapping.get(sym), rev)
            if snap.n_bars < 180 or sym not in alert_symbols:
                continue
            last_idx = len(ohlcv) - 1
            bar_open_ts = int(ohlcv.open_ts[last_idx])
            if bool(rev.accumulation_bar[last_idx]) and write_alert(
                self._writer,
                alert_id=_alert_id("reversal_zones", sym, "1d", bar_open_ts, "SPOT_ACCUM"),
                symbol=sym,
                tf="1d",
                module="spot_bottom",
                severity="P1",
                title=f"Spot Bottom Accumulation | {sym} (Spot 1D)",
                body=(
                    f"Close {ohlcv.close[last_idx]:.6g} | Floor {rev.macro_floor[last_idx]:.6g} | "
                    f"Cap {rev.capitulation_index[last_idx]:.1f}"
                ),
                payload_json=dumps_str(
                    {
                        "market": "spot",
                        "close": float(ohlcv.close[last_idx]),
                        "macro_floor": float(rev.macro_floor[last_idx]),
                        "capitulation": float(rev.capitulation_index[last_idx]),
                        "regime": rev.regime,
                    }
                ),
                bar_ts=bar_open_ts,
                created_at_ms=now_ms,
            ):
                alerts_written += 1
        return alerts_written

    async def _layer_b_focus_loop(self) -> None:
        current_ex_id: str | None = None
        last_5m_close = 0
        worker_task: asyncio.Task[None] | None = None
        try:
            while not self._stop_evt.is_set():
                focus_sym = await asyncio.to_thread(self._ob_worker.read_ui_focus_symbol)
                inst = self._inst_map.get(focus_sym or "")
                target_ex = inst.exchange_id.upper() if inst else None
                if worker_task is not None and (current_ex_id != target_ex or worker_task.done()):
                    self._ob_worker.stop()
                    try:
                        await asyncio.wait_for(worker_task, timeout=4.0)
                    except (OSError, RuntimeError, ExceptionGroup) as exc:
                        LOGGER.warning("Layer B shutdown for %s: %s", current_ex_id, exc)
                    worker_task = None
                    current_ex_id = None
                    last_5m_close = 0
                if inst is not None and target_ex is not None:
                    update = await asyncio.to_thread(
                        load_median_5m_quote_volume,
                        self._writer,
                        inst.symbol,
                        after_close_ms=last_5m_close,
                    )
                    if update is not None:
                        last_5m_close, med_vol = update
                        self._ob_worker.update_median_5m_vol(target_ex, med_vol)
                    if worker_task is None:
                        current_ex_id = target_ex
                        worker_task = asyncio.create_task(
                            self._ob_worker.run_for_symbols(
                                [target_ex],
                                median_5m_vol_map={target_ex: update[1] if update else 0.0},
                                tick_size_map={target_ex: inst.tick_size},
                            ),
                            name=f"layer-b-{target_ex}",
                        )
                        LOGGER.info("Layer B focus switched to %s", target_ex)
                await asyncio.sleep(1.5)
        finally:
            if worker_task is not None:
                self._ob_worker.stop()
                worker_task.cancel()
                await asyncio.gather(worker_task, return_exceptions=True)

    async def _latest_quotes_flush_loop(self) -> None:
        """Fast batched UPSERT of changed tickers into compact latest_quotes every ~3s."""
        interval = self._cfg.collector.latest_quotes_flush_interval_s
        while not self._stop_evt.is_set():
            await asyncio.sleep(interval)
            if not self._latest_tickers:
                continue
            changed: list[TickerSnapshot] = []
            for sym, snap in list(self._latest_tickers.items()):
                ts_pair = (snap.ts_ticker_ms, snap.ts_mark_ms)
                if self._flushed_quote_ts.get(sym) != ts_pair:
                    changed.append(snap)
            if changed:
                await asyncio.to_thread(write_latest_quotes_tickers, self._writer, changed)
                for snap in changed:
                    self._flushed_quote_ts[snap.symbol] = (snap.ts_ticker_ms, snap.ts_mark_ms)

    async def _context_flush_loop(self) -> None:
        interval = self._cfg.collector.context_flush_interval_s
        while not self._stop_evt.is_set():
            await asyncio.sleep(interval)
            if self._latest_tickers:
                snaps = list(self._latest_tickers.values())
                await asyncio.to_thread(write_ticker_snapshots, self._writer, snaps)

    async def _oi_funding_loop(self) -> None:
        rows = await asyncio.to_thread(
            self._writer.fetchall, "SELECT symbol, ts_oi_ms FROM latest_quotes"
        )
        last = {r["symbol"]: int(r["ts_oi_ms"] or 0) for r in rows}
        rotation = OiRotation(
            {i.symbol: last.get(i.symbol, 0) for i in self._instruments if i.is_active},
            self._cfg.collector.oi_poll_interval_s,
            self._cfg.collector.oi_requests_per_sec,
        )
        while not self._stop_evt.is_set():
            try:
                written, errs = await run_oi_funding_cycle(
                    rest=self._rest,
                    writer=self._writer,
                    instruments=self._instruments,
                    latest_tickers=self._latest_tickers,
                    rotation=rotation,
                    stop_evt=self._stop_evt,
                )
                self._oi_points_written += written
                self._oi_errors += errs
            except asyncio.CancelledError:
                raise
            except (ccxt_async.BaseError, sqlite3.Error, OSError, ValueError, RuntimeError) as exc:
                self._telemetry.record_error("oi_funding")
                LOGGER.warning("OI/funding poll cycle error: %s", exc)
                await asyncio.sleep(5)

    async def _run_chunked_prune(self) -> None:
        """Prune each TF separately in worker thread with event-loop yields (lagMax < 1s)."""
        deleted = 0
        for tf, configured in self._cfg.bar_limits.items():
            if self._stop_evt.is_set():
                return
            # Retain the signal candle plus chart context for the 14-day archive.
            # Grow locally without requesting extra history on every bootstrap.
            limit = max(configured, {"15m": 1400, "30m": 700}.get(tf, 0))
            deleted += await asyncio.to_thread(prune_candles_for_tf, self._writer, tf, limit)
            await asyncio.sleep(0)
        now_ms = int(time.time() * 1000)
        aux_del, ckpt = await asyncio.to_thread(prune_auxiliary_tables, self._writer, now_ms)
        keep_rows = await asyncio.to_thread(
            self._writer.fetchall,
            """SELECT DISTINCT json_extract(p.meta_json, '$.zone_id')
               FROM signal_outcomes s
               JOIN trade_plans p ON p.plan_id = s.plan_id
               WHERE s.status IN ('PENDING', 'ACTIVE')""",
        )
        keep_ids = frozenset(str(r[0]) for r in keep_rows if r[0])
        zones_del = await asyncio.to_thread(
            prune_terminal_structural_zones,
            self._writer,
            cutoff_ms=now_ms - 30 * TF_MS["1d"],
            keep_zone_ids=keep_ids,
        )
        self._telemetry.wal_checkpoint = ckpt
        if deleted > 0 or aux_del > 0 or zones_del > 0:
            LOGGER.info(
                "Pruned candles=%d aux_rows=%d structural_zones=%d wal=%s",
                deleted,
                aux_del,
                zones_del,
                ckpt,
            )

    async def _prune_loop(self) -> None:
        interval = self._cfg.collector.prune_interval_s
        while not self._stop_evt.is_set():
            await asyncio.sleep(interval)
            if self._backfill_ready.is_set():
                await self._run_chunked_prune()

    async def _lag_probe_loop(self) -> None:
        probe_s = 0.1
        while not self._stop_evt.is_set():
            t0 = time.perf_counter()
            await asyncio.sleep(probe_s)
            self._telemetry.record_lag_ms((time.perf_counter() - t0 - probe_s) * 1000.0)

    def _persist_health(self, snapshot: CollectorHealthDict | None = None) -> None:
        now_ms = int(time.time() * 1000)
        h = snapshot if snapshot is not None else self.health_snapshot()
        write_collector_health(self._writer, h, updated_at_ms=now_ms)

    async def _health_log_loop(self) -> None:
        interval = self._cfg.collector.health_log_interval_s
        while not self._stop_evt.is_set():
            await asyncio.sleep(interval)
            h = self.health_snapshot()
            await asyncio.to_thread(self._persist_health, h)
            LOGGER.info(
                "HEALTH syms=%d(bx=%d) ws=%d/%d(rc=%d) bf=%s deg=%s c=%d oi=%d "
                "cpu=%.2f%% lag95=%.2fms lagMax=%.2fms gcMax=%.2fms",
                h["symbols_total"],
                h["symbols_bingx"],
                h["ws_shards_connected"],
                h["ws_shards_total"],
                h["ws_reconnects"],
                h["backfill_complete"],
                h["degraded"],
                h["candles_written"],
                h["oi_points_written"],
                h["cpu_pct"],
                h["loop_lag_p95_ms"],
                h["loop_lag_max_ms"],
                h["gc_pause_max_ms"],
            )
