"""Layer A & B pt-collector service: WS buffering, REST backfill, OI/funding, signals, telemetry."""

from __future__ import annotations

import asyncio
import contextlib
import gc
import hashlib
import logging
import resource
import time
from collections import deque
from collections.abc import Sequence
from typing import Any

from pt_platform.collector.backfill import (
    BinanceRestBackfill,
    BinanceSpotBackfill,
    heal_reconnected_series,
    parse_reconnected_kline_series,
    run_initial_backfill,
    run_oi_funding_cycle,
    run_spot_1d_backfill,
)
from pt_platform.collector.binance_ws import BinanceMarketWS
from pt_platform.collector.orderbook_worker import OrderBookWorker
from pt_platform.config import PlatformConfig
from pt_platform.core.json_codec import dumps_str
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
    TradePlan,
)
from pt_platform.indicators.common import OHLCVArrays
from pt_platform.indicators.disbalance_zones import compute_disbalance_zones
from pt_platform.indicators.divergences import compute_divergences
from pt_platform.indicators.liq_heatmap import compute_liq_heatmap
from pt_platform.indicators.liquidity_detector import compute_liquidity_detector
from pt_platform.indicators.neon_channel import compute_neon_channel
from pt_platform.indicators.peak_dump import compute_peak_dump
from pt_platform.indicators.reversal_zones import compute_reversal_zones
from pt_platform.storage.db import DBWriter
from pt_platform.storage.market_store import (
    CANONICAL_CALC_WINDOW,
    load_market_snapshot,
    load_median_5m_quote_volume,
    load_spot_market_snapshot,
    prune_auxiliary_tables,
    prune_candles_for_tf,
    write_alert,
    write_candles,
    write_collector_health,
    write_decision_trace,
    write_force_orders,
    write_instruments,
    write_latest_quotes_tickers,
    write_ticker_snapshots,
)
from pt_platform.storage.schemas import MARKET_SCHEMA_SQL, migrate_market_schema
from pt_platform.strategies.common import (
    RejectionFunnel,
    StrategyCooldownTracker,
    StrategyPolicy,
    publish_trade_plan_and_alert,
    resolve_conflicting_plans,
)
from pt_platform.strategies.peak_dump_strategy import evaluate_peak_dump_strategy
from pt_platform.strategies.profile_strategy import evaluate_profile_strategy

LOGGER = logging.getLogger("pt_platform.collector.service")

_MAX_STARTUP_CANDLES = 50_000
_MAX_PENDING_CANDLES = 20_000
_MAX_PENDING_FORCE_ORDERS = 10_000
_MAX_HEAL_QUEUE = 64
_SIGNAL_CHUNK_SIZE = 8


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
        self._flushed_quote_ts: dict[str, tuple[int, int]] = {}
        self._inst_map: dict[str, Instrument] = {}
        self._ex_id_to_inst: dict[str, Instrument] = {}

        self._policy = StrategyPolicy(
            min_short_volume_24h_usdt=config.execution.min_short_volume_24h_usdt,
            max_stop_pct=config.execution.max_stop_pct,
            cooldown_ms=config.execution.strategy_cooldown_ms,
        )
        self._cooldown = StrategyCooldownTracker(self._policy.cooldown_ms)
        self._funnel = RejectionFunnel()

        self._ob_worker = OrderBookWorker(
            ws_public_url=config.collector.ws_public_url,
            ws_market_url=config.collector.ws_market_url,
            delivery_db_path=config.dbs.delivery_db,
            max_symbols=4,
        )
        self._backfill_complete = False
        self._stop_evt = asyncio.Event()
        self._telemetry = CollectorTelemetry()

        self._ws_candle_buffer: list[Candle] = []
        self._live_candles: list[Candle] = []
        self._force_orders: list[ForceOrderEvent] = []
        self._latest_tickers: dict[str, TickerSnapshot] = {}
        self._unhealed_series: set[tuple[str, str]] = set()
        self._heal_queue: asyncio.Queue[list[tuple[str, Timeframe]]] = asyncio.Queue(
            maxsize=_MAX_HEAL_QUEUE
        )

        self._candles_written = 0
        self._force_orders_written = 0
        self._force_orders_dropped = 0
        self._oi_points_written = 0
        self._oi_errors = 0
        self._oi_cursor = 0

    def health_snapshot(self) -> CollectorHealthDict:
        now_ms = int(time.time() * 1000)
        busy, log_frames, ckpt_frames = self._telemetry.wal_checkpoint
        return CollectorHealthDict(
            symbols_total=len(self._instruments),
            symbols_bingx=sum(1 for inst in self._instruments if inst.tradable_on_bingx),
            symbols_bingx_vst=sum(1 for inst in self._instruments if inst.tradable_on_bingx_vst),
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
            backfill_complete=self._backfill_complete,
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
            tf_batch_state={k: dict(v) for k, v in self._tf_batch_state.items()},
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
        if not self._backfill_complete:
            self._ws_candle_buffer.append(candle)
            if len(self._ws_candle_buffer) > _MAX_STARTUP_CANDLES:
                dropped = self._ws_candle_buffer[:-_MAX_STARTUP_CANDLES]
                del self._ws_candle_buffer[:-_MAX_STARTUP_CANDLES]
                self._telemetry.record_error("startup_buffer_overflow")
                self._enqueue_heal(list({(c.symbol, c.tf) for c in dropped}))
        else:
            self._live_candles.append(candle)
            if len(self._live_candles) > _MAX_PENDING_CANDLES:
                dropped = self._live_candles[:-_MAX_PENDING_CANDLES]
                del self._live_candles[:-_MAX_PENDING_CANDLES]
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

    def _on_subscribe_error(self, shard_id: int, _err: Any) -> None:
        self._telemetry.record_error("ws_subscribe")
        self._telemetry.add_degraded("ws_subscribe_error")
        LOGGER.warning("WS shard %d subscribe error recorded", shard_id)

    def _on_shard_disconnected(self, shard_id: int, streams: list[str]) -> None:
        affected = parse_reconnected_kline_series(streams, self._ex_id_to_inst)
        for pair in affected:
            self._unhealed_series.add(pair)
        if affected:
            self._telemetry.add_degraded("ws_shard_disconnected")
            LOGGER.info(
                "WS shard %d disconnected; marked %d series unhealed", shard_id, len(affected)
            )

    def _on_shard_reconnected(self, shard_id: int, streams: list[str]) -> None:
        affected = parse_reconnected_kline_series(streams, self._ex_id_to_inst)
        if affected:
            LOGGER.info("WS shard %d reconnected; healing %d series", shard_id, len(affected))
            self._enqueue_heal(affected)
        if self._ws is not None and self._ws.shards_connected >= self._ws.shards_total:
            self._telemetry.clear_degraded("ws_shard_disconnected")
            self._telemetry.clear_degraded("ws_initial_ack_timeout")

    async def run(self, *, duration_s: float | None = None) -> None:
        """Start collector, supervise background tasks from launch, and run zero-gap backfill."""
        self._writer.init_schema(MARKET_SCHEMA_SQL, migrate_fn=migrate_market_schema)
        self._telemetry.install_gc_hook()
        bg_tasks: list[asyncio.Task[None]] = []
        try:
            self._instruments = await self._rest.discover_instruments()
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
            ws_ready_ms = int(time.time() * 1000)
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
                asyncio.create_task(self._latest_quotes_flush_loop(), name="latest-quotes-flush"),
                asyncio.create_task(self._context_flush_loop(), name="context-flush"),
                asyncio.create_task(self._oi_funding_loop(), name="oi-funding"),
                asyncio.create_task(self._prune_loop(), name="prune-loop"),
                asyncio.create_task(self._layer_b_focus_loop(), name="layer-b-focus"),
                asyncio.create_task(self._reconnect_heal_loop(), name="reconnect-heal"),
                asyncio.create_task(self._spot_1d_loop(), name="spot-1d-loop"),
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
                    if self._ws_candle_buffer:
                        buffered = list(self._ws_candle_buffer)
                        written = await asyncio.to_thread(write_candles, self._writer, buffered)
                        del self._ws_candle_buffer[: len(buffered)]
                        self._candles_written += written
                        LOGGER.info("Drained %d buffered WS candles after backfill", len(buffered))
                    self._backfill_complete = True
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
            if self._ws is not None:
                await self._ws.stop()
            self._ob_worker.stop()
            await self._rest.close()
            await self._spot_rest.close()
            try:
                await asyncio.wait_for(self._flush_pending_writes(run_signals=False), timeout=10.0)
                await asyncio.to_thread(self._persist_health)
            except Exception as exc:
                LOGGER.warning("Final flush error during shutdown: %s", exc)
            self._telemetry.uninstall_gc_hook()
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
            series_list = await self._heal_queue.get()
            if not series_list:
                continue
            healed = await heal_reconnected_series(
                rest=self._rest,
                writer=self._writer,
                inst_map=self._inst_map,
                bar_limits=self._cfg.bar_limits,
                series_list=series_list,
                unhealed_series=self._unhealed_series,
                concurrency=max(self._cfg.collector.backfill_concurrency // 2, 2),
                on_error=self._telemetry.record_error,
            )
            self._candles_written += healed
            if healed > 0:
                for tf in {tf for _, tf in series_list}:
                    st = self._tf_batch_state.get(tf)
                    if st is not None:
                        st["tf_batch_gen"] = st.get("tf_batch_gen", 0) + 1
            if not self._unhealed_series:
                self._telemetry.clear_degraded("unhealed_series")

    def _record_tf_batch_progress(self, candles: Sequence[Candle]) -> None:
        """Advance tf_last_close_ms and tf_batch_state strictly for completed candles."""
        total_syms = len(self._instruments)
        touched_tfs: set[str] = set()
        for c in candles:
            if not c.is_closed:
                continue
            prev_close = self._tf_last_close_ms.get(c.tf, 0)
            if c.close_ts > prev_close:
                self._tf_last_close_ms[c.tf] = c.close_ts
            cur_open, syms = self._tf_ready_symbols.get(c.tf, (0, set()))
            if c.open_ts > cur_open:
                cur_open = c.open_ts
                syms = {c.symbol}
                self._tf_ready_symbols[c.tf] = (cur_open, syms)
            elif c.open_ts == cur_open:
                syms.add(c.symbol)
            touched_tfs.add(c.tf)

        for tf in touched_tfs:
            cur_open, syms = self._tf_ready_symbols.get(tf, (0, set()))
            prev_st = self._tf_batch_state.get(tf)
            prev_gen = prev_st["tf_batch_gen"] if prev_st is not None else 0
            self._tf_batch_state[tf] = {
                "tf_batch_gen": prev_gen + 1,
                "ready_symbols": len(syms),
                "total_symbols": total_syms,
                "bar_open_ms": cur_open,
                "bar_close_ms": self._tf_last_close_ms.get(tf, 0),
            }

    async def _flush_loop(self) -> None:
        interval = self._cfg.collector.candle_flush_interval_s
        while not self._stop_evt.is_set():
            await asyncio.sleep(interval)
            await self._flush_pending_writes(run_signals=True)

    async def _flush_pending_writes(self, *, run_signals: bool) -> None:
        # Flush force_orders BEFORE signals so Heatmap sees all liquidations up to close_ts
        if self._force_orders:
            fo_batch = list(self._force_orders)
            written_fo = await asyncio.to_thread(write_force_orders, self._writer, fo_batch)
            del self._force_orders[: len(fo_batch)]
            self._force_orders_written += written_fo

        batch: list[Candle] = []
        if self._live_candles:
            batch = list(self._live_candles)
            try:
                written = await asyncio.to_thread(write_candles, self._writer, batch)
            except Exception as exc:
                self._telemetry.add_degraded("candle_write")
                self._telemetry.record_error("candle_write")
                LOGGER.error("Failed to commit %d candles to market.db: %s", len(batch), exc)
                raise
            del self._live_candles[: len(batch)]
            self._candles_written += written
            self._telemetry.clear_degraded("candle_write")

        eval_candidates = list(batch)
        if run_signals and self._backfill_complete and self._incomplete_eval_bars:
            eval_candidates.extend(self._incomplete_eval_bars.values())

        if not eval_candidates:
            return

        if run_signals and self._backfill_complete:
            # 5m candles have no strategy evaluation, so mark their progress immediately
            completed: list[Candle] = [c for c in batch if c.is_closed and c.tf == "5m"]
            try:
                plans_n, alerts_n, ok_bars, failed_bars = (
                    await self._evaluate_closed_candles_chunked(eval_candidates)
                )
                completed.extend(ok_bars)
                for fb in failed_bars:
                    if len(self._incomplete_eval_bars) < 5000:
                        self._incomplete_eval_bars[(fb.symbol, fb.tf, fb.open_ts)] = fb
                for okb in ok_bars:
                    self._incomplete_eval_bars.pop((okb.symbol, okb.tf, okb.open_ts), None)
                if plans_n > 0 or alerts_n > 0:
                    LOGGER.info("SignalEngine emitted plans=%d alerts=%d", plans_n, alerts_n)
            except Exception as exc:
                for c in eval_candidates:
                    if c.is_closed and c.tf != "5m" and len(self._incomplete_eval_bars) < 5000:
                        self._incomplete_eval_bars[(c.symbol, c.tf, c.open_ts)] = c
                self._telemetry.record_error("signal_engine")
                LOGGER.exception("SignalEngine isolated error: %s", exc)
            if completed:
                self._record_tf_batch_progress(completed)
        elif batch:
            self._record_tf_batch_progress(batch)

    async def _evaluate_closed_candles_chunked(
        self,
        candles: Sequence[Candle],
        *,
        max_ticker_age_ms: int = 600_000,
    ) -> tuple[int, int, list[Candle], list[Candle]]:
        """Evaluate strategies/alerts in small chunks keyed by (market, symbol, tf, open_ts)."""
        now_ms = int(time.time() * 1000)
        targets: list[Candle] = []
        seen: set[tuple[str, str, str, int]] = set()
        # Sort by open_ts ascending so multiple bars of the same series evaluate chronologically
        for c in sorted(candles, key=lambda x: x.open_ts):
            if not c.is_closed or c.tf == "5m":
                continue
            if (c.symbol, c.tf) in self._unhealed_series:
                continue
            key = ("futures", c.symbol, c.tf, c.open_ts)
            if key in seen:
                continue
            seen.add(key)
            targets.append(c)

        plans_total = 0
        alerts_total = 0
        ok_bars: list[Candle] = []
        failed_bars: list[Candle] = []
        for i in range(0, len(targets), _SIGNAL_CHUNK_SIZE):
            if self._stop_evt.is_set():
                break
            chunk = targets[i : i + _SIGNAL_CHUNK_SIZE]
            p_n, a_n, c_ok, c_fail = await asyncio.to_thread(
                self._eval_chunk_sync, chunk, now_ms, max_ticker_age_ms
            )
            plans_total += p_n
            alerts_total += a_n
            ok_bars.extend(c_ok)
            failed_bars.extend(c_fail)
            await asyncio.sleep(0)
        return plans_total, alerts_total, ok_bars, failed_bars

    def _fresh_volume_24h(self, symbol: str, now_ms: int, max_age_ms: int) -> float:
        snap = self._latest_tickers.get(symbol)
        if (
            snap is not None
            and snap.volume_24h_usdt > 0.0
            and snap.ts_ticker_ms > 0
            and (now_ms - snap.ts_ticker_ms) <= max_age_ms
        ):
            return snap.volume_24h_usdt
        return 0.0

    def _eval_chunk_sync(
        self,
        chunk: Sequence[Candle],
        now_ms: int,
        max_ticker_age_ms: int,
    ) -> tuple[int, int, list[Candle], list[Candle]]:
        plans_written = 0
        alerts_written = 0
        ok_bars: list[Candle] = []
        failed_bars: list[Candle] = []
        for c in chunk:
            try:
                p_w, a_w = self._evaluate_single_bar_sync(c, now_ms, max_ticker_age_ms)
                plans_written += p_w
                alerts_written += a_w
                ok_bars.append(c)
            except Exception as exc:
                failed_bars.append(c)
                self._telemetry.record_error("signal_eval_bar")
                LOGGER.warning("Isolated bar evaluation error for %s %s: %s", c.symbol, c.tf, exc)
        return plans_written, alerts_written, ok_bars, failed_bars

    def _evaluate_single_bar_sync(
        self,
        c: Candle,
        now_ms: int,
        max_ticker_age_ms: int,
    ) -> tuple[int, int]:
        plans_written = 0
        alerts_written = 0
        snap = load_market_snapshot(
            self._writer,
            c.symbol,
            c.tf,
            limit=CANONICAL_CALC_WINDOW,
            include_oi=True,
            include_force_orders=True,
            as_of_open_ts=c.open_ts,
        )
        if snap is None or snap.n_bars < 30:
            return 0, 0
        ohlcv = OHLCVArrays.from_snapshot(snap)
        fo_pairs = [(fo.ts_ms, fo.price) for fo in snap.force_orders]
        vol_24h = self._fresh_volume_24h(c.symbol, now_ms, max_ticker_age_ms)

        # Compute all indicators ONCE on the canonical 500-bar snapshot
        liq = compute_liquidity_detector(ohlcv)
        hm = compute_liq_heatmap(ohlcv, force_orders=fo_pairs)
        neon = compute_neon_channel(ohlcv)
        disb = compute_disbalance_zones(ohlcv)
        div = compute_divergences(ohlcv)
        pd_res = compute_peak_dump(ohlcv, oi_fresh=snap.oi_available)

        last_idx = len(ohlcv) - 1
        bar_open_ts = int(ohlcv.open_ts[last_idx])
        bar_close_ts = (
            int(ohlcv.close_ts[last_idx])
            if ohlcv.close_ts is not None
            else bar_open_ts + TF_MS[c.tf] - 1
        )

        # Evaluate trading strategies on trading TFs (15m, 30m, 1h, 4h) with per-bar funnel
        bar_funnel = RejectionFunnel()
        bar_plans: list[TradePlan] = []
        if c.tf in ("15m", "1h", "4h"):
            plan = evaluate_profile_strategy(
                symbol=c.symbol,
                tf=c.tf,
                ohlcv=ohlcv,
                volume_24h_usdt=vol_24h,
                now_ms=now_ms,
                policy=self._policy,
                cooldown=self._cooldown,
                funnel=bar_funnel,
                force_orders=fo_pairs,
                precomputed_liq=liq,
                precomputed_hm=hm,
                precomputed_neon=neon,
                precomputed_disb=disb,
                precomputed_div=div,
            )
            if plan is not None:
                bar_plans.append(plan)

        if c.tf in ("15m", "30m"):
            pd_plan = evaluate_peak_dump_strategy(
                symbol=c.symbol,
                tf=c.tf,
                ohlcv=ohlcv,
                volume_24h_usdt=vol_24h,
                now_ms=now_ms,
                oi_fresh=snap.oi_available,
                policy=self._policy,
                cooldown=self._cooldown,
                funnel=bar_funnel,
                precomputed_pd=pd_res,
            )
            if pd_plan is not None:
                bar_plans.append(pd_plan)

        for k, cnt in bar_funnel.counts.items():
            self._funnel.counts[k] = self._funnel.counts.get(k, 0) + cnt

        # Build structured observations & exact indicator metrics
        active_zones = [z for z in liq.zones if z.state != "MITIGATED"]
        ft_last = [ft for ft in liq.first_touch_events if ft.bar_idx == last_idx]
        active_hm = [b for b in hm.bands if b.state == "ACTIVE"]
        disb_val = round(float(disb.score[last_idx]), 2)
        pd_code = int(pd_res.grade_code[last_idx])
        div_last = [s for s in div.signals if s.confirmed_idx == last_idx]

        observations: list[dict[str, Any]] = []
        if ft_last:
            ft0 = ft_last[-1]
            observations.append({
                "module": "Liquidity",
                "label": "Первое касание зоны",
                "detail": f"{ft0.zone.kind} ({ft0.zone.construct}, {ft0.zone.direction})",
                "tone": "bull" if ft0.zone.direction == "BULL" else "bear",
            })
        elif active_zones:
            traps = sum(1 for z in active_zones if "TRAP" in z.state)
            observations.append({
                "module": "Liquidity",
                "label": "Активные зоны",
                "detail": f"{len(active_zones)} нерасторгованных (ловушек: {traps})",
                "tone": "neutral",
            })
        if active_hm:
            high_cnt = sum(1 for b in active_hm if b.tier == "HIGH")
            observations.append({
                "module": "Heatmap",
                "label": "Пулы ликвидности",
                "detail": f"{len(active_hm)} активных (HIGH: {high_cnt})",
                "tone": "warn" if high_cnt > 0 else "neutral",
            })
        neon_low = neon.status.lower()
        neon_tone = "bull" if "ниже" in neon_low else ("bear" if "выше" in neon_low else "neutral")
        observations.append({
            "module": "Neon",
            "label": "Неоновый канал",
            "detail": neon.status,
            "tone": neon_tone,
        })
        observations.append({
            "module": "Disbalance",
            "label": f"Дисбаланс {disb_val:+.1f}",
            "detail": disb.status,
            "tone": "bull" if disb_val <= -55.0 else ("bear" if disb_val >= 55.0 else "neutral"),
        })
        if div_last:
            d0 = div_last[-1]
            observations.append({
                "module": "Дивергенции",
                "label": f"{d0.kind} ({d0.metric})",
                "detail": f"Сила {d0.strength:.1f}",
                "tone": "bull" if "BULL" in d0.kind else "bear",
            })
        if pd_code != 0:
            grade_lbl = {1: "DIAMOND", 2: "GOLDEN", 3: "SNIPER"}.get(abs(pd_code), "")
            z_v = float(pd_res.z_dev[last_idx])
            v_sp = float(pd_res.v_spike[last_idx])
            observations.append({
                "module": "Peak & Dump",
                "label": f"{grade_lbl} {'LONG' if pd_code > 0 else 'SHORT'}",
                "detail": f"Z={z_v:+.2f}, V={v_sp:.1f}x",
                "tone": "bull" if pd_code > 0 else "bear",
            })

        metrics = {
            "close": float(ohlcv.close[last_idx]),
            "disbalance": disb_val,
            "rsi": round(float(div.rsi[last_idx]), 2),
            "neon_mid": round(float(neon.mid[last_idx]), 6),
            "neon_status": neon.status,
            "active_zones": len(active_zones),
            "active_heatmap": len(active_hm),
            "peak_dump_code": pd_code,
            "oi_valid": bool(snap.oi_available),
            "volume_24h_usdt": round(vol_24h, 2),
            "bars_used": snap.n_bars,
        }

        chosen = resolve_conflicting_plans(bar_plans)
        had_conflict = len(bar_plans) > 1
        reasons: list[dict[str, Any]] = [
            {"code": code, "count": cnt} for code, cnt in sorted(bar_funnel.counts.items())
        ]
        if had_conflict and chosen is not None:
            dropped_strats = [p.strategy for p in bar_plans if p.plan_id != chosen.plan_id]
            reasons.append({"code": "CONFLICT_RESOLVED", "dropped": dropped_strats})

        is_trading_tf = c.tf in ("15m", "30m", "1h", "4h")
        trace_id = DecisionTraceRecord.make_trace_id(
            symbol=c.symbol, market="futures", tf=c.tf, bar_open_ts=bar_open_ts
        )

        if is_trading_tf and chosen is not None and chosen.expires_at_ms > now_ms:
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
            prefix = "Profile" if chosen.strategy == "profile_strategy" else "Peak&Dump"
            p_ok, a_ok = publish_trade_plan_and_alert(
                self._writer,
                chosen,
                title=f"{prefix} {chosen.direction} | {c.symbol} ({c.tf})",
                now_ms=now_ms,
                cooldown=self._cooldown,
                trace=trace,
            )
            if p_ok:
                plans_written += 1
            if a_ok:
                alerts_written += 1
        elif is_trading_tf:
            verdict: DecisionVerdict
            if chosen is not None and chosen.expires_at_ms <= now_ms:
                verdict = "REJECTED"
                reasons.append({"code": "EXPIRED_BEFORE_PUBLISH", "count": 1})
            elif "COOLDOWN" in bar_funnel.counts:
                verdict = "COOLDOWN"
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
                plan_id=None,
                expires_at_ms=0,
                observations_json=dumps_str(observations),
                reasons_json=dumps_str(reasons),
                metrics_json=dumps_str(metrics),
                calc_window=CANONICAL_CALC_WINDOW,
            )
            write_decision_trace(self._writer, trace)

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
                    self._spot_1d_ready = True
                    if updated_syms:
                        await asyncio.to_thread(self._evaluate_spot_1d_alerts, updated_syms)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._telemetry.record_error("spot_1d_loop")
                LOGGER.warning("Spot 1D refresh loop error: %s", exc)
            # Re-check every 10 minutes (picks up 00:00 UTC daily close promptly)
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._stop_evt.wait(), timeout=600.0)

    def _evaluate_spot_1d_alerts(self, spot_symbols: Sequence[str]) -> int:
        """Evaluate PT Зоны разворота strictly on real Binance Spot 1D candles (>= 180 bars)."""
        now_ms = int(time.time() * 1000)
        alerts_written = 0
        for sym in spot_symbols:
            snap = load_spot_market_snapshot(self._writer, sym, limit=CANONICAL_CALC_WINDOW)
            if snap is None or snap.n_bars < 180:
                continue
            ohlcv = OHLCVArrays.from_snapshot(snap)
            rev = compute_reversal_zones(ohlcv)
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
        current_sym: str | None = None
        last_5m_close = 0
        worker_task: asyncio.Task[None] | None = None
        try:
            while not self._stop_evt.is_set():
                focus_sym = (
                    await asyncio.to_thread(self._ob_worker.read_ui_focus_symbol)
                    or "BTC/USDT:USDT"
                )
                inst = self._inst_map.get(focus_sym) or (
                    self._instruments[0] if self._instruments else None
                )
                target_ex = inst.exchange_id.upper() if inst is not None else None
                target_sym = inst.symbol if inst is not None else focus_sym
                cur_5m_close = self._tf_last_close_ms.get("5m", 0)
                if target_ex is not None and (
                    target_ex != current_ex_id or (worker_task is not None and worker_task.done())
                ):
                    if worker_task is not None:
                        self._ob_worker.stop()
                        try:
                            await asyncio.wait_for(worker_task, timeout=4.0)
                        except (TimeoutError, asyncio.CancelledError, Exception):
                            worker_task.cancel()
                            await asyncio.gather(worker_task, return_exceptions=True)
                    current_ex_id = target_ex
                    current_sym = target_sym
                    last_5m_close = cur_5m_close
                    med_vol = await asyncio.to_thread(
                        load_median_5m_quote_volume,
                        self._writer,
                        target_sym,
                        fallback_24h_vol=inst.volume_24h_usdt if inst is not None else 0.0,
                    )
                    tick_sz = inst.tick_size if inst is not None and inst.tick_size > 0 else 0.01
                    worker_task = asyncio.create_task(
                        self._ob_worker.run_for_symbols(
                            [target_ex],
                            median_5m_vol_map={target_ex: med_vol},
                            tick_size_map={target_ex: tick_sz},
                        ),
                        name=f"layer-b-{target_ex}",
                    )
                    LOGGER.info("Layer B focus switched to %s (med5m=%.0f)", target_ex, med_vol)
                elif (
                    current_ex_id is not None
                    and current_sym is not None
                    and cur_5m_close > last_5m_close
                ):
                    last_5m_close = cur_5m_close
                    med_vol = await asyncio.to_thread(
                        load_median_5m_quote_volume,
                        self._writer,
                        current_sym,
                        fallback_24h_vol=inst.volume_24h_usdt if inst is not None else 0.0,
                    )
                    self._ob_worker.update_median_5m_vol(current_ex_id, med_vol)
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
                    self._flushed_quote_ts[sym] = ts_pair
            if changed:
                await asyncio.to_thread(write_latest_quotes_tickers, self._writer, changed)

    async def _context_flush_loop(self) -> None:
        interval = self._cfg.collector.context_flush_interval_s
        while not self._stop_evt.is_set():
            await asyncio.sleep(interval)
            if self._latest_tickers:
                snaps = list(self._latest_tickers.values())
                await asyncio.to_thread(write_ticker_snapshots, self._writer, snaps)

    async def _oi_funding_loop(self) -> None:
        interval = self._cfg.collector.oi_poll_interval_s
        batch_size = max(self._cfg.collector.oi_batch_max_symbols, 1)
        while not self._stop_evt.is_set():
            started = time.monotonic()
            try:
                written, self._oi_cursor, errs = await run_oi_funding_cycle(
                    rest=self._rest,
                    writer=self._writer,
                    instruments=self._instruments,
                    latest_tickers=self._latest_tickers,
                    cursor=self._oi_cursor,
                    batch_size=batch_size,
                    stop_evt=self._stop_evt,
                )
                self._oi_points_written += written
                self._oi_errors += errs
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._telemetry.record_error("oi_funding")
                LOGGER.warning("OI/funding poll cycle error: %s", exc)
            await asyncio.sleep(max(interval - (time.monotonic() - started), 5.0))

    async def _run_chunked_prune(self) -> None:
        """Prune each TF separately in worker thread with event-loop yields (lagMax < 1s)."""
        deleted = 0
        for tf, limit in self._cfg.bar_limits.items():
            if self._stop_evt.is_set():
                return
            deleted += await asyncio.to_thread(prune_candles_for_tf, self._writer, tf, limit)
            await asyncio.sleep(0)
        aux_del, ckpt = await asyncio.to_thread(
            prune_auxiliary_tables, self._writer, int(time.time() * 1000)
        )
        self._telemetry.wal_checkpoint = ckpt
        if deleted > 0 or aux_del > 0:
            LOGGER.info("Pruned candles=%d aux_rows=%d wal=%s", deleted, aux_del, ckpt)

    async def _prune_loop(self) -> None:
        interval = self._cfg.collector.prune_interval_s
        while not self._stop_evt.is_set():
            await asyncio.sleep(interval)
            if self._backfill_complete:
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
                "HEALTH syms=%d(bx=%d,vst=%d) ws=%d/%d(rc=%d) bf=%s deg=%s c=%d oi=%d "
                "cpu=%.2f%% lag95=%.2fms lagMax=%.2fms gcMax=%.2fms",
                h["symbols_total"],
                h["symbols_bingx"],
                h["symbols_bingx_vst"],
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
