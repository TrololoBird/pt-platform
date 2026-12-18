"""Backfill and WS-reconnect gap-healing runners for pt-collector."""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Mapping, Sequence

from pt_platform.collector.backfill import BinanceRestBackfill
from pt_platform.collector.telemetry import CollectorTelemetry
from pt_platform.core.types import (
    TF_MS,
    Candle,
    Instrument,
    OiFundingPoint,
    TickerSnapshot,
    Timeframe,
)
from pt_platform.storage.db import DBWriter
from pt_platform.storage.market_store import (
    get_candle_series_state,
    write_candles,
    write_oi_funding,
)

LOGGER = logging.getLogger("pt_platform.collector.backfill_runner")


async def run_initial_backfill(
    *,
    rest: BinanceRestBackfill,
    writer: DBWriter,
    instruments: Sequence[Instrument],
    timeframes: Sequence[Timeframe],
    bar_limits: Mapping[Timeframe, int],
    concurrency: int,
    ws_ready_ms: int,
    stop_evt: asyncio.Event,
    telemetry: CollectorTelemetry,
) -> int:
    """Execute zero-gap REST backfill up to *ws_ready_ms* with commit-before-clear batching."""
    sem = asyncio.Semaphore(max(concurrency, 1))
    existing = get_candle_series_state(writer)
    total_jobs = len(instruments) * len(timeframes)
    done_jobs = 0
    skipped_jobs = 0
    candles_written = 0
    pending_batch: list[Candle] = []

    async def _worker(inst: Instrument, tf: Timeframe) -> None:
        nonlocal done_jobs, skipped_jobs, candles_written
        if stop_evt.is_set():
            return
        target_limit = bar_limits[tf]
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
            if stop_evt.is_set():
                return
            try:
                candles, rem_gaps = await rest.fetch_klines_window(
                    symbol=inst.symbol,
                    exchange_id=inst.exchange_id,
                    tf=tf,
                    limit=fetch_limit,
                    end_ms=ws_ready_ms,
                )
                if rem_gaps > 0:
                    telemetry.record_error("backfill_gaps")
                if candles:
                    pending_batch.extend(candles)
                    if len(pending_batch) >= 5_000:
                        batch = list(pending_batch)
                        written = write_candles(writer, batch)
                        del pending_batch[: len(batch)]
                        candles_written += written
            except Exception as exc:
                telemetry.record_error("backfill_fetch")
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

    tasks = [asyncio.create_task(_worker(inst, tf)) for inst in instruments for tf in timeframes]
    try:
        await asyncio.gather(*tasks)
    except asyncio.CancelledError:
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        raise
    if pending_batch:
        batch = list(pending_batch)
        candles_written += write_candles(writer, batch)
        del pending_batch[: len(batch)]
    return candles_written


async def heal_reconnected_series(
    *,
    rest: BinanceRestBackfill,
    writer: DBWriter,
    inst_map: Mapping[str, Instrument],
    bar_limits: Mapping[Timeframe, int],
    series_list: Sequence[tuple[str, Timeframe]],
    unhealed_series: set[tuple[str, str]],
    concurrency: int,
    telemetry: CollectorTelemetry,
) -> int:
    """Backfill missed candles after WS shard reconnect from last saved open_ts."""
    sem = asyncio.Semaphore(max(concurrency, 2))
    existing = get_candle_series_state(writer)
    now_ms = int(time.time() * 1000)
    candles_written = 0

    async def _heal_one(sym: str, tf: Timeframe) -> None:
        nonlocal candles_written
        inst = inst_map.get(sym)
        if inst is None:
            unhealed_series.discard((sym, tf))
            return
        prev = existing.get((sym, tf))
        tf_ms = TF_MS[tf]
        limit = bar_limits[tf]
        if prev is not None:
            missing = int(max((now_ms - prev[1]) // tf_ms, 0))
            limit = min(max(missing + 3, 5), limit)
        async with sem:
            try:
                candles, _ = await rest.fetch_klines_window(
                    symbol=sym,
                    exchange_id=inst.exchange_id,
                    tf=tf,
                    limit=limit,
                    end_ms=now_ms,
                )
                if candles:
                    candles_written += write_candles(writer, candles)
                unhealed_series.discard((sym, tf))
            except Exception as exc:
                telemetry.record_error("reconnect_heal")
                LOGGER.warning("Reconnect heal failed for %s %s: %s", sym, tf, exc)

    await asyncio.gather(*(_heal_one(sym, tf) for sym, tf in series_list))
    return candles_written


def parse_reconnected_kline_series(
    streams: Sequence[str],
    ex_id_to_inst: Mapping[str, Instrument],
) -> list[tuple[str, Timeframe]]:
    """Extract `(symbol, tf)` pairs from reconnected shard stream names."""
    affected: list[tuple[str, Timeframe]] = []
    for s in streams:
        if "@kline_" not in s:
            continue
        ex_part, tf_part = s.split("@kline_", 1)
        inst = ex_id_to_inst.get(ex_part.upper())
        if inst is not None and tf_part in TF_MS:
            tf: Timeframe = tf_part  # type: ignore[assignment]
            affected.append((inst.symbol, tf))
    return affected


async def run_oi_funding_cycle(
    *,
    rest: BinanceRestBackfill,
    writer: DBWriter,
    instruments: Sequence[Instrument],
    latest_tickers: Mapping[str, TickerSnapshot],
    cursor: int,
    batch_size: int,
    stop_evt: asyncio.Event,
) -> tuple[int, int]:
    """Run one rotated OI + bulk funding poll cycle; return `(written, next_cursor)`."""
    funding_map = await rest.fetch_funding_rates_bulk()
    if funding_map:
        write_oi_funding(writer, list(funding_map.values()))
    n_inst = len(instruments)
    if n_inst == 0:
        return 0, 0
    take = min(max(batch_size, 1), n_inst)
    targets = [instruments[(cursor + i) % n_inst] for i in range(take)]
    next_cursor = (cursor + take) % n_inst
    oi_batch: list[OiFundingPoint] = []
    written = 0
    for inst in targets:
        if stop_evt.is_set():
            break
        f_pt = funding_map.get(inst.symbol)
        snap = latest_tickers.get(inst.symbol)
        mark_p = (
            f_pt.mark_price
            if f_pt is not None and f_pt.mark_price > 0
            else (snap.mark_price if snap is not None else 0.0)
        )
        pt = await rest.fetch_open_interest_symbol(
            inst.symbol,
            mark_price=mark_p,
            funding_rate=f_pt.funding_rate if f_pt is not None else 0.0,
            index_price=f_pt.index_price if f_pt is not None else 0.0,
            next_funding_ts=f_pt.next_funding_ts if f_pt is not None else 0,
        )
        if pt is not None:
            oi_batch.append(pt)
            if len(oi_batch) >= 25:
                written += write_oi_funding(writer, oi_batch)
                oi_batch.clear()
    if oi_batch:
        written += write_oi_funding(writer, oi_batch)
    return written, next_cursor

