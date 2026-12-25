"""Binance USD-M REST discovery, BingX Live/VST mapping, backfill, heal, and OI/funding rotation."""

from __future__ import annotations

import asyncio
import logging
import math
import time
from collections.abc import Callable, Mapping, Sequence
from typing import Any

import ccxt.async_support as ccxt_async

from pt_platform.core.types import (
    TF_MS,
    Candle,
    Instrument,
    OiFundingPoint,
    SpotInstrument,
    TickerSnapshot,
    Timeframe,
    is_timeframe,
)
from pt_platform.storage.db import DBWriter
from pt_platform.storage.market_store import (
    get_candle_series_state,
    get_series_max_open_ts,
    get_spot_1d_gaps,
    get_spot_1d_series_state,
    write_candles,
    write_oi_funding,
    write_spot_candles_1d,
    write_spot_instruments,
)

LOGGER = logging.getLogger("pt_platform.collector.backfill")

_MAX_KLINE_LIMIT = 1000
_BACKFILL_FLUSH_BATCH = 5_000


class AsyncWeightBudget:
    """Async token-bucket rate budget for Binance REST weight / request pacing."""

    def __init__(self, rate_per_sec: float, capacity: float) -> None:
        if rate_per_sec <= 0 or capacity <= 0:
            raise ValueError("rate_per_sec and capacity must be positive")
        self._rate = float(rate_per_sec)
        self._capacity = float(capacity)
        self._tokens = float(capacity)
        self._last_refill = time.monotonic()
        self._lock = asyncio.Lock()

    async def acquire(self, cost: float = 1.0) -> None:
        async with self._lock:
            while True:
                now = time.monotonic()
                elapsed = now - self._last_refill
                self._tokens = min(self._capacity, self._tokens + elapsed * self._rate)
                self._last_refill = now
                if self._tokens >= cost:
                    self._tokens -= cost
                    return
                wait_s = (cost - self._tokens) / self._rate
                await asyncio.sleep(max(wait_s, 0.01))


def detect_candle_gaps(open_timestamps: Sequence[int], tf_ms: int) -> list[tuple[int, int]]:
    """Return all (prev_open_ts, open_ts) pairs where open_ts - prev_open_ts > tf_ms."""
    if tf_ms <= 0:
        raise ValueError(f"tf_ms must be positive, got {tf_ms}")
    gaps: list[tuple[int, int]] = []
    if len(open_timestamps) < 2:
        return gaps
    ordered = sorted(open_timestamps)
    for idx in range(1, len(ordered)):
        prev_ts = ordered[idx - 1]
        curr_ts = ordered[idx]
        if curr_ts - prev_ts > tf_ms:
            gaps.append((prev_ts, curr_ts))
    return gaps


def last_closed_open_ts(now_ms: int, tf_ms: int) -> int:
    """Return open_ts of the most recently closed candle at *now_ms*."""
    return ((now_ms // tf_ms) - 1) * tf_ms


def _kline_weight(limit: int) -> float:
    if limit < 100:
        return 1.0
    if limit < 500:
        return 2.0
    if limit <= 1000:
        return 5.0
    return 10.0


def _precision_digits(value: Any, fallback: int = 4) -> int:
    if isinstance(value, int):
        return max(value, 0)
    if isinstance(value, float) and value > 0:
        text = f"{value:.12f}".rstrip("0")
        if "." in text:
            return len(text.split(".", 1)[1])
        return 0
    return fallback


def _parse_raw_klines(
    symbol: str,
    tf: Timeframe,
    rows: Sequence[Sequence[Any]],
    *,
    max_close_ts: int,
) -> list[Candle]:
    candles: list[Candle] = []
    for row in rows:
        if len(row) < 11:
            continue
        open_ts = int(row[0])
        close_ts = int(row[6])
        if close_ts > max_close_ts:
            continue
        step = TF_MS[tf]
        if open_ts < 0 or open_ts % step or close_ts != open_ts + step - 1:
            LOGGER.warning("Ignoring malformed kline interval for %s %s at %d", symbol, tf, open_ts)
            continue
        candles.append(
            Candle(
                symbol=symbol,
                tf=tf,
                open_ts=open_ts,
                close_ts=close_ts,
                open=float(row[1]),
                high=float(row[2]),
                low=float(row[3]),
                close=float(row[4]),
                volume=float(row[5]),
                quote_volume=float(row[7]),
                taker_buy_quote_volume=float(row[10]),
                trades_count=int(row[8]),
                is_closed=True,
            )
        )
    return candles


async def _fetch_bingx_swap_symbols(*, sandbox: bool) -> set[str]:
    bingx = ccxt_async.bingx(
        {
            "enableRateLimit": True,
            "options": {"defaultType": "swap"},
        }
    )
    if sandbox:
        bingx.set_sandbox_mode(True)
    try:
        markets = await bingx.load_markets()
    finally:
        await bingx.close()

    tradable: set[str] = set()
    for market in markets.values():
        if not isinstance(market, dict):
            continue
        if (
            market.get("active")
            and market.get("swap")
            and market.get("linear")
            and market.get("quote") == "USDT"
        ):
            sym = market.get("symbol")
            if isinstance(sym, str):
                tradable.add(sym)
    if not tradable:
        raise RuntimeError(f"Empty BingX swap catalog (sandbox={sandbox})")
    return tradable


async def fetch_bingx_catalogs() -> tuple[set[str] | None, set[str] | None, int]:
    """Load public BingX Live and VST USDT-M swap catalogs separately."""
    checked_ms = int(time.time() * 1000)
    live_syms: set[str] | None = None
    vst_syms: set[str] | None = None
    try:
        live_syms = await _fetch_bingx_swap_symbols(sandbox=False)
        LOGGER.info("Loaded %d active BingX LIVE USDT-M swap symbols", len(live_syms))
    except (ccxt_async.BaseError, OSError, ValueError, KeyError, TypeError, RuntimeError) as exc:
        LOGGER.warning("Failed to load BingX LIVE catalog: %s", exc)
    try:
        vst_syms = await _fetch_bingx_swap_symbols(sandbox=True)
        LOGGER.info("Loaded %d active BingX VST USDT-M swap symbols", len(vst_syms))
    except (ccxt_async.BaseError, OSError, ValueError, KeyError, TypeError, RuntimeError) as exc:
        LOGGER.warning("Failed to load BingX VST catalog: %s", exc)
    return live_syms, vst_syms, checked_ms


def parse_reconnected_kline_series(
    streams: Sequence[str],
    ex_id_to_inst: Mapping[str, Instrument],
) -> list[tuple[str, Timeframe]]:
    """Extract `(symbol, tf)` pairs from WS kline stream names on a shard."""
    out: list[tuple[str, Timeframe]] = []
    for s in streams:
        if "@kline_" not in s:
            continue
        ex_raw, tf_raw = s.split("@kline_", 1)
        inst = ex_id_to_inst.get(ex_raw.upper())
        if inst is not None and is_timeframe(tf_raw):
            tf: Timeframe = tf_raw
            out.append((inst.symbol, tf))
    return out


def cached_bingx_catalog(writer: DBWriter) -> dict[str, tuple[bool, bool, int]]:
    """Use stored eligibility without claiming a new exchange check."""
    rows = writer.fetchall(
        "SELECT symbol, tradable_on_bingx_live, tradable_on_bingx_vst, bingx_checked_ms, "
        "tradable_on_bingx FROM instruments"
    )
    LOGGER.info("Read %d stored BingX instrument records", len(rows))
    out: dict[str, tuple[bool, bool, int]] = {}
    for r in rows:
        checked = int(r[3])
        live = bool(r[1])
        vst = bool(r[2])
        if checked == 0 and not live and not vst and bool(r[4]):
            live = vst = True
        out[r[0]] = (live, vst, checked)
    return out


def _catalog_flags(
    symbol: str,
    cached: tuple[bool, bool, int],
    live: set[str] | None,
    vst: set[str] | None,
    checked_ms: int,
) -> tuple[bool, bool, int]:
    # One timestamp covers both venues. Advance only after both checks succeeded.
    return (
        cached[0] if live is None else symbol in live,
        cached[1] if vst is None else symbol in vst,
        cached[2] if live is None or vst is None else checked_ms,
    )


class BinanceRestBackfill:
    """Single ccxt.async_support.binanceusdm client for discovery, backfill, heal, OI/funding."""

    def __init__(
        self,
        *,
        backfill_weight_per_sec: float = 32.0,
        oi_requests_per_sec: float = 4.0,
    ) -> None:
        self._exchange = ccxt_async.binanceusdm(
            {
                "enableRateLimit": True,
                "options": {"defaultType": "swap"},
            }
        )
        self._kline_budget = AsyncWeightBudget(rate_per_sec=backfill_weight_per_sec, capacity=40.0)
        self._oi_budget = AsyncWeightBudget(rate_per_sec=oi_requests_per_sec, capacity=8.0)

    async def exchange_time(self) -> int:
        timestamp = await self._exchange.fetch_time()
        if not timestamp:
            raise ValueError("Binance server time missing")
        return timestamp

    async def close(self) -> None:
        await self._exchange.close()

    async def discover_instruments(
        self, cached_catalog: Mapping[str, tuple[bool, bool, int]], *, refresh: bool = True,
    ) -> list[Instrument]:
        """Discover all active Binance USD-M USDT perpetuals and mark BingX Live/VST flags."""
        live_syms: set[str] | None = None
        vst_syms: set[str] | None = None
        checked_ms = 0
        if refresh:
            live_syms, vst_syms, checked_ms = await fetch_bingx_catalogs()
        markets = await self._exchange.load_markets()

        tickers: dict[str, Any] = {}
        try:
            tickers = await self._exchange.fetch_tickers()
        except (ccxt_async.BaseError, OSError, ValueError, RuntimeError) as exc:
            LOGGER.warning("Initial fetch_tickers failed (will populate via WS): %s", exc)

        now_ms = int(time.time() * 1000)
        instruments: list[Instrument] = []
        for market in markets.values():
            if not isinstance(market, dict):
                continue
            info = market.get("info") or {}
            if not (
                market.get("active")
                and market.get("swap")
                and market.get("linear")
                and market.get("quote") == "USDT"
                and market.get("contract")
                and info.get("status") == "TRADING"
                and info.get("contractType") == "PERPETUAL"
            ):
                continue

            symbol = str(market["symbol"])
            exchange_id = str(market["id"])
            base = str(market["base"])
            quote = str(market["quote"])
            precision = market.get("precision") or {}
            limits = market.get("limits") or {}
            amount_limits = limits.get("amount") or {}
            cost_limits = limits.get("cost") or {}

            tick_size = float(precision.get("price") or 0.0)
            step_size = float(precision.get("amount") or 0.0)
            min_qty = float(amount_limits.get("min") or 0.0)
            min_notional = float(cost_limits.get("min") or 0.0)

            ticker = tickers.get(symbol)
            vol_24h = 0.0
            if isinstance(ticker, dict) and ticker.get("quoteVolume") is not None:
                vol_24h = float(ticker["quoteVolume"])

            on_live, on_vst, bingx_checked_ms = _catalog_flags(
                symbol, cached_catalog.get(symbol, (False, False, 0)),
                live_syms, vst_syms, checked_ms,
            )
            instruments.append(
                Instrument(
                    symbol=symbol,
                    exchange_id=exchange_id,
                    base=base,
                    quote=quote,
                    tick_size=tick_size,
                    step_size=step_size,
                    min_qty=min_qty,
                    min_notional=min_notional,
                    price_precision=_precision_digits(precision.get("price"), fallback=4),
                    amount_precision=_precision_digits(precision.get("amount"), fallback=3),
                    volume_24h_usdt=vol_24h,
                    tradable_on_bingx=(on_live or on_vst),
                    tradable_on_bingx_live=on_live,
                    tradable_on_bingx_vst=on_vst,
                    bingx_checked_ms=bingx_checked_ms,
                    is_active=True,
                    updated_at_ms=now_ms,
                )
            )

        instruments.sort(
            key=lambda inst: (inst.tradable_on_bingx, inst.volume_24h_usdt),
            reverse=True,
        )
        LOGGER.info(
            "Discovered %d active Binance USD-M pairs (BingX live=%d, vst=%d)",
            len(instruments),
            sum(1 for i in instruments if i.tradable_on_bingx_live),
            sum(1 for i in instruments if i.tradable_on_bingx_vst),
        )
        return instruments

    async def fetch_klines_window(
        self,
        *,
        symbol: str,
        exchange_id: str,
        tf: Timeframe,
        limit: int,
        end_ms: int,
    ) -> tuple[list[Candle], int]:
        """Fetch exactly up to *limit* closed candles ending at or before the last closed bar."""
        tf_ms = TF_MS[tf]
        eff_now = end_ms
        expected_last_open = last_closed_open_ts(eff_now, tf_ms)
        strict_end_ms = expected_last_open + tf_ms - 1

        # Request limit + 1 so dropping any unclosed tail never causes -1 bar underfetch
        req_limit = min(max(limit, 1) + 1, _MAX_KLINE_LIMIT)
        raw = await self._request_klines(
            exchange_id=exchange_id,
            tf=tf,
            limit=req_limit,
            end_ms=strict_end_ms,
        )
        candles = _parse_raw_klines(symbol, tf, raw, max_close_ts=strict_end_ms)
        by_open_ts = {c.open_ts: c for c in candles}

        gaps = detect_candle_gaps(list(by_open_ts.keys()), tf_ms)
        for prev_ts, next_ts in gaps:
            missing_bars = int((next_ts - prev_ts) // tf_ms) - 1
            if missing_bars <= 0:
                continue
            heal_raw = await self._request_klines(
                exchange_id=exchange_id,
                tf=tf,
                limit=min(missing_bars + 2, _MAX_KLINE_LIMIT),
                start_ms=prev_ts + tf_ms,
                end_ms=next_ts - 1,
            )
            for candle in _parse_raw_klines(symbol, tf, heal_raw, max_close_ts=strict_end_ms):
                by_open_ts[candle.open_ts] = candle

        ordered = [by_open_ts[ts] for ts in sorted(by_open_ts)]
        if len(ordered) > limit:
            ordered = ordered[-limit:]
        remaining_gaps = len(detect_candle_gaps([c.open_ts for c in ordered], tf_ms))
        return ordered, remaining_gaps

    async def _request_klines(
        self,
        *,
        exchange_id: str,
        tf: Timeframe,
        limit: int,
        start_ms: int | None = None,
        end_ms: int | None = None,
    ) -> list[list[Any]]:
        params: dict[str, Any] = {
            "symbol": exchange_id,
            "interval": tf,
            "limit": limit,
        }
        if start_ms is not None:
            params["startTime"] = start_ms
        if end_ms is not None:
            params["endTime"] = end_ms

        weight = _kline_weight(limit)
        for attempt in range(3):
            await self._kline_budget.acquire(weight)
            try:
                kline_fn: Any = self._exchange.fapiPublicGetKlines
                resp: Any = await kline_fn(params)
                return resp if isinstance(resp, list) else []
            except (ccxt_async.RateLimitExceeded, ccxt_async.DDoSProtection) as exc:
                backoff_s = 2.0 * (attempt + 1)
                LOGGER.warning("Rate limit on klines %s %s: %s", exchange_id, tf, exc)
                await asyncio.sleep(backoff_s)
            except ccxt_async.NetworkError as exc:
                if attempt == 2:
                    raise
                LOGGER.warning("Network error on klines %s %s: %s", exchange_id, tf, exc)
                await asyncio.sleep(1.0 * (attempt + 1))
        return []

    async def fetch_funding_rates_bulk(
        self,
        *,
        active_symbols: set[str] | None = None,
    ) -> dict[str, OiFundingPoint]:
        """Bulk-fetch funding rates & mark/index prices, filtered to *active_symbols*."""
        await self._kline_budget.acquire(1.0)
        raw = await self._exchange.fetch_funding_rates()
        now_ms = int(time.time() * 1000)
        points: dict[str, OiFundingPoint] = {}
        for symbol, item in raw.items():
            if active_symbols is not None and symbol not in active_symbols:
                continue
            # CCXT binanceusdm puts nextFundingTime in `fundingTimestamp`
            next_ts = int(item.get("fundingTimestamp") or item.get("nextFundingTimestamp") or 0)
            points[symbol] = OiFundingPoint(
                symbol=symbol,
                ts_ms=int(item.get("timestamp") or now_ms),
                open_interest=0.0,
                open_interest_usdt=0.0,
                funding_rate=float(item.get("fundingRate") or 0.0),
                mark_price=float(item.get("markPrice") or 0.0),
                index_price=float(item.get("indexPrice") or 0.0),
                next_funding_ts=next_ts,
            )
        return points

    async def fetch_open_interest_symbol(
        self,
        symbol: str,
        *,
        mark_price: float = 0.0,
        funding_rate: float = 0.0,
        index_price: float = 0.0,
        next_funding_ts: int = 0,
    ) -> OiFundingPoint | None:
        """Rate-budgeted per-symbol open interest fetch."""
        await self._oi_budget.acquire(1.0)
        try:
            data = await self._exchange.fetch_open_interest(symbol)
        except (ccxt_async.RateLimitExceeded, ccxt_async.DDoSProtection) as exc:
            LOGGER.warning("Rate limit on fetch_open_interest(%s): %s", symbol, exc)
            await asyncio.sleep(2.0)
            return None
        except (ccxt_async.BaseError, OSError, ValueError, RuntimeError) as exc:
            LOGGER.warning("fetch_open_interest(%s) failed: %s", symbol, exc)
            return None

        ts_ms = data.get("timestamp")
        if not isinstance(ts_ms, int) or isinstance(ts_ms, bool) or ts_ms <= 0:
            LOGGER.warning("OI measurement for %s has no valid exchange timestamp", symbol)
            return None
        raw_amount = data.get("openInterestAmount")
        raw_value = data.get("openInterestValue")
        if isinstance(raw_amount, bool) or isinstance(raw_value, bool):
            LOGGER.warning("Boolean OI observation for %s", symbol)
            return None
        try:
            oi_amount = float(raw_amount or 0.0)
            oi_value = float(raw_value or 0.0)
        except (TypeError, ValueError) as exc:
            LOGGER.warning("Invalid OI measurement for %s: %s", symbol, exc)
            return None
        if oi_value == 0.0 and oi_amount > 0.0 and mark_price > 0.0:
            oi_value = oi_amount * mark_price
        if not all(math.isfinite(v) and v >= 0.0 for v in (oi_amount, oi_value)):
            LOGGER.warning("Nonfinite or negative OI measurement for %s", symbol)
            return None
        return OiFundingPoint(
            symbol=symbol,
            ts_ms=ts_ms,
            open_interest=oi_amount,
            open_interest_usdt=oi_value,
            funding_rate=funding_rate,
            mark_price=mark_price,
            index_price=index_price,
            next_funding_ts=next_funding_ts,
        )


def recent_gap_windows(
    writer: DBWriter, timeframes: Sequence[Timeframe], cutoff: int,
    bar_limits: Mapping[Timeframe, int] | None = None,
) -> dict[tuple[str, str], int]:
    """Find internal or leading holes across the configured history and last two days.

    Missing tail bars alone are handled by the incremental request.
    """
    gaps = {}
    for tf in timeframes:
        step = TF_MS[tf]
        end = cutoff // step * step
        size = max(48 * 3600000 // step, bar_limits[tf] if bar_limits is not None else 0)
        if size > _MAX_KLINE_LIMIT:
            continue
        for row in writer.fetchall(
            """SELECT symbol FROM candles WHERE tf=? AND open_ts>=? AND open_ts<?
               GROUP BY symbol
               HAVING count(*) != count(CASE WHEN close_ts=open_ts+?-1 AND open_ts%?=0
                                            THEN 1 END)
                   OR count(*) < ?-(?-max(open_ts))/?""",
            (tf, end - size * step, end, step, step, size, end - step, step),
        ):
            gaps[row["symbol"], tf] = size
    return gaps


def _series_contiguous_through(
    writer: DBWriter, symbol: str, tf: Timeframe, expected_open: int, limit: int,
) -> bool:
    """Prove the persisted window ends at the expected closed bar without a hole.

    A young listing may have fewer leading bars, but no internal gaps or stale tail.
    """
    step = TF_MS[tf]
    row = writer.fetchone(
        """SELECT count(*) AS n, min(open_ts) AS first_open, max(open_ts) AS last_open,
                  count(CASE WHEN close_ts=open_ts+?-1 AND open_ts%?=0 THEN 1 END) AS valid
           FROM candles WHERE symbol=? AND tf=? AND open_ts BETWEEN ? AND ?""",
        (step, step, symbol, tf, expected_open - (limit - 1) * step, expected_open),
    )
    return bool(
        row is not None and row["n"] > 0 and row["last_open"] == expected_open
        and row["n"] == row["valid"] == (expected_open - row["first_open"]) // step + 1
    )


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
    on_error: Any | None = None,
) -> tuple[int, list[tuple[str, Timeframe]]]:
    """Run incremental zero-gap backfill across all `(symbol, tf)` pairs.

    Returns `(candles_written, failed_or_gapped_series)`.
    """
    existing = await asyncio.to_thread(get_candle_series_state, writer)
    holes = await asyncio.to_thread(recent_gap_windows, writer, timeframes, ws_ready_ms, bar_limits)
    jobs: list[tuple[Instrument, Timeframe, int]] = []
    skipped = 0
    for inst in instruments:
        for tf in timeframes:
            target = bar_limits[tf]
            tf_ms = TF_MS[tf]
            expected_open = last_closed_open_ts(ws_ready_ms, tf_ms)
            prev = existing.get((inst.symbol, tf))
            if prev is not None:
                prev_cnt, prev_max_ts = prev
                missing = max(int((expected_open - prev_max_ts) // tf_ms), 0)
                window = holes.get((inst.symbol, tf), 0)
                if window and prev_cnt >= target and missing < window:
                    jobs.append((inst, tf, window))
                    continue
                if prev_cnt >= target and missing == 0:
                    skipped += 1
                    continue
                if prev_cnt >= target and missing < target:
                    jobs.append((inst, tf, min(missing + 3, target)))
                    continue
            jobs.append((inst, tf, target))

    total_series = len(instruments) * len(timeframes)
    LOGGER.info(
        "Backfill plan: %d total series (%d up-to-date, %d to fetch)",
        total_series,
        skipped,
        len(jobs),
    )

    sem = asyncio.Semaphore(max(concurrency, 1))
    pending: list[Candle] = []
    pending_lock = asyncio.Lock()
    failed_series: list[tuple[str, Timeframe]] = []
    needs_verification: list[tuple[str, Timeframe]] = []
    completed = 0
    written_total = 0

    async def _flush_pending_locked() -> None:
        nonlocal written_total
        if not pending:
            return
        batch = list(pending)
        written = await asyncio.to_thread(write_candles, writer, batch)
        del pending[: len(batch)]
        written_total += written

    async def _worker(inst: Instrument, tf: Timeframe, limit: int) -> None:
        nonlocal completed
        if stop_evt.is_set():
            return
        async with sem:
            if stop_evt.is_set():
                return
            try:
                candles, gaps = await rest.fetch_klines_window(
                    symbol=inst.symbol,
                    exchange_id=inst.exchange_id,
                    tf=tf,
                    limit=limit,
                    end_ms=ws_ready_ms,
                )
                expected_open = last_closed_open_ts(ws_ready_ms, TF_MS[tf])
                if gaps > 0 or not candles or candles[-1].open_ts != expected_open:
                    LOGGER.warning("Incomplete backfill for %s %s", inst.symbol, tf)
                    failed_series.append((inst.symbol, tf))
                elif len(candles) < bar_limits[tf]:
                    # Full, aligned, contiguous REST windows need no second DB scan.
                    needs_verification.append((inst.symbol, tf))
            except (ccxt_async.BaseError, OSError, ValueError, RuntimeError) as exc:
                LOGGER.warning("Backfill failed for %s %s: %s", inst.symbol, tf, exc)
                if on_error is not None:
                    on_error("backfill_fetch")
                failed_series.append((inst.symbol, tf))
                return
            async with pending_lock:
                pending.extend(candles)
                completed += 1
                if len(pending) >= _BACKFILL_FLUSH_BATCH:
                    await _flush_pending_locked()
                if completed % 250 == 0 or completed == len(jobs):
                    LOGGER.info(
                        "Backfill progress: %d/%d fetched (written=%d, buffered=%d)",
                        completed,
                        len(jobs),
                        written_total,
                        len(pending),
                    )

    await asyncio.gather(*(_worker(inst, tf, lim) for inst, tf, lim in jobs))
    async with pending_lock:
        await _flush_pending_locked()

    def _verify_persisted_jobs() -> list[tuple[str, Timeframe]]:
        return [
            (symbol, tf) for symbol, tf in needs_verification
            if not _series_contiguous_through(
                writer, symbol, tf, last_closed_open_ts(ws_ready_ms, TF_MS[tf]), bar_limits[tf],
            )
        ]

    if not stop_evt.is_set():
        incomplete = await asyncio.to_thread(_verify_persisted_jobs)
        if incomplete:
            LOGGER.warning("Backfill left %d non-contiguous persisted series", len(incomplete))
            failed_series.extend(incomplete)
    return written_total, failed_series


def _write_healed_candles(
    writer: DBWriter,
    candles: Sequence[Candle],
    *,
    prev_max_ts: int | None,
    queue_after_ts: int | None = None,
    queue_new_closes: bool,
) -> tuple[int, list[Candle]]:
    # A series without a prior watermark is a historical seed, never a live replay.
    wm = (
        min(prev_max_ts, queue_after_ts)
        if prev_max_ts is not None and queue_after_ts is not None
        else (queue_after_ts if queue_after_ts is not None else prev_max_ts)
    )
    if not queue_new_closes or wm is None:
        return write_candles(writer, candles), []
    history = [c for c in candles if c.open_ts <= wm]
    candidates = [c for c in candles if c.is_closed and c.open_ts > wm]
    fresh: list[Candle] = []
    already: list[Candle] = []
    if candidates:
        sym, tf = candidates[0].symbol, candidates[0].tf
        existing_rows = writer.fetchall(
            "SELECT open_ts FROM candles WHERE symbol = ? AND tf = ? AND open_ts >= ?;",
            (sym, tf, candidates[0].open_ts),
        )
        existing_ts = {int(r[0]) for r in existing_rows}
        for c in candidates:
            if c.open_ts in existing_ts:
                already.append(c)
            else:
                fresh.append(c)
    count = write_candles(writer, history)
    if already:
        count += write_candles(writer, already)
    if fresh:
        count += write_candles(writer, fresh, queue_evaluation=True)
    return count, fresh


async def heal_reconnected_series(
    *,
    rest: BinanceRestBackfill,
    writer: DBWriter,
    inst_map: Mapping[str, Instrument],
    bar_limits: Mapping[Timeframe, int],
    series_list: Sequence[tuple[str, Timeframe]],
    unhealed_series: set[tuple[str, Timeframe]],
    queue_new_closes: bool,
    on_new_closes: Callable[[Sequence[Candle]], None],
    concurrency: int = 4,
    on_error: Any | None = None,
    queue_after_ts: Mapping[tuple[str, Timeframe], int] | None = None,
) -> int:
    """Backfill missed closed candles and release from *unhealed_series* HTF-first."""
    if not series_list:
        return 0
    unique_series = list(dict.fromkeys(series_list))
    existing = await asyncio.to_thread(get_series_max_open_ts, writer, unique_series)
    now_ms = await rest.exchange_time()
    sem = asyncio.Semaphore(max(concurrency, 1))
    written_total = 0

    async def _heal_one(symbol: str, tf: Timeframe) -> None:
        nonlocal written_total
        inst = inst_map.get(symbol)
        if inst is None:
            unhealed_series.discard((symbol, tf))
            return
        tf_ms = TF_MS[tf]
        expected_open = last_closed_open_ts(now_ms, tf_ms)
        prev_ts = existing.get((symbol, tf))
        limit = bar_limits[tf]
        async with sem:
            try:
                if prev_ts is not None and await asyncio.to_thread(
                    _series_contiguous_through, writer, symbol, tf, prev_ts, limit,
                ):
                    missing = max(int((expected_open - prev_ts) // tf_ms), 0)
                    limit = min(max(missing + 4, 5), limit)
                candles, gaps = await rest.fetch_klines_window(
                    symbol=symbol,
                    exchange_id=inst.exchange_id,
                    tf=tf,
                    limit=limit,
                    end_ms=now_ms,
                )
                if candles:
                    written, fresh = await asyncio.to_thread(
                        _write_healed_candles, writer, candles,
                        prev_max_ts=prev_ts,
                        queue_after_ts=queue_after_ts.get((symbol, tf)) if queue_after_ts else None,
                        queue_new_closes=queue_new_closes,
                    )
                    if fresh:
                        on_new_closes(fresh)
                    written_total += written
                if gaps == 0 and await asyncio.to_thread(
                    _series_contiguous_through, writer, symbol, tf, expected_open, bar_limits[tf],
                ):
                    unhealed_series.discard((symbol, tf))
            except (ccxt_async.BaseError, OSError, ValueError, RuntimeError) as exc:
                LOGGER.warning("Reconnect heal failed for %s %s: %s", symbol, tf, exc)
                if on_error is not None:
                    on_error("reconnect_heal")

    tiers: dict[int, list[tuple[str, Timeframe]]] = {}
    for sym, tf in unique_series:
        tiers.setdefault(TF_MS[tf], []).append((sym, tf))
    for tf_ms_key in sorted(tiers, reverse=True):
        await asyncio.gather(*(_heal_one(sym, tf) for sym, tf in tiers[tf_ms_key]))
    return written_total


class OiRotation:
    """Prioritize the oldest exchange measurements, with a global rate ceiling."""

    def __init__(self, timestamps: Mapping[str, int], interval: float, rate: float) -> None:
        self._due = {s: ts / 1000 for s, ts in timestamps.items()}
        self._interval = interval
        self._spacing = 1 / rate
        self._next_start = 0.0

    def take(self, now: float) -> tuple[str, float]:
        symbol = min(self._due, key=self._due.__getitem__)
        return symbol, max(0.0, max(self._next_start, self._due[symbol]) - now)

    def started(self, now: float) -> None:
        self._next_start = now + self._spacing

    def record(self, symbol: str, observed_ms: int | None, now: float) -> None:
        # A successful response can carry an old exchange timestamp. Prioritize
        # it next time, but never let a stale market monopolize the rate budget.
        observed = min(now, observed_ms / 1000) if observed_ms else 0.0
        self._due[symbol] = max(now + self._interval / 3, observed + self._interval)


async def run_oi_funding_cycle(
    *,
    rest: BinanceRestBackfill,
    writer: DBWriter,
    instruments: Sequence[Instrument],
    latest_tickers: Mapping[str, TickerSnapshot],
    rotation: OiRotation,
    stop_evt: asyncio.Event,
) -> tuple[int, int]:
    """Pace request starts across a full active universe, without catch-up bursts."""
    active_symbols = {inst.symbol for inst in instruments if inst.is_active}
    funding_map = await rest.fetch_funding_rates_bulk(active_symbols=active_symbols)
    if funding_map:
        await asyncio.to_thread(write_oi_funding, writer, list(funding_map.values()))

    oi_batch: list[OiFundingPoint] = []
    written = 0
    errors = 0
    for _ in range(len(active_symbols)):
        symbol, delay = rotation.take(time.time())
        await asyncio.sleep(delay)
        if stop_evt.is_set():
            break
        rotation.started(time.time())
        fpt = funding_map.get(symbol)
        tick = latest_tickers.get(symbol)
        mark = fpt.mark_price if fpt else (tick.mark_price if tick else 0.0)
        funding = fpt.funding_rate if fpt else (tick.funding_rate if tick else 0.0)
        index_p = fpt.index_price if fpt else (tick.index_price if tick else 0.0)
        next_ts = fpt.next_funding_ts if fpt else (tick.next_funding_ts if tick else 0)
        pt = await rest.fetch_open_interest_symbol(
            symbol,
            mark_price=mark,
            funding_rate=funding,
            index_price=index_p,
            next_funding_ts=next_ts,
        )
        rotation.record(symbol, pt.ts_ms if pt and pt.open_interest > 0 else None, time.time())
        if pt is None:
            errors += 1
        elif pt.open_interest > 0:
            oi_batch.append(pt)
            if len(oi_batch) >= 8:
                written += await asyncio.to_thread(write_oi_funding, writer, oi_batch)
                oi_batch.clear()

    if oi_batch:
        written += await asyncio.to_thread(write_oi_funding, writer, oi_batch)
    return written, errors


def _futures_by_base(instruments: Sequence[Instrument]) -> dict[str, str]:
    mapping = {inst.base.upper(): inst.symbol for inst in instruments if inst.is_active}
    for base, symbol in list(mapping.items()):
        for multiplier in ("1000000", "1000", "1M"):
            if base.startswith(multiplier) and len(base) > len(multiplier):
                mapping.setdefault(base[len(multiplier):], symbol)
                break
    return mapping


class BinanceSpotBackfill:
    """Dedicated Binance Spot REST client for real Spot 1D candles (never uses fapi/Futures)."""

    def __init__(self, *, weight_per_sec: float = 16.0) -> None:
        self.full_history_checked: dict[str, tuple[int, int]] = {}
        self.last_failed_symbols: list[str] = []
        self._exchange = ccxt_async.binance(
            {
                "enableRateLimit": True,
                "options": {
                    "defaultType": "spot",
                    "fetchMarkets": {"types": ["spot"]},
                },
            }
        )
        self._budget = AsyncWeightBudget(rate_per_sec=weight_per_sec, capacity=24.0)

    async def exchange_time(self) -> int:
        timestamp = await self._exchange.fetch_time()
        if not timestamp:
            raise ValueError("Binance server time missing")
        return timestamp

    async def close(self) -> None:
        await self._exchange.close()

    async def discover_spot_instruments(
        self,
        futures_instruments: Sequence[Instrument],
    ) -> list[SpotInstrument]:
        """Discover active Binance Spot USDT markets matching our active Futures universe."""
        markets = await self._exchange.load_markets()
        futures_by_base = _futures_by_base(futures_instruments)
        now_ms = int(time.time() * 1000)
        spot_list: list[SpotInstrument] = []
        for market in markets.values():
            if not isinstance(market, dict):
                continue
            info = market.get("info") or {}
            if not (
                market.get("active")
                and market.get("spot")
                and market.get("quote") == "USDT"
                and info.get("status") == "TRADING"
            ):
                continue
            base = str(market["base"]).upper()
            fut_sym = futures_by_base.get(base)
            if fut_sym is None:
                continue
            spot_list.append(
                SpotInstrument(
                    symbol=str(market["symbol"]),
                    exchange_id=str(market["id"]),
                    base=base,
                    quote="USDT",
                    futures_symbol=fut_sym,
                    is_active=True,
                    updated_at_ms=now_ms,
                )
            )
        LOGGER.info(
            "Discovered %d active Binance Spot USDT pairs matching Futures universe",
            len(spot_list),
        )
        return spot_list

    async def fetch_spot_1d_klines(
        self,
        *,
        symbol: str,
        exchange_id: str,
        limit: int = 500,
        end_ms: int | None = None,
    ) -> list[Candle]:
        """Fetch closed Binance Spot 1D candles strictly via Spot publicGetKlines."""
        tf_ms = TF_MS["1d"]
        eff_now = end_ms if end_ms is not None else await self.exchange_time()
        expected_last_open = last_closed_open_ts(eff_now, tf_ms)
        strict_end_ms = expected_last_open + tf_ms - 1

        req_limit = min(max(limit, 1) + 1, _MAX_KLINE_LIMIT)
        params: dict[str, Any] = {
            "symbol": exchange_id,
            "interval": "1d",
            "limit": req_limit,
            "endTime": strict_end_ms,
        }
        weight = _kline_weight(req_limit)
        raw: list[list[Any]] = []
        for attempt in range(3):
            await self._budget.acquire(weight)
            try:
                spot_kline_fn: Any = self._exchange.publicGetKlines
                resp: Any = await spot_kline_fn(params)
                raw = resp if isinstance(resp, list) else []
                break
            except (ccxt_async.RateLimitExceeded, ccxt_async.DDoSProtection) as exc:
                LOGGER.warning("Spot 1D rate limit for %s: %s", exchange_id, exc)
                await asyncio.sleep(2.0 * (attempt + 1))
            except ccxt_async.NetworkError as exc:
                if attempt == 2:
                    raise
                LOGGER.warning("Spot 1D network error for %s: %s", exchange_id, exc)
                await asyncio.sleep(1.0 * (attempt + 1))

        candles = _parse_raw_klines(symbol, "1d", raw, max_close_ts=strict_end_ms)
        by_open_ts = {c.open_ts: c for c in candles}
        for prev_ts, next_ts in detect_candle_gaps(list(by_open_ts.keys()), tf_ms):
            missing_bars = int((next_ts - prev_ts) // tf_ms) - 1
            if missing_bars <= 0:
                continue
            heal_params: dict[str, Any] = {
                "symbol": exchange_id,
                "interval": "1d",
                "limit": min(missing_bars + 2, _MAX_KLINE_LIMIT),
                "startTime": prev_ts + tf_ms,
                "endTime": next_ts - 1,
            }
            heal_raw: list[list[Any]] = []
            for attempt in range(3):
                await self._budget.acquire(_kline_weight(heal_params["limit"]))
                try:
                    spot_kline_fn: Any = self._exchange.publicGetKlines
                    resp: Any = await spot_kline_fn(heal_params)
                    heal_raw = resp if isinstance(resp, list) else []
                    break
                except (ccxt_async.RateLimitExceeded, ccxt_async.DDoSProtection) as exc:
                    LOGGER.warning("Spot 1D heal rate limit for %s: %s", exchange_id, exc)
                    await asyncio.sleep(2.0 * (attempt + 1))
                except ccxt_async.NetworkError as exc:
                    if attempt == 2:
                        raise
                    LOGGER.warning("Spot 1D heal network error for %s: %s", exchange_id, exc)
                    await asyncio.sleep(1.0 * (attempt + 1))
            for c in _parse_raw_klines(symbol, "1d", heal_raw, max_close_ts=strict_end_ms):
                by_open_ts[c.open_ts] = c
        ordered = [by_open_ts[ts] for ts in sorted(by_open_ts)]
        if len(ordered) > limit:
            ordered = ordered[-limit:]
        return ordered


def _spot_fetch_limit(
    prev: tuple[int, int] | None,
    expected_open: int,
    limit: int,
    checked: tuple[int, int] | None,
    *,
    has_gap: bool = False,
) -> int:
    """Probe a short history at most once per daily close and requested limit."""
    if prev is None or has_gap:
        return limit
    count, last_open = prev
    missing = max((expected_open - last_open) // TF_MS["1d"], 0)
    if count < limit:
        return 0 if not missing and checked == (expected_open, limit) else limit
    return min(missing + 3, limit) if missing else 0


async def run_spot_1d_backfill(
    *,
    spot_rest: BinanceSpotBackfill,
    writer: DBWriter,
    futures_instruments: Sequence[Instrument],
    stop_evt: asyncio.Event,
    limit: int = 500,
    concurrency: int = 6,
    on_error: Any | None = None,
) -> tuple[list[SpotInstrument], int, list[str]]:
    """Discover and incrementally backfill real Binance Spot 1D candles.

    Returns `(spot_instruments, candles_written, updated_spot_symbols)`.
    """
    spot_rest.last_failed_symbols = []
    spot_insts = await spot_rest.discover_spot_instruments(futures_instruments)
    if not spot_insts:
        return [], 0, []
    await asyncio.to_thread(write_spot_instruments, writer, spot_insts)

    existing = await asyncio.to_thread(get_spot_1d_series_state, writer)
    now_ms = await spot_rest.exchange_time()
    expected_open = last_closed_open_ts(now_ms, TF_MS["1d"])
    gapped = await asyncio.to_thread(get_spot_1d_gaps, writer, expected_open, limit)

    jobs: list[tuple[SpotInstrument, int]] = []
    for si in spot_insts:
        fetch_limit = _spot_fetch_limit(
            existing.get(si.symbol),
            expected_open,
            limit,
            spot_rest.full_history_checked.get(si.symbol),
            has_gap=(si.symbol in gapped),
        )
        if fetch_limit:
            jobs.append((si, fetch_limit))

    LOGGER.info(
        "Spot 1D backfill plan: %d pairs (%d up-to-date, %d to fetch, %d gapped)",
        len(spot_insts),
        len(spot_insts) - len(jobs),
        len(jobs),
        len(gapped),
    )

    sem = asyncio.Semaphore(max(concurrency, 1))
    pending: list[Candle] = []
    pending_lock = asyncio.Lock()
    checked_symbols: dict[str, tuple[int, int]] = {}
    updated_symbols: list[str] = []
    failed_symbols: list[str] = []
    written_total = 0

    async def _flush_locked() -> None:
        nonlocal written_total
        if not pending:
            return
        batch = list(pending)
        pending.clear()
        written = await asyncio.to_thread(write_spot_candles_1d, writer, batch)
        written_total += written

    async def _worker(si: SpotInstrument, lim: int) -> None:
        if stop_evt.is_set():
            return
        async with sem:
            if stop_evt.is_set():
                return
            try:
                candles = await spot_rest.fetch_spot_1d_klines(
                    symbol=si.symbol,
                    exchange_id=si.exchange_id,
                    limit=lim,
                    end_ms=now_ms,
                )
            except (ccxt_async.BaseError, OSError, ValueError, RuntimeError) as exc:
                LOGGER.warning("Spot 1D fetch failed for %s: %s", si.symbol, exc)
                if on_error is not None:
                    on_error("spot_1d_fetch")
                failed_symbols.append(si.symbol)
                return
            series_ok = True
            if not candles or candles[-1].open_ts < expected_open:
                LOGGER.warning("Incomplete Spot 1D tail for %s", si.symbol)
                failed_symbols.append(si.symbol)
                series_ok = False
                if not candles:
                    return
            elif detect_candle_gaps([c.open_ts for c in candles], TF_MS["1d"]):
                LOGGER.warning("Spot 1D window still has gaps for %s", si.symbol)
                failed_symbols.append(si.symbol)
                series_ok = False
            async with pending_lock:
                if lim == limit and series_ok:
                    checked_symbols[si.symbol] = (expected_open, limit)
                pending.extend(candles)
                if series_ok:
                    updated_symbols.append(si.symbol)
                if len(pending) >= 2_500:
                    await _flush_locked()

    await asyncio.gather(*(_worker(si, lim) for si, lim in jobs))
    async with pending_lock:
        await _flush_locked()
    spot_rest.full_history_checked.update(checked_symbols)
    post_gaps = await asyncio.to_thread(get_spot_1d_gaps, writer, expected_open, limit)
    for sym in post_gaps:
        if sym not in failed_symbols:
            failed_symbols.append(sym)
    if post_gaps:
        failed_set = set(failed_symbols)
        updated_symbols = [sym for sym in updated_symbols if sym not in failed_set]
    spot_rest.last_failed_symbols = failed_symbols
    LOGGER.info(
        "Spot 1D backfill finished: pairs=%d written=%d updated=%d failed=%d",
        len(spot_insts),
        written_total,
        len(updated_symbols),
        len(failed_symbols),
    )
    return spot_insts, written_total, updated_symbols
