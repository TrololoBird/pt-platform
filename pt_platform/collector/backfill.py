"""Binance USD-M REST discovery, BingX tradable mapping, backfill, and OI/funding polling."""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Sequence
from typing import Any

import ccxt.async_support as ccxt_async

from pt_platform.core.types import (
    TF_MS,
    Candle,
    Instrument,
    OiFundingPoint,
    Timeframe,
)

LOGGER = logging.getLogger("pt_platform.collector.backfill")

_MAX_KLINE_LIMIT = 1000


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
    now_ms: int,
) -> list[Candle]:
    candles: list[Candle] = []
    for row in rows:
        if len(row) < 11:
            continue
        open_ts = int(row[0])
        close_ts = int(row[6])
        if close_ts > now_ms:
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


async def fetch_bingx_tradable_bases() -> set[str]:
    """Load public BingX swap markets once and return active USDT swap unified symbols."""
    bingx = ccxt_async.bingx(
        {
            "enableRateLimit": True,
            "options": {"defaultType": "swap"},
        }
    )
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
    LOGGER.info("Loaded %d active BingX USDT-M swap symbols", len(tradable))
    return tradable


class BinanceRestBackfill:
    """Single ccxt.async_support.binanceusdm client for discovery, backfill, and OI/funding."""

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

    async def close(self) -> None:
        await self._exchange.close()

    async def discover_instruments(self) -> list[Instrument]:
        """Discover all active Binance USD-M USDT perpetuals and mark tradable_on_bingx."""
        bingx_symbols = await fetch_bingx_tradable_bases()
        markets = await self._exchange.load_markets()

        tickers: dict[str, Any] = {}
        try:
            tickers = await self._exchange.fetch_tickers()
        except Exception as exc:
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
                    tradable_on_bingx=symbol in bingx_symbols,
                    is_active=True,
                    updated_at_ms=now_ms,
                )
            )

        instruments.sort(
            key=lambda inst: (inst.tradable_on_bingx, inst.volume_24h_usdt),
            reverse=True,
        )
        bingx_count = sum(1 for inst in instruments if inst.tradable_on_bingx)
        LOGGER.info(
            "Discovered %d active Binance USD-M USDT pairs (%d tradable on BingX)",
            len(instruments),
            bingx_count,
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
        """Fetch up to *limit* closed candles ending <= *end_ms* and heal sequence gaps."""
        tf_ms = TF_MS[tf]
        capped_limit = min(max(limit, 1), _MAX_KLINE_LIMIT)
        raw = await self._request_klines(
            exchange_id=exchange_id,
            tf=tf,
            limit=capped_limit,
            end_ms=end_ms,
        )
        now_ms = int(time.time() * 1000)
        candles = _parse_raw_klines(symbol, tf, raw, now_ms=min(now_ms, end_ms + tf_ms))
        by_open_ts = {c.open_ts: c for c in candles}

        gaps = detect_candle_gaps(list(by_open_ts.keys()), tf_ms)
        healed_gaps = 0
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
            healed = _parse_raw_klines(symbol, tf, heal_raw, now_ms=now_ms)
            for candle in healed:
                by_open_ts[candle.open_ts] = candle
            if healed:
                healed_gaps += 1

        ordered = [by_open_ts[ts] for ts in sorted(by_open_ts)]
        if len(ordered) > limit:
            ordered = ordered[-limit:]
        remaining_gaps = len(detect_candle_gaps([c.open_ts for c in ordered], tf_ms))
        if remaining_gaps > 0 and healed_gaps == 0:
            LOGGER.debug(
                "Series %s %s has %d exchange-side historical gap(s)",
                symbol,
                tf,
                remaining_gaps,
            )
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
                LOGGER.warning(
                    "Rate limit on klines %s %s: %s (sleep %.1fs)",
                    exchange_id,
                    tf,
                    exc,
                    backoff_s,
                )
                await asyncio.sleep(backoff_s)
            except ccxt_async.NetworkError as exc:
                if attempt == 2:
                    raise
                LOGGER.warning("Network error on klines %s %s: %s", exchange_id, tf, exc)
                await asyncio.sleep(1.0 * (attempt + 1))
        return []

    async def fetch_funding_rates_bulk(self) -> dict[str, OiFundingPoint]:
        """Bulk-fetch funding rates and mark/index prices for all Binance USD-M symbols."""
        await self._kline_budget.acquire(1.0)
        raw = await self._exchange.fetch_funding_rates()
        now_ms = int(time.time() * 1000)
        points: dict[str, OiFundingPoint] = {}
        for symbol, item in raw.items():
            points[symbol] = OiFundingPoint(
                symbol=symbol,
                ts_ms=int(item.get("timestamp") or now_ms),
                open_interest=0.0,
                open_interest_usdt=0.0,
                funding_rate=float(item.get("fundingRate") or 0.0),
                mark_price=float(item.get("markPrice") or 0.0),
                index_price=float(item.get("indexPrice") or 0.0),
                next_funding_ts=int(item.get("nextFundingTimestamp") or 0),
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
        except Exception as exc:
            LOGGER.debug("fetch_open_interest(%s) failed: %s", symbol, exc)
            return None

        oi_amount = float(data.get("openInterestAmount") or 0.0)
        oi_value = float(data.get("openInterestValue") or 0.0)
        if oi_value == 0.0 and oi_amount > 0.0 and mark_price > 0.0:
            oi_value = oi_amount * mark_price
        ts_ms = int(data.get("timestamp") or time.time() * 1000)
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
