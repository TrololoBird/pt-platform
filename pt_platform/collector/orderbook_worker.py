"""Layer B isolated OrderBook worker: deterministic L2 reconstruction on focus symbols only.

Strict transport & single-writer discipline (docs/MASTER_PLAN.md):
- Subscribes to @depth@100ms, @bookTicker (and optional filtered @aggTrade) on
  wss://fstream.binance.com/public/stream ONLY for active focus / radar candidates (<= 8 symbols).
- Reads ui_focus from data/delivery.db strictly in mode=ro (ReadOnlyPool).
- Deterministic L2 orderbook reconstruction:
  buffer WS deltas -> REST depth=500 snapshot -> verify U <= lastUpdateId + 1 <= u
  -> apply continuous deltas (pu == last_update_id) -> auto-resync on any gap.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import aiohttp
import numpy as np
import picows

from pt_platform.core.json_codec import JSONDecodeError, dumps_bytes, loads
from pt_platform.indicators.common import FloatArr
from pt_platform.indicators.orderbook_radar import (
    OrderBookRadarResult,
    OrderBookSpoofTracker,
    evaluate_orderbook_radar,
)
from pt_platform.storage.db import ReadOnlyPool

LOGGER = logging.getLogger("pt_platform.collector.orderbook_worker")

BINANCE_DEPTH_REST_URL = "https://fapi.binance.com/fapi/v1/depth"


@dataclass(frozen=True, slots=True)
class DepthDelta:
    """Single Binance Futures L2 depthUpdate message."""

    first_u: int
    final_u: int
    prev_u: int
    bids: tuple[tuple[float, float], ...]
    asks: tuple[tuple[float, float], ...]


class LocalOrderBook:
    """Deterministic L2 orderbook state machine with strict sequence gap detection."""

    def __init__(self, symbol: str) -> None:
        self.symbol = symbol
        self.last_update_id: int = 0
        self.synced: bool = False
        self.resync_count: int = 0
        self._bids: dict[float, float] = {}
        self._asks: dict[float, float] = {}
        self._buffer: list[DepthDelta] = []

    def reset_for_resync(self) -> None:
        self.synced = False
        self.last_update_id = 0
        self._bids.clear()
        self._asks.clear()
        self._buffer.clear()
        self.resync_count += 1

    def _apply_levels(
        self,
        bids: Sequence[tuple[float, float]],
        asks: Sequence[tuple[float, float]],
    ) -> None:
        for price, qty in bids:
            if qty <= 0.0:
                self._bids.pop(price, None)
            else:
                self._bids[price] = qty
        for price, qty in asks:
            if qty <= 0.0:
                self._asks.pop(price, None)
            else:
                self._asks[price] = qty

    def apply_snapshot(
        self,
        *,
        last_update_id: int,
        bids: Sequence[tuple[float, float]],
        asks: Sequence[tuple[float, float]],
    ) -> bool:
        """Apply REST depth snapshot and replay valid buffered WS deltas.

        Returns False if buffered deltas indicate a sequence gap requiring a fresh snapshot.
        """
        self._bids.clear()
        self._asks.clear()
        self._apply_levels(bids, asks)
        self.last_update_id = int(last_update_id)

        pending = [d for d in self._buffer if d.final_u > self.last_update_id]
        self._buffer.clear()

        if not pending:
            self.synced = True
            return True

        first = pending[0]
        if not (first.first_u <= self.last_update_id + 1 <= first.final_u):
            self.reset_for_resync()
            return False

        self._apply_levels(first.bids, first.asks)
        self.last_update_id = first.final_u

        for delta in pending[1:]:
            if delta.prev_u != self.last_update_id:
                self.reset_for_resync()
                return False
            self._apply_levels(delta.bids, delta.asks)
            self.last_update_id = delta.final_u

        self.synced = True
        return True

    def on_ws_delta(self, delta: DepthDelta) -> bool:
        """Process incoming WS delta. Returns False when a sequence gap requires resync."""
        if not self.synced:
            self._buffer.append(delta)
            if len(self._buffer) > 2000:
                self._buffer = self._buffer[-500:]
            return True

        if delta.final_u <= self.last_update_id:
            return True

        if delta.prev_u != self.last_update_id:
            self.reset_for_resync()
            return False

        self._apply_levels(delta.bids, delta.asks)
        self.last_update_id = delta.final_u
        return True

    def to_numpy_arrays(self) -> tuple[FloatArr, FloatArr]:
        """Export current bids/asks as float64 (N, 2) arrays for OrderBook Radar."""
        if not self._bids or not self._asks:
            empty = np.empty((0, 2), dtype=np.float64)
            return empty, empty
        bids = np.array(list(self._bids.items()), dtype=np.float64)
        asks = np.array(list(self._asks.items()), dtype=np.float64)
        return bids, asks


class _PublicStreamListener(picows.WSListener):
    def __init__(
        self,
        streams: list[str],
        on_payload: Callable[[Any], None],
        on_disconnected: Callable[[], None] | None = None,
    ) -> None:
        super().__init__()
        self._streams = streams
        self._on_payload = on_payload
        self._on_disconnected = on_disconnected
        self._frag = bytearray()

    def on_ws_connected(self, transport: picows.WSTransport) -> None:
        payload = dumps_bytes({"method": "SUBSCRIBE", "params": self._streams, "id": 1})
        transport.send(picows.WSMsgType.TEXT, payload)

    def on_ws_disconnected(self, transport: picows.WSTransport) -> None:
        if self._on_disconnected is not None:
            self._on_disconnected()

    def on_ws_frame(self, transport: picows.WSTransport, frame: picows.WSFrame) -> None:
        if frame.msg_type == picows.WSMsgType.CLOSE:
            transport.disconnect()
            return
        if frame.msg_type not in (
            picows.WSMsgType.TEXT,
            picows.WSMsgType.BINARY,
            picows.WSMsgType.CONTINUATION,
        ):
            return
        chunk = frame.get_payload_as_bytes()
        if not frame.fin:
            self._frag.extend(chunk)
            return
        raw = bytes(self._frag) + chunk if self._frag else chunk
        self._frag.clear()
        if not raw:
            return
        try:
            self._on_payload(loads(raw))
        except JSONDecodeError:
            return


class OrderBookWorker:
    """Isolated Layer B worker monitoring only focus + radar candidate symbols."""

    def __init__(
        self,
        *,
        ws_public_url: str = "wss://fstream.binance.com/public/stream",
        delivery_db_path: Path | None = None,
        max_symbols: int = 8,
        min_agg_notional_usdt: float = 25_000.0,
        on_radar_update: Callable[[str, OrderBookRadarResult], None] | None = None,
    ) -> None:
        self._ws_url = ws_public_url
        self._delivery_db_path = delivery_db_path
        self._max_symbols = min(max(max_symbols, 1), 12)
        self._min_agg_notional = min_agg_notional_usdt
        self._on_radar_update = on_radar_update

        self._books: dict[str, LocalOrderBook] = {}
        self._trackers: dict[str, OrderBookSpoofTracker] = {}
        self._best_quotes: dict[str, tuple[float, float]] = {}
        self._median_5m_vol: dict[str, float] = {}
        self._stop_evt = asyncio.Event()
        self._resync_queue: asyncio.Queue[str] = asyncio.Queue()

    def read_ui_focus_symbol(self) -> str | None:
        """Read active UI focus symbol from delivery.db strictly in mode=ro."""
        if self._delivery_db_path is None or not self._delivery_db_path.is_file():
            return None
        with ReadOnlyPool(self._delivery_db_path, pool_size=1) as pool:
            row = pool.fetchone("SELECT symbol FROM ui_focus WHERE slot = 'primary';")
            return str(row["symbol"]) if row is not None else None

    async def fetch_depth_snapshot(
        self,
        session: aiohttp.ClientSession,
        exchange_id: str,
        *,
        limit: int = 500,
    ) -> tuple[int, list[tuple[float, float]], list[tuple[float, float]]]:
        async with session.get(
            BINANCE_DEPTH_REST_URL,
            params={"symbol": exchange_id.upper(), "limit": limit},
            timeout=aiohttp.ClientTimeout(total=10.0),
        ) as resp:
            resp.raise_for_status()
            data: dict[str, Any] = loads(await resp.read())
        last_id = int(data["lastUpdateId"])
        bids = [(float(p), float(q)) for p, q in data.get("bids", [])]
        asks = [(float(p), float(q)) for p, q in data.get("asks", [])]
        return last_id, bids, asks

    def _handle_payload(self, msg: Any) -> None:
        if isinstance(msg, dict) and "data" in msg:
            msg = msg["data"]
        if not isinstance(msg, dict):
            return
        etype = msg.get("e")
        ex_id = str(msg.get("s") or "").upper()
        if not ex_id:
            return

        if etype == "bookTicker" or (etype is None and "b" in msg and "a" in msg and "u" in msg):
            bid_p = float(msg.get("b") or 0.0)
            ask_p = float(msg.get("a") or 0.0)
            if bid_p > 0.0 and ask_p > 0.0:
                self._best_quotes[ex_id] = (bid_p, ask_p)
            return

        if etype == "depthUpdate":
            book = self._books.get(ex_id)
            if book is None:
                return
            delta = DepthDelta(
                first_u=int(msg["U"]),
                final_u=int(msg["u"]),
                prev_u=int(msg.get("pu", 0)),
                bids=tuple((float(p), float(q)) for p, q in msg.get("b", [])),
                asks=tuple((float(p), float(q)) for p, q in msg.get("a", [])),
            )
            if not book.on_ws_delta(delta):
                self._resync_queue.put_nowait(ex_id)
        elif etype == "aggTrade":
            price = float(msg.get("p") or 0.0)
            qty = float(msg.get("q") or 0.0)
            if price * qty >= self._min_agg_notional:
                tracker = self._trackers.get(ex_id)
                book = self._books.get(ex_id)
                if tracker is not None and book is not None and book.synced:
                    quote = self._best_quotes.get(ex_id)
                    if quote is not None:
                        mid = 0.5 * (quote[0] + quote[1])
                    else:
                        bids_arr, asks_arr = book.to_numpy_arrays()
                        if bids_arr.shape[0] == 0 or asks_arr.shape[0] == 0:
                            return
                        mid = 0.5 * (float(np.max(bids_arr[:, 0])) + float(np.min(asks_arr[:, 0])))
                    side = "BID" if bool(msg.get("m")) else "ASK"
                    tracker.record_fill(side, price, mid)

    async def run_for_symbols(
        self,
        exchange_ids: Sequence[str],
        *,
        median_5m_vol_map: dict[str, float] | None = None,
        eval_interval_s: float = 2.0,
    ) -> None:
        """Stream L2 orderbooks strictly for *exchange_ids* (capped to max_symbols)."""
        targets = [ex.upper() for ex in exchange_ids[: self._max_symbols]]
        if not targets:
            return
        self._stop_evt.clear()
        self._books = {ex: LocalOrderBook(ex) for ex in targets}
        self._trackers = {ex: OrderBookSpoofTracker() for ex in targets}
        self._median_5m_vol = dict(median_5m_vol_map or {})

        streams: list[str] = []
        for ex in targets:
            low = ex.lower()
            streams.append(f"{low}@depth@100ms")
            streams.append(f"{low}@bookTicker")
            streams.append(f"{low}@aggTrade")

        async with aiohttp.ClientSession() as session:
            ws_task = asyncio.create_task(self._ws_loop(streams))
            resync_task = asyncio.create_task(self._resync_loop(session))
            eval_task = asyncio.create_task(self._eval_loop(eval_interval_s))
            for ex in targets:
                self._resync_queue.put_nowait(ex)
            try:
                await self._stop_evt.wait()
            finally:
                for t in (ws_task, resync_task, eval_task):
                    t.cancel()
                await asyncio.gather(ws_task, resync_task, eval_task, return_exceptions=True)

    def stop(self) -> None:
        self._stop_evt.set()

    def _reset_all_books_unsynced(self) -> None:
        self._best_quotes.clear()
        for ex, book in self._books.items():
            if book.synced or book.last_update_id > 0:
                book.reset_for_resync()
            self._resync_queue.put_nowait(ex)

    async def _ws_loop(self, streams: list[str]) -> None:
        def _factory() -> picows.WSListener:
            return _PublicStreamListener(
                streams,
                self._handle_payload,
                on_disconnected=self._reset_all_books_unsynced,
            )

        while not self._stop_evt.is_set():
            try:
                transport, _ = await picows.ws_connect(
                    _factory,
                    self._ws_url,
                    enable_auto_ping=True,
                    enable_auto_pong=True,
                )
                await transport.wait_disconnected()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                LOGGER.warning("Layer B WS error: %s", exc)
            finally:
                self._reset_all_books_unsynced()
            if not self._stop_evt.is_set():
                await asyncio.sleep(2.0)

    async def _resync_loop(self, session: aiohttp.ClientSession) -> None:
        while not self._stop_evt.is_set():
            ex = await self._resync_queue.get()
            book = self._books.get(ex)
            if book is None:
                continue
            try:
                await asyncio.sleep(0.35)
                last_id, bids, asks = await self.fetch_depth_snapshot(session, ex, limit=500)
                if not book.apply_snapshot(last_update_id=last_id, bids=bids, asks=asks):
                    LOGGER.info("L2 sequence gap on %s during snapshot; retrying resync", ex)
                    await asyncio.sleep(1.0)
                    self._resync_queue.put_nowait(ex)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                LOGGER.warning("L2 snapshot failed for %s: %s", ex, exc)
                await asyncio.sleep(2.0)
                self._resync_queue.put_nowait(ex)

    async def _eval_loop(self, interval_s: float) -> None:
        while not self._stop_evt.is_set():
            await asyncio.sleep(interval_s)
            now_s = time.monotonic()
            for ex, book in self._books.items():
                if not book.synced:
                    continue
                bids, asks = book.to_numpy_arrays()
                med_vol = self._median_5m_vol.get(ex, 0.0)
                if med_vol <= 0.0:
                    continue
                res = evaluate_orderbook_radar(
                    bids,
                    asks,
                    median_5m_vol_usdt=med_vol,
                    now_s=now_s,
                    tracker=self._trackers[ex],
                )
                if self._on_radar_update is not None:
                    self._on_radar_update(ex, res)
