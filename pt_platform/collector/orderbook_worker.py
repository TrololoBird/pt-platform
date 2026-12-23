"""Layer B isolated OrderBook worker + OrderBook & Liquidity Radar.

Strict transport & single-writer discipline:
- Public depth/bookTicker and market aggTrade only for focus / radar candidates.
- Reads ui_focus from data/delivery.db strictly in mode=ro (ReadOnlyPool).
- Explicit disconnect() + await close on old transport on focus switch (zero dangling sockets).
- Generation-isolated callbacks & resync queue + SUBSCRIBE ACK verification.
- OrderBook Radar: wall identity strictly by (side, absolute_tick_price), level disappearance
  tracking, volume-drop vs aggTrade fill reconciliation, 5/10/25/50 bps depth normalized to
  real median 5m quote volume, full tracker reset on resync.
"""

from __future__ import annotations

import asyncio
import logging
import secrets
import sqlite3
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

import aiohttp
import numpy as np
import picows

from pt_platform.core.json_codec import JSONDecodeError, dumps_bytes, loads
from pt_platform.core.types import FloatArr
from pt_platform.storage.db import ReadOnlyPool

LOGGER = logging.getLogger("pt_platform.collector.orderbook_worker")

BINANCE_DEPTH_REST_URL = "https://fapi.binance.com/fapi/v1/depth"
BANDS_BPS: tuple[float, ...] = (5.0, 10.0, 25.0, 50.0)


@dataclass(frozen=True, slots=True)
class BandDepthMetric:
    """Normalized L2 depth and imbalance for one bps band around mid price."""

    bps: float
    bid_usdt: float
    ask_usdt: float
    bid_norm: float
    ask_norm: float
    imbalance: float


@dataclass(frozen=True, slots=True)
class ConfirmedWall:
    """Persistent non-spoofed orderbook density wall."""

    side: Literal["BID", "ASK"]
    price: float
    distance_bps: float
    notional_usdt: float
    norm_to_5m_vol: float
    lifetime_sec: float
    cancel_to_fill_ratio: float


@dataclass(frozen=True, slots=True)
class OrderBookRadarResult:
    """Structured snapshot output of OrderBook & Liquidity Radar."""

    mid_price: float
    spread_bps: float
    bands: tuple[BandDepthMetric, ...]
    walls: tuple[ConfirmedWall, ...]
    spoof_filtered_count: int


@dataclass(slots=True)
class _TrackedLevel:
    first_seen_s: float
    last_seen_s: float
    last_notional: float
    recent_fill_usdt: float = 0.0
    cancel_events: int = 0
    fill_events: int = 0


class OrderBookSpoofTracker:
    """Tracks persistent L2 walls strictly by `(side, absolute_tick_index)`."""

    def __init__(self, *, tick_size: float = 0.01, stale_ttl_s: float = 120.0) -> None:
        self._tick_size = max(float(tick_size), 1e-12)
        self._stale_ttl_s = stale_ttl_s
        self._levels: dict[tuple[str, int], _TrackedLevel] = {}

    def reset(self) -> None:
        """Clear all tracked walls on L2 resync / disconnect."""
        self._levels.clear()

    def _price_key(self, side: str, price: float) -> tuple[str, int]:
        return (side, round(price / self._tick_size))

    def record_fill(
        self,
        side: Literal["BID", "ASK"],
        price: float,
        notional_usdt: float = 0.0,
    ) -> None:
        key = self._price_key(side, price)
        lvl = self._levels.get(key)
        if lvl is not None:
            lvl.fill_events += 1
            lvl.recent_fill_usdt += max(float(notional_usdt), 0.0)

    def observe(
        self,
        *,
        side: Literal["BID", "ASK"],
        price: float,
        notional_usdt: float,
        now_s: float,
    ) -> tuple[float, float]:
        """Update tracked absolute price level and return `(lifetime_sec, cancel_to_fill_ratio)`."""
        key = self._price_key(side, price)
        lvl = self._levels.get(key)
        if lvl is None or (now_s - lvl.last_seen_s) > 15.0:
            lvl = _TrackedLevel(
                first_seen_s=now_s,
                last_seen_s=now_s,
                last_notional=notional_usdt,
            )
            self._levels[key] = lvl
        else:
            drop = lvl.last_notional - notional_usdt
            if drop > lvl.last_notional * 0.5:
                # Reconcile drop against observed aggTrade fills at this exact tick
                unfilled_drop = drop - lvl.recent_fill_usdt
                if unfilled_drop > lvl.last_notional * 0.35:
                    lvl.cancel_events += 1
            lvl.recent_fill_usdt = 0.0
            lvl.last_seen_s = now_s
            lvl.last_notional = notional_usdt

        lifetime = max(now_s - lvl.first_seen_s, 0.0)
        c2f = float(lvl.cancel_events) / float(max(lvl.fill_events, 1))
        return lifetime, c2f

    def mark_absent_and_prune(self, active_keys: set[tuple[str, int]], now_s: float) -> None:
        """Record cancel on suddenly vanished walls (without matching fills) and prune stale."""
        expired: list[tuple[str, int]] = []
        for key, lvl in self._levels.items():
            if key not in active_keys:
                if lvl.last_notional > 0.0:
                    unfilled = lvl.last_notional - lvl.recent_fill_usdt
                    if unfilled > lvl.last_notional * 0.5:
                        lvl.cancel_events += 1
                    lvl.last_notional = 0.0
                    lvl.recent_fill_usdt = 0.0
                if (now_s - lvl.last_seen_s) > self._stale_ttl_s:
                    expired.append(key)
        for key in expired:
            del self._levels[key]


def evaluate_orderbook_radar(
    bids: FloatArr,
    asks: FloatArr,
    *,
    median_5m_vol_usdt: float,
    now_s: float,
    tracker: OrderBookSpoofTracker,
    min_lifetime_sec: float = 30.0,
    max_cancel_to_fill: float = 6.0,
    wall_min_ratio: float = 0.08,
    max_wall_bps: float = 50.0,
) -> OrderBookRadarResult:
    """Evaluate normalized L2 depth in 5/10/25/50 bps bands and filter spoofed walls."""
    if bids.ndim != 2 or asks.ndim != 2 or bids.shape[0] == 0 or asks.shape[0] == 0:
        return OrderBookRadarResult(0.0, 0.0, (), (), 0)

    best_bid = float(np.max(bids[:, 0]))
    best_ask = float(np.min(asks[:, 0]))
    mid = 0.5 * (best_bid + best_ask)
    if mid <= 0.0:
        return OrderBookRadarResult(0.0, 0.0, (), (), 0)

    spread_bps = ((best_ask - best_bid) / mid) * 10_000.0
    norm_base = max(float(median_5m_vol_usdt), 1.0)

    bid_prices = bids[:, 0]
    bid_notionals = bid_prices * bids[:, 1]
    bid_dist_bps = ((mid - bid_prices) / mid) * 10_000.0

    ask_prices = asks[:, 0]
    ask_notionals = ask_prices * asks[:, 1]
    ask_dist_bps = ((ask_prices - mid) / mid) * 10_000.0

    band_metrics: list[BandDepthMetric] = []
    for bps in BANDS_BPS:
        b_usdt = float(np.sum(bid_notionals[(bid_dist_bps >= 0.0) & (bid_dist_bps <= bps)]))
        a_usdt = float(np.sum(ask_notionals[(ask_dist_bps >= 0.0) & (ask_dist_bps <= bps)]))
        denom = b_usdt + a_usdt
        imb = ((b_usdt - a_usdt) / denom) if denom > 1e-9 else 0.0
        band_metrics.append(
            BandDepthMetric(
                bps=bps,
                bid_usdt=round(b_usdt, 2),
                ask_usdt=round(a_usdt, 2),
                bid_norm=round(b_usdt / norm_base, 4),
                ask_norm=round(a_usdt / norm_base, 4),
                imbalance=round(imb, 4),
            )
        )

    wall_threshold = norm_base * wall_min_ratio
    walls: list[ConfirmedWall] = []
    spoof_filtered = 0
    seen_keys: set[tuple[str, int]] = set()

    for side_label, prices, dists, notionals in (
        ("BID", bid_prices, bid_dist_bps, bid_notionals),
        ("ASK", ask_prices, ask_dist_bps, ask_notionals),
    ):
        mask = (dists >= 0.0) & (dists <= max_wall_bps) & (notionals >= wall_threshold)
        indices = np.nonzero(mask)[0]
        side_lit: Literal["BID", "ASK"] = "BID" if side_label == "BID" else "ASK"
        for idx_np in indices:
            i = int(idx_np)
            p = float(prices[i])
            notional = float(notionals[i])
            seen_keys.add(tracker._price_key(side_lit, p))
            lifetime, c2f = tracker.observe(
                side=side_lit,
                price=p,
                notional_usdt=notional,
                now_s=now_s,
            )
            if lifetime < min_lifetime_sec or c2f > max_cancel_to_fill:
                spoof_filtered += 1
                continue
            walls.append(
                ConfirmedWall(
                    side=side_lit,
                    price=p,
                    distance_bps=round(float(dists[i]), 2),
                    notional_usdt=round(notional, 2),
                    norm_to_5m_vol=round(notional / norm_base, 4),
                    lifetime_sec=round(lifetime, 1),
                    cancel_to_fill_ratio=round(c2f, 2),
                )
            )

    tracker.mark_absent_and_prune(seen_keys, now_s)
    walls.sort(key=lambda w: w.notional_usdt, reverse=True)
    return OrderBookRadarResult(
        mid_price=mid,
        spread_bps=round(spread_bps, 3),
        bands=tuple(band_metrics),
        walls=tuple(walls[:20]),
        spoof_filtered_count=spoof_filtered,
    )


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
        self._awaiting_first_delta: bool = False
        self.resync_count: int = 0
        self._bids: dict[float, float] = {}
        self._asks: dict[float, float] = {}
        self._buffer: list[DepthDelta] = []

    def reset_for_resync(self) -> None:
        self.synced = False
        self._awaiting_first_delta = False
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
        """Apply REST depth snapshot and replay buffered WS deltas per Binance USD-M Futures rules.

        Official USD-M Futures rule:
        - Drop any event where `u < lastUpdateId` (strict `<`).
        - The first processed event must satisfy `U <= lastUpdateId AND u >= lastUpdateId`.
        - Every subsequent event must satisfy `pu == prev_event.u`.
        - Never mark `synced = True` on an empty buffer before continuity is proven.
        """
        self._bids.clear()
        self._asks.clear()
        self._apply_levels(bids, asks)
        self.last_update_id = int(last_update_id)
        self.synced = False

        pending = [d for d in self._buffer if d.final_u >= self.last_update_id]
        self._buffer.clear()

        if not pending:
            self._awaiting_first_delta = True
            return True

        first = pending[0]
        if not (first.first_u <= self.last_update_id <= first.final_u):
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

        self._awaiting_first_delta = False
        self.synced = True
        return True

    def on_ws_delta(self, delta: DepthDelta) -> bool:
        """Process incoming WS delta. Returns False when a sequence gap requires resync."""
        if not self.synced:
            if self._awaiting_first_delta:
                if delta.final_u < self.last_update_id:
                    return True
                if delta.first_u <= self.last_update_id <= delta.final_u:
                    self._apply_levels(delta.bids, delta.asks)
                    self.last_update_id = delta.final_u
                    self._awaiting_first_delta = False
                    self.synced = True
                    return True
                self.reset_for_resync()
                return False
            self._buffer.append(delta)
            if len(self._buffer) > 2000:
                self._buffer = self._buffer[-500:]
            return True

        if delta.final_u < self.last_update_id:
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
        *,
        generation: int,
        streams: list[str],
        on_payload: Callable[[int, Any], None],
        on_ack_ready: Callable[[int], None],
        on_disconnected: Callable[[int], None],
    ) -> None:
        super().__init__()
        self._gen = generation
        self._streams = streams
        self._on_payload = on_payload
        self._on_ack_ready = on_ack_ready
        self._on_disconnected = on_disconnected
        self._frag = bytearray()

    def on_ws_connected(self, transport: picows.WSTransport) -> None:
        payload = dumps_bytes({"method": "SUBSCRIBE", "params": self._streams, "id": 1})
        transport.send(picows.WSMsgType.TEXT, payload)

    def on_ws_disconnected(self, transport: picows.WSTransport) -> None:
        del transport
        self._on_disconnected(self._gen)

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
            parsed = loads(raw)
        except JSONDecodeError:
            return
        if isinstance(parsed, dict) and parsed.get("id") == 1:
            if parsed.get("error") is None and "result" in parsed:
                self._on_ack_ready(self._gen)
            else:
                transport.disconnect()
            return
        self._on_payload(self._gen, parsed)


class OrderBookWorker:
    """Isolated Layer B worker monitoring only focus + radar candidate symbols.

    Subscribes strictly to official Binance USD-M Futures endpoints:
    - `/public/stream`: `@depth@100ms`, `@bookTicker`
    - `/market/stream`: `@aggTrade`
    """

    def __init__(
        self,
        *,
        ws_public_url: str = "wss://fstream.binance.com/public/stream",
        ws_market_url: str = "wss://fstream.binance.com/market/stream",
        delivery_db_path: Path | None = None,
        max_symbols: int = 8,
    ) -> None:
        self._ws_public_url = ws_public_url
        self._ws_market_url = ws_market_url
        self._delivery_db_path = delivery_db_path
        self._max_symbols = min(max(max_symbols, 1), 12)
        self._focus_pool: ReadOnlyPool | None = None

        self._generation = 0
        self._public_acked = False
        self._market_acked = False
        self._public_transport: picows.WSTransport | None = None
        self._market_transport: picows.WSTransport | None = None
        self._books: dict[str, LocalOrderBook] = {}
        self._trackers: dict[str, OrderBookSpoofTracker] = {}
        self._median_5m_vol: dict[str, float] = {}
        self._latest_radar: dict[str, OrderBookRadarResult] = {}
        self._stop_evt = asyncio.Event()
        self._resync_queue: asyncio.Queue[tuple[int, str]] = asyncio.Queue()
        self._resync_pending: set[tuple[int, str]] = set()
        self._last_eval_ms = 0
        self._last_depth_ms = 0
        self._last_book_ticker_ms = 0
        self._last_agg_trade_ms = 0
        self._last_error = ""

    def update_median_5m_vol(self, exchange_id: str, median_vol: float) -> None:
        """Refresh 5m median quote volume when a new 5m candle closes."""
        key = exchange_id.upper()
        if key in self._books:
            self._latest_radar.pop(key, None)
            self._median_5m_vol[key] = median_vol

    def status_snapshot(self) -> dict[str, Any]:
        now_ms = int(time.time() * 1000)
        ch_ages: dict[str, int] = {}
        if self._last_depth_ms > 0:
            ch_ages["depth"] = max(now_ms - self._last_depth_ms, 0)
        if self._last_book_ticker_ms > 0:
            ch_ages["bookTicker"] = max(now_ms - self._last_book_ticker_ms, 0)
        if self._last_agg_trade_ms > 0:
            ch_ages["aggTrade"] = max(now_ms - self._last_agg_trade_ms, 0)
        radar_summary: dict[str, dict[str, Any]] = {}
        for ex, r in self._latest_radar.items():
            radar_summary[ex] = {
                "mid_price": r.mid_price,
                "walls_count": len(r.walls),
                "spoof_filtered": r.spoof_filtered_count,
                "imb_10bps": r.bands[1].imbalance if len(r.bands) > 1 else 0.0,
            }
        return {
            "symbols": list(self._books.keys()),
            "ws_acked": self._public_acked,
            "market_ws_acked": self._market_acked,
            "synced": {k: b.synced for k, b in self._books.items()},
            "resyncs": {k: b.resync_count for k, b in self._books.items()},
            "channel_ages_ms": ch_ages,
            "last_depth_ms": self._last_depth_ms,
            "last_book_ticker_ms": self._last_book_ticker_ms,
            "last_agg_trade_ms": self._last_agg_trade_ms,
            "radar": radar_summary,
            "last_eval_ms": self._last_eval_ms,
            "last_error": self._last_error,
        }

    def read_ui_focus_symbol(self) -> str | None:
        """Read active UI focus symbol from delivery.db strictly in mode=ro."""
        if self._delivery_db_path is None or not self._delivery_db_path.is_file():
            return None
        try:
            if self._focus_pool is None:
                self._focus_pool = ReadOnlyPool(self._delivery_db_path, pool_size=1)
            row = self._focus_pool.fetchone("SELECT symbol FROM ui_focus WHERE slot = 'primary';")
            return str(row["symbol"]) if row is not None else None
        except (sqlite3.Error, OSError) as exc:
            LOGGER.warning("read_ui_focus_symbol failed: %s", exc)
            return None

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

    def _enqueue_resync(self, gen: int, ex: str) -> None:
        key = (gen, ex)
        if key in self._resync_pending:
            return
        self._resync_pending.add(key)
        self._resync_queue.put_nowait(key)

    def _on_public_ack_ready(self, gen: int) -> None:
        if gen != self._generation:
            return
        self._public_acked = True
        for ex in self._books:
            self._enqueue_resync(gen, ex)

    def _on_market_ack_ready(self, gen: int) -> None:
        if gen != self._generation:
            return
        self._market_acked = True

    def _on_public_disconnected(self, gen: int) -> None:
        if gen != self._generation:
            return
        self._public_acked = False
        self._reset_all_books_unsynced(gen)

    def _on_market_disconnected(self, gen: int) -> None:
        if gen != self._generation:
            return
        self._market_acked = False
        self._latest_radar.clear()
        for tracker in self._trackers.values():
            tracker.reset()

    def _handle_payload(self, gen: int, msg: Any) -> None:
        if gen != self._generation:
            return
        if isinstance(msg, dict) and "data" in msg:
            msg = msg["data"]
        if not isinstance(msg, dict):
            return
        etype = msg.get("e")
        ex_id = str(msg.get("s") or msg.get("ps") or "").upper()
        # st=1 USD-M, st=2 COIN-M. Pair must never override contract symbol.
        st = msg.get("st", 1)
        if isinstance(st, bool) or st not in (1, "1") or ex_id not in self._books:
            return
        now_ms = int(time.time() * 1000)

        if etype == "bookTicker" or (etype is None and "b" in msg and "a" in msg and "u" in msg):
            self._last_book_ticker_ms = now_ms
            return

        if etype == "depthUpdate":
            self._last_depth_ms = now_ms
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
                self._latest_radar.pop(ex_id, None)
                tracker = self._trackers.get(ex_id)
                if tracker is not None:
                    tracker.reset()
                self._enqueue_resync(gen, ex_id)
        elif etype == "aggTrade":
            self._last_agg_trade_ms = now_ms
            price = float(msg.get("p") or 0.0)
            qty = float(msg.get("q") or 0.0)
            notional = price * qty
            if price > 0 and qty > 0:
                tracker = self._trackers.get(ex_id)
                book = self._books.get(ex_id)
                if tracker is not None and book is not None and book.synced:
                    side: Literal["BID", "ASK"] = "BID" if bool(msg.get("m")) else "ASK"
                    tracker.record_fill(side, price, notional)

    async def run_for_symbols(
        self,
        exchange_ids: Sequence[str],
        *,
        median_5m_vol_map: dict[str, float] | None = None,
        tick_size_map: dict[str, float] | None = None,
        eval_interval_s: float = 2.0,
    ) -> None:
        """Stream L2 orderbooks strictly for *exchange_ids* with split public/market endpoints."""
        targets = [ex.upper() for ex in exchange_ids[: self._max_symbols]]
        if not targets:
            return
        self._generation += 1
        gen = self._generation
        self._public_acked = False
        self._market_acked = False
        self._last_depth_ms = 0
        self._last_book_ticker_ms = 0
        self._last_agg_trade_ms = 0
        self._last_error = ""
        self._last_eval_ms = 0
        self._stop_evt.clear()
        self._resync_queue = asyncio.Queue()
        self._resync_pending.clear()
        self._books = {ex: LocalOrderBook(ex) for ex in targets}
        ticks = tick_size_map or {}
        self._trackers = {
            ex: OrderBookSpoofTracker(tick_size=max(ticks.get(ex, 0.01), 1e-9)) for ex in targets
        }
        self._latest_radar.clear()
        self._median_5m_vol = dict(median_5m_vol_map or {})

        public_streams: list[str] = []
        market_streams: list[str] = []
        for ex in targets:
            low = ex.lower()
            public_streams.append(f"{low}@depth@100ms")
            public_streams.append(f"{low}@bookTicker")
            market_streams.append(f"{low}@aggTrade")

        async with aiohttp.ClientSession() as session:
            pub_ws_task = asyncio.create_task(
                self._ws_loop(gen, public_streams, is_public=True), name="layer-b-public-ws"
            )
            mkt_ws_task = asyncio.create_task(
                self._ws_loop(gen, market_streams, is_public=False), name="layer-b-market-ws"
            )
            resync_task = asyncio.create_task(
                self._resync_loop(gen, session), name="layer-b-resync"
            )
            eval_task = asyncio.create_task(
                self._eval_loop(gen, eval_interval_s), name="layer-b-eval"
            )
            stop_task = asyncio.create_task(self._stop_evt.wait(), name="layer-b-stop")
            children: list[asyncio.Task[Any]] = [pub_ws_task, mkt_ws_task, resync_task, eval_task]
            try:
                done, _ = await asyncio.wait(
                    [*children, stop_task],
                    return_when=asyncio.FIRST_COMPLETED,
                )
                for task in done:
                    if task is stop_task:
                        continue
                    exc = task.exception()
                    if exc is not None:
                        self._last_error = f"{task.get_name()}: {exc}"
                        LOGGER.warning("Layer B child task %s failed: %s", task.get_name(), exc)
            finally:
                self._stop_evt.set()
                all_tasks: list[asyncio.Task[Any]] = [*children, stop_task]
                for t in all_tasks:
                    t.cancel()
                try:
                    await self._disconnect_active_transports()
                finally:
                    await asyncio.gather(*all_tasks, return_exceptions=True)
                    self._generation += 1
                    self._books.clear()
                    self._latest_radar.clear()
                    self._resync_pending.clear()
                    self._last_depth_ms = self._last_book_ticker_ms = self._last_agg_trade_ms = 0

    def close(self) -> None:
        """Release the long-lived focus reader only on service shutdown."""
        self.stop()
        if self._focus_pool is not None:
            self._focus_pool.close()
            self._focus_pool = None

    def stop(self) -> None:
        self._stop_evt.set()
        if self._public_transport is not None:
            self._public_transport.disconnect()
        if self._market_transport is not None:
            self._market_transport.disconnect()

    async def _disconnect_active_transports(self) -> None:
        transports = [t for t in (self._public_transport, self._market_transport) if t is not None]
        self._public_transport = None
        self._market_transport = None

        async def _close_one(transport: picows.WSTransport) -> None:
            transport.disconnect()
            try:
                await asyncio.wait_for(transport.wait_disconnected(), timeout=3.0)
            except (TimeoutError, OSError, picows.WSError):
                LOGGER.warning("Layer B disconnect failed", exc_info=True)

        if transports:
            await asyncio.gather(*(_close_one(t) for t in transports), return_exceptions=True)

    def _reset_all_books_unsynced(self, gen: int) -> None:
        if gen != self._generation:
            return
        self._latest_radar.clear()
        self._last_eval_ms = 0
        for ex, book in self._books.items():
            book.reset_for_resync()
            tracker = self._trackers.get(ex)
            if tracker is not None:
                tracker.reset()

    async def _ws_loop(self, gen: int, streams: list[str], *, is_public: bool) -> None:
        url = self._ws_public_url if is_public else self._ws_market_url
        on_ack = self._on_public_ack_ready if is_public else self._on_market_ack_ready
        on_disc = self._on_public_disconnected if is_public else self._on_market_disconnected

        def _factory() -> picows.WSListener:
            return _PublicStreamListener(
                generation=gen,
                streams=streams,
                on_payload=self._handle_payload,
                on_ack_ready=on_ack,
                on_disconnected=on_disc,
            )

        backoff = 1.0
        while not self._stop_evt.is_set() and gen == self._generation:
            transport: picows.WSTransport | None = None
            conn_start_s = time.monotonic()
            try:
                transport, _ = await picows.ws_connect(
                    _factory,
                    url,
                    enable_auto_ping=True,
                    enable_auto_pong=True,
                )
                if is_public:
                    self._public_transport = transport
                else:
                    self._market_transport = transport
                await transport.wait_disconnected()
            except asyncio.CancelledError:
                if transport is not None:
                    transport.disconnect()
                raise
            except (OSError, picows.WSError, RuntimeError) as exc:
                self._last_error = f"ws({'public' if is_public else 'market'}): {exc}"
                LOGGER.warning("Layer B %s WS error: %s", "public" if is_public else "market", exc)
            finally:
                if is_public:
                    if self._public_transport is transport:
                        self._public_transport = None
                    if self._public_acked:
                        self._on_public_disconnected(gen)
                else:
                    if self._market_transport is transport:
                        self._market_transport = None
                    self._on_market_disconnected(gen)
            if not self._stop_evt.is_set() and gen == self._generation:
                if (time.monotonic() - conn_start_s) >= 30.0:
                    backoff = 1.0
                await asyncio.sleep((0.5 + secrets.randbelow(501) / 1000.0) * backoff)
                backoff = min(backoff * 2.0, 30.0)

    async def _resync_loop(self, gen: int, session: aiohttp.ClientSession) -> None:
        while not self._stop_evt.is_set() and gen == self._generation:
            item_gen, ex = await self._resync_queue.get()
            self._resync_pending.discard((item_gen, ex))
            if item_gen != gen or not self._public_acked:
                continue
            book = self._books.get(ex)
            if book is None:
                continue
            try:
                await asyncio.sleep(0.35)
                if gen != self._generation or not self._public_acked:
                    continue
                last_id, bids, asks = await self.fetch_depth_snapshot(session, ex, limit=500)
                if gen != self._generation or not self._public_acked:
                    continue
                if not book.apply_snapshot(last_update_id=last_id, bids=bids, asks=asks):
                    LOGGER.info("L2 sequence gap on %s during snapshot; retrying resync", ex)
                    await asyncio.sleep(1.0)
                    self._enqueue_resync(gen, ex)
            except asyncio.CancelledError:
                raise
            except (
                aiohttp.ClientError, OSError, ValueError, KeyError, TypeError, RuntimeError,
            ) as exc:
                self._last_error = f"snapshot({ex}): {exc}"
                LOGGER.warning("L2 snapshot failed for %s: %s", ex, exc)
                await asyncio.sleep(2.0)
                if gen == self._generation and self._public_acked:
                    self._enqueue_resync(gen, ex)

    async def _eval_loop(self, gen: int, interval_s: float) -> None:
        while not self._stop_evt.is_set() and gen == self._generation:
            await asyncio.sleep(interval_s)
            if not (self._public_acked and self._market_acked):
                continue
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
                self._latest_radar[ex] = res
                self._last_eval_ms = int(time.time() * 1000)
