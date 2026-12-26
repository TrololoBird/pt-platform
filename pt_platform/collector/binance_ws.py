"""Sharded picows WebSocket client for Binance USD-M Layer A market streams.

Layer A subscribes strictly to:
- <symbol>@kline_<tf> for 5m..1d (emitting strictly closed candles k.x == True)
- !ticker@arr
- !markPrice@arr
- !forceOrder@arr

Strictly NO @aggTrade, @depth, or @bookTicker streams in Layer A.
"""

from __future__ import annotations

import asyncio
import logging
import math
import secrets
import time
from collections.abc import Callable, Mapping, Sequence
from typing import Any

import picows

from pt_platform.core.json_codec import JSONDecodeError, dumps_bytes, loads
from pt_platform.core.types import (
    TF_MS,
    Candle,
    ForceOrderEvent,
    TickerSnapshot,
    Timeframe,
    is_timeframe,
)

LOGGER = logging.getLogger("pt_platform.collector.binance_ws")

_FORBIDDEN_LAYER_A_TOKENS = ("@aggtrade", "@depth", "@bookticker")
_SUBSCRIBE_BATCH_SIZE = 50


def build_market_streams(
    exchange_ids: Sequence[str],
    timeframes: Sequence[Timeframe],
) -> list[str]:
    """Build Layer A stream list: @kline for all symbols x TFs + global market arrays."""
    streams: list[str] = ["!ticker@arr", "!markPrice@arr", "!forceOrder@arr"]
    for ex_id in exchange_ids:
        lower = ex_id.strip().lower()
        if not lower:
            continue
        for tf in timeframes:
            streams.append(f"{lower}@kline_{tf}")
    return streams


def shard_streams(streams: Sequence[str], max_per_shard: int = 180) -> list[list[str]]:
    """Split *streams* into shards <= *max_per_shard*, keeping each symbol's TFs together."""
    if not (1 <= max_per_shard <= 200):
        raise ValueError(f"max_per_shard must be in [1, 200], got {max_per_shard}")
    globals_list: list[str] = []
    by_symbol: dict[str, list[str]] = {}
    for stream in streams:
        low = stream.lower()
        for forbidden in _FORBIDDEN_LAYER_A_TOKENS:
            if forbidden in low:
                raise ValueError(f"Forbidden Layer A stream detected: {stream}")
        if "@kline_" in low:
            sym_key = low.split("@kline_", 1)[0]
            by_symbol.setdefault(sym_key, []).append(stream)
        else:
            globals_list.append(stream)

    groups: list[list[str]] = []
    if globals_list:
        groups.append(globals_list)
    groups.extend(by_symbol.values())

    shards: list[list[str]] = []
    current: list[str] = []
    for group in groups:
        if len(group) > max_per_shard:
            if current:
                shards.append(current)
                current = []
            for idx in range(0, len(group), max_per_shard):
                shards.append(group[idx : idx + max_per_shard])
            continue
        if current and len(current) + len(group) > max_per_shard:
            shards.append(current)
            current = []
        current.extend(group)
    if current:
        shards.append(current)
    return shards


class _BinanceShardListener(picows.WSListener):
    """Per-connection picows listener handling frames, full ACK tracking, and dispatch."""

    def __init__(
        self,
        *,
        shard_id: int,
        streams: list[str],
        on_payload: Callable[[Any], None],
        on_ack_ready: Callable[[int], None],
        on_subscribe_error: Callable[[int, Any], None],
        on_disconnected: Callable[[int], None],
        ack_timeout_s: float = 25.0,
    ) -> None:
        super().__init__()
        self._shard_id = shard_id
        self._streams = streams
        self._on_payload = on_payload
        self._on_ack_ready = on_ack_ready
        self._on_subscribe_error = on_subscribe_error
        self._on_disconnected = on_disconnected
        self._ack_timeout_s = ack_timeout_s
        self._frag_buf = bytearray()
        self._sub_task: asyncio.Task[None] | None = None
        self._ack_timeout_task: asyncio.Task[None] | None = None
        self._expected_req_ids: set[int] = set(
            range(1, (len(streams) + _SUBSCRIBE_BATCH_SIZE - 1) // _SUBSCRIBE_BATCH_SIZE + 1)
        )
        self._acked_req_ids: set[int] = set()
        self._ready_fired = False

    def on_ws_connected(self, transport: picows.WSTransport) -> None:
        self._acked_req_ids.clear()
        self._ready_fired = False
        if not self._expected_req_ids:
            self._ready_fired = True
            self._on_ack_ready(self._shard_id)
            return
        self._sub_task = asyncio.create_task(self._send_subscriptions(transport))
        self._ack_timeout_task = asyncio.create_task(self._watch_ack_timeout(transport))

    async def _watch_ack_timeout(self, transport: picows.WSTransport) -> None:
        await asyncio.sleep(self._ack_timeout_s)
        if not self._ready_fired:
            LOGGER.warning(
                "Shard %d SUBSCRIBE ACK timeout after %.1fs; disconnecting",
                self._shard_id,
                self._ack_timeout_s,
            )
            transport.disconnect()

    async def _send_subscriptions(self, transport: picows.WSTransport) -> None:
        try:
            req_id = 1
            for i in range(0, len(self._streams), _SUBSCRIBE_BATCH_SIZE):
                batch = self._streams[i : i + _SUBSCRIBE_BATCH_SIZE]
                payload = dumps_bytes({"method": "SUBSCRIBE", "params": batch, "id": req_id})
                transport.send(picows.WSMsgType.TEXT, payload)
                req_id += 1
                if i + _SUBSCRIBE_BATCH_SIZE < len(self._streams):
                    await asyncio.sleep(0.25)
        except asyncio.CancelledError:
            raise
        except (picows.WSError, OSError, RuntimeError, ValueError) as exc:
            LOGGER.warning("Shard %d subscription send error: %s", self._shard_id, exc)
            self._on_subscribe_error(self._shard_id, str(exc))
            transport.disconnect()

    def _handle_control_msg(self, transport: picows.WSTransport, msg: dict[str, Any]) -> bool:
        if "id" not in msg or ("result" not in msg and "error" not in msg):
            return False
        req_id = msg.get("id")
        if "error" in msg and msg["error"] is not None:
            LOGGER.warning("Shard %d SUB err id=%s: %s", self._shard_id, req_id, msg["error"])
            self._on_subscribe_error(self._shard_id, msg["error"])
            transport.disconnect()
            return True
        if isinstance(req_id, int) and req_id in self._expected_req_ids:
            self._acked_req_ids.add(req_id)
            if not self._ready_fired and self._acked_req_ids >= self._expected_req_ids:
                self._ready_fired = True
                if self._ack_timeout_task is not None and not self._ack_timeout_task.done():
                    self._ack_timeout_task.cancel()
                self._on_ack_ready(self._shard_id)
        return True

    def on_ws_frame(self, transport: picows.WSTransport, frame: picows.WSFrame) -> None:
        msg_type = frame.msg_type
        if msg_type == picows.WSMsgType.CLOSE:
            transport.disconnect()
            return
        if msg_type not in (
            picows.WSMsgType.TEXT,
            picows.WSMsgType.BINARY,
            picows.WSMsgType.CONTINUATION,
        ):
            return
        chunk = frame.get_payload_as_bytes()
        if not frame.fin:
            self._frag_buf.extend(chunk)
            return
        raw = bytes(self._frag_buf) + chunk if self._frag_buf else chunk
        self._frag_buf.clear()
        if not raw:
            return
        try:
            parsed = loads(raw)
        except JSONDecodeError as exc:
            LOGGER.debug("Shard %d JSON decode error: %s", self._shard_id, exc)
            return
        if isinstance(parsed, dict) and self._handle_control_msg(transport, parsed):
            return
        self._on_payload(parsed)

    def on_ws_disconnected(self, transport: picows.WSTransport) -> None:
        del transport
        if self._sub_task is not None and not self._sub_task.done():
            self._sub_task.cancel()
        if self._ack_timeout_task is not None and not self._ack_timeout_task.done():
            self._ack_timeout_task.cancel()
        self._on_disconnected(self._shard_id)


class BinanceMarketWS:
    """Manages sharded picows connections to Binance USD-M /market/stream."""

    def __init__(
        self,
        *,
        ws_url: str,
        exchange_id_to_symbol: Mapping[str, str],
        timeframes: Sequence[Timeframe],
        max_streams_per_shard: int = 180,
        connect_timeout_s: float = 15.0,
        auto_ping_idle_s: float = 20.0,
        auto_ping_reply_s: float = 15.0,
        reconnect_min_s: float = 1.0,
        reconnect_max_s: float = 30.0,
        on_closed_candle: Callable[[Candle], None],
        on_ticker_update: Callable[[TickerSnapshot], None],
        on_force_order: Callable[[ForceOrderEvent], None],
        on_shard_reconnected: Callable[[int, list[str]], None] | None = None,
        on_shard_disconnected: Callable[[int, list[str]], None] | None = None,
        on_subscribe_error: Callable[[int, Any], None] | None = None,
        on_all_shards_connected: Callable[[], None] | None = None,
        on_invalid_candle: Callable[[str, Timeframe], None] | None = None,
    ) -> None:
        self._ws_url = ws_url
        self._id_to_symbol = {k.upper(): v for k, v in exchange_id_to_symbol.items()}
        self._timeframes = tuple(timeframes)
        self._connect_timeout_s = connect_timeout_s
        self._auto_ping_idle_s = auto_ping_idle_s
        self._auto_ping_reply_s = auto_ping_reply_s
        self._reconnect_min_s = reconnect_min_s
        self._reconnect_max_s = reconnect_max_s
        self._on_closed_candle = on_closed_candle
        self._on_ticker_update = on_ticker_update
        self._on_force_order = on_force_order
        self._on_shard_reconnected = on_shard_reconnected
        self._on_shard_disconnected = on_shard_disconnected
        self._on_subscribe_error_cb = on_subscribe_error
        self._on_all_shards_connected = on_all_shards_connected
        self._on_invalid_candle = on_invalid_candle

        streams = build_market_streams(list(self._id_to_symbol.keys()), self._timeframes)
        self._shards = shard_streams(streams, max_per_shard=max_streams_per_shard)
        self._connected_shards: set[int] = set()
        self._ever_connected_shards: set[int] = set()
        self._reconnect_count = 0
        self._subscribe_error_count = 0
        self._last_exchange_event_ms = 0
        self.clock_skew_ms: int | None = None
        self._last_kline_ms = 0
        self._last_ticker_ms = 0
        self._last_mark_ms = 0
        self._last_force_order_ms = 0
        self._all_connected_evt = asyncio.Event()
        self._stop_evt = asyncio.Event()
        self._tasks: list[asyncio.Task[None]] = []
        self._transports: dict[int, picows.WSTransport] = {}
        self._ticker_cache: dict[str, TickerSnapshot] = {}

    @property
    def shards_total(self) -> int:
        return len(self._shards)

    @property
    def shards_connected(self) -> int:
        return len(self._connected_shards)

    @property
    def reconnect_count(self) -> int:
        return self._reconnect_count

    @property
    def subscribe_error_count(self) -> int:
        return self._subscribe_error_count

    @property
    def last_exchange_event_ms(self) -> int:
        return self._last_exchange_event_ms

    def channel_ages_ms(self, now_ms: int) -> dict[str, int]:
        def _age(ts: int) -> int:
            return max(now_ms - ts, 0) if ts > 0 else -1

        return {
            **({"clock_skew_ms": self.clock_skew_ms} if self.clock_skew_ms is not None else {}),
            "kline": _age(self._last_kline_ms),
            "ticker": _age(self._last_ticker_ms),
            "mark": _age(self._last_mark_ms),
            "force_order": _age(self._last_force_order_ms),
        }

    def unacked_shard_streams(self) -> list[str]:
        """Return streams belonging to shards that have not completed SUBSCRIBE ACK."""
        out: list[str] = []
        for idx, shard in enumerate(self._shards):
            if idx not in self._connected_shards:
                out.extend(shard)
        return out

    async def start(self) -> None:
        """Spawn reconnect supervisor tasks for every WS shard."""
        self._stop_evt.clear()
        self._all_connected_evt.clear()
        for shard_id, shard in enumerate(self._shards):
            task = asyncio.create_task(
                self._run_shard(shard_id, shard),
                name=f"ws-shard-{shard_id}",
            )
            self._tasks.append(task)
            await asyncio.sleep(0.15)

    async def wait_connected(self, timeout_s: float = 35.0) -> bool:
        """Wait until ALL shards have completed full SUBSCRIBE ACK."""
        try:
            await asyncio.wait_for(self._all_connected_evt.wait(), timeout=timeout_s)
            return len(self._connected_shards) >= len(self._shards)
        except TimeoutError:
            LOGGER.warning(
                "Timed out waiting for all WS shards ACK (%d/%d connected)",
                self.shards_connected,
                self.shards_total,
            )
            return False

    async def stop(self) -> None:
        """Gracefully disconnect all shards and cancel supervisor tasks."""
        self._stop_evt.set()
        for transport in list(self._transports.values()):
            transport.disconnect()
        for task in self._tasks:
            task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()
        self._transports.clear()
        self._connected_shards.clear()
        self._all_connected_evt.clear()

    def _mark_ack_ready(self, shard_id: int) -> None:
        is_reconnect = shard_id in self._ever_connected_shards
        self._ever_connected_shards.add(shard_id)
        self._connected_shards.add(shard_id)
        if len(self._connected_shards) >= len(self._shards):
            self._all_connected_evt.set()
            if self._on_all_shards_connected is not None:
                self._on_all_shards_connected()
        if is_reconnect:
            self._reconnect_count += 1
        if is_reconnect and self._on_shard_reconnected is not None:
            self._on_shard_reconnected(shard_id, self._shards[shard_id])

    def _handle_subscribe_error(self, shard_id: int, err: Any) -> None:
        self._subscribe_error_count += 1
        if self._on_subscribe_error_cb is not None:
            self._on_subscribe_error_cb(shard_id, err)

    def _mark_disconnected(self, shard_id: int) -> None:
        was_connected = shard_id in self._connected_shards
        self._connected_shards.discard(shard_id)
        if len(self._connected_shards) < len(self._shards):
            self._all_connected_evt.clear()
        if (
            was_connected
            and not self._stop_evt.is_set()
            and self._on_shard_disconnected is not None
        ):
            self._on_shard_disconnected(shard_id, self._shards[shard_id])

    async def _run_shard(self, shard_id: int, streams: list[str]) -> None:
        backoff = self._reconnect_min_s
        acked_this_conn = False

        def _on_ack(ready_id: int) -> None:
            nonlocal acked_this_conn
            acked_this_conn = True
            self._mark_ack_ready(ready_id)

        def _make_listener() -> picows.WSListener:
            return _BinanceShardListener(
                shard_id=shard_id,
                streams=streams,
                on_payload=self._handle_payload,
                on_ack_ready=_on_ack,
                on_subscribe_error=self._handle_subscribe_error,
                on_disconnected=self._mark_disconnected,
            )

        while not self._stop_evt.is_set():
            acked_this_conn = False
            conn_start_s = time.monotonic()
            try:
                transport, _listener = await picows.ws_connect(
                    _make_listener,
                    self._ws_url,
                    websocket_handshake_timeout=self._connect_timeout_s,
                    enable_auto_ping=True,
                    auto_ping_idle_timeout=self._auto_ping_idle_s,
                    auto_ping_reply_timeout=self._auto_ping_reply_s,
                    enable_auto_pong=True,
                )
                self._transports[shard_id] = transport
                await transport.wait_disconnected()
            except asyncio.CancelledError:
                raise
            except (picows.WSError, OSError, RuntimeError, ValueError) as exc:
                LOGGER.warning("WS shard %d error: %s (reconnect in %.1fs)", shard_id, exc, backoff)
            finally:
                self._transports.pop(shard_id, None)
                self._mark_disconnected(shard_id)

            if self._stop_evt.is_set():
                break
            if acked_this_conn and (time.monotonic() - conn_start_s) >= 30.0:
                backoff = self._reconnect_min_s
            delay = (0.5 + secrets.randbelow(501) / 1000.0) * backoff
            await asyncio.sleep(delay)
            backoff = min(backoff * 2.0, self._reconnect_max_s)

    def _handle_payload(self, msg: Any) -> None:
        if isinstance(msg, dict):
            if "data" in msg and "stream" in msg:
                msg = msg["data"]
            elif "result" in msg and "id" in msg:
                return

        if isinstance(msg, list):
            for item in msg:
                if isinstance(item, dict):
                    self._dispatch_event(item)
            return

        if isinstance(msg, dict):
            self._dispatch_event(msg)

    def _dispatch_event(self, event: dict[str, Any]) -> None:
        etype = event.get("e")
        # CM/UM unified streams carry st=1 (USD-M), st=2 (COIN-M).
        # Older messages without st remain valid on the USD-M route.
        nested = event.get("o") if etype == "forceOrder" else None
        kline = event.get("k") if etype == "kline" else None
        for payload in (event, nested, kline):
            if isinstance(payload, dict) and "st" in payload:
                st = payload["st"]
                if not isinstance(st, int) or isinstance(st, bool) or st != 1:
                    return
        ev_ms = event.get("E")
        if not isinstance(ev_ms, int) or isinstance(ev_ms, bool) or ev_ms <= 0:
            LOGGER.warning("Ignoring %s event without a valid exchange timestamp", etype)
            return
        if ev_ms > self._last_exchange_event_ms:
            self._last_exchange_event_ms = ev_ms
            self.clock_skew_ms = int(time.time() * 1000) - ev_ms
        if etype == "kline":
            self._handle_kline(event)
        elif etype == "24hrTicker":
            self._handle_ticker(event)
        elif etype == "markPriceUpdate":
            self._handle_mark_price(event)
        elif etype == "forceOrder":
            self._handle_force_order(event)

    def _handle_kline(self, event: dict[str, Any]) -> None:
        k = event.get("k")
        if not isinstance(k, dict) or k.get("x") is not True:
            return
        ex_id = str(k.get("s") or event.get("s") or "").upper()
        symbol = self._id_to_symbol.get(ex_id)
        tf_raw = str(k.get("i") or "")
        if symbol is None or not is_timeframe(tf_raw):
            return
        tf: Timeframe = tf_raw
        step = TF_MS[tf]
        try:
            raw_t, raw_close_t, raw_n = k["t"], k["T"], k["n"]
            if any(isinstance(v, bool) for v in (raw_t, raw_close_t, raw_n)):
                raise ValueError("boolean kline timestamp/count")
            open_ts = int(raw_t)
            close_ts = int(raw_close_t)
            trades_count = int(raw_n)
            open_p = float(k["o"])
            high_p = float(k["h"])
            low_p = float(k["l"])
            close_p = float(k["c"])
            volume = float(k["v"])
            quote_vol = float(k["q"])
            taker_buy_q = float(k["Q"])
        except (KeyError, TypeError, ValueError, OverflowError) as exc:
            LOGGER.warning("Ignoring malformed kline payload for %s %s: %s", symbol, tf, exc)
            return
        if (
            open_ts < 0
            or open_ts % step != 0
            or close_ts != open_ts + step - 1
            or trades_count < 0
            or not all(
                math.isfinite(x)
                for x in (open_p, high_p, low_p, close_p, volume, quote_vol, taker_buy_q)
            )
            or not all(x > 0.0 for x in (open_p, high_p, low_p, close_p))
            or low_p > high_p
            or high_p < max(open_p, close_p)
            or low_p > min(open_p, close_p)
            or volume < 0.0
            or quote_vol < 0.0
            or taker_buy_q < 0.0
            or taker_buy_q > quote_vol + 1e-9 * max(1.0, quote_vol)
        ):
            LOGGER.warning(
                "Ignoring invalid kline values for %s %s open_ts=%d", symbol, tf, open_ts
            )
            if self._on_invalid_candle is not None:
                self._on_invalid_candle(symbol, tf)
            return
        ev_ms = int(event["E"])
        if ev_ms > self._last_kline_ms:
            self._last_kline_ms = ev_ms
        candle = Candle(
            symbol=symbol,
            tf=tf,
            open_ts=open_ts,
            close_ts=close_ts,
            open=open_p,
            high=high_p,
            low=low_p,
            close=close_p,
            volume=volume,
            quote_volume=quote_vol,
            taker_buy_quote_volume=taker_buy_q,
            trades_count=trades_count,
            is_closed=True,
        )
        self._on_closed_candle(candle)

    def _handle_ticker(self, event: dict[str, Any]) -> None:
        ex_id = str(event.get("s") or "").upper()
        symbol = self._id_to_symbol.get(ex_id)
        if symbol is None:
            return
        ev_ms = int(event["E"])
        prev = self._ticker_cache.get(symbol)
        if prev is not None and ev_ms < prev.ts_ticker_ms:
            return
        raw_last = event.get("c")
        try:
            last_p = float(raw_last) if raw_last is not None else 0.0
        except (TypeError, ValueError):
            last_p = 0.0
        has_valid_last = math.isfinite(last_p) and last_p > 0.0
        if not has_valid_last:
            return
        if ev_ms > self._last_ticker_ms:
            self._last_ticker_ms = ev_ms
        snap = TickerSnapshot(
            symbol=symbol,
            ts_ms=ev_ms,
            last_price=last_p,
            mark_price=prev.mark_price if prev is not None else 0.0,
            index_price=prev.index_price if prev is not None else 0.0,
            funding_rate=prev.funding_rate if prev is not None else 0.0,
            next_funding_ts=prev.next_funding_ts if prev is not None else 0,
            volume_24h_usdt=float(event.get("q") or 0.0),
            price_change_pct_24h=float(event.get("P") or 0.0),
            ts_ticker_ms=ev_ms,
            ts_mark_ms=prev.ts_mark_ms if prev is not None else 0,
        )
        self._ticker_cache[symbol] = snap
        self._on_ticker_update(snap)

    def _handle_mark_price(self, event: dict[str, Any]) -> None:
        ex_id = str(event.get("s") or "").upper()
        symbol = self._id_to_symbol.get(ex_id)
        if symbol is None:
            return
        ev_ms = int(event["E"])
        prev = self._ticker_cache.get(symbol)
        if prev is not None and ev_ms < prev.ts_mark_ms:
            return
        raw_mark = event.get("p")
        try:
            mark_p = float(raw_mark) if raw_mark is not None else 0.0
        except (TypeError, ValueError):
            mark_p = 0.0
        if not (math.isfinite(mark_p) and mark_p > 0.0):
            return
        if ev_ms > self._last_mark_ms:
            self._last_mark_ms = ev_ms
        snap = TickerSnapshot(
            symbol=symbol,
            ts_ms=ev_ms,
            last_price=prev.last_price if prev is not None else 0.0,
            mark_price=mark_p,
            index_price=float(event.get("i") or 0.0),
            funding_rate=float(event.get("r") or 0.0),
            next_funding_ts=int(event.get("T") or 0),
            volume_24h_usdt=prev.volume_24h_usdt if prev is not None else 0.0,
            price_change_pct_24h=prev.price_change_pct_24h if prev is not None else 0.0,
            ts_ticker_ms=prev.ts_ticker_ms if prev is not None else 0,
            ts_mark_ms=ev_ms,
        )
        self._ticker_cache[symbol] = snap
        self._on_ticker_update(snap)

    def _handle_force_order(self, event: dict[str, Any]) -> None:
        order = event.get("o")
        if not isinstance(order, dict):
            return
        ex_id = str(order.get("s") or "").upper()
        symbol = self._id_to_symbol.get(ex_id)
        if symbol is None:
            return
        ev_ms = int(order.get("T") or event["E"])
        side_raw = str(order.get("S") or "SELL").upper()
        side = "BUY" if side_raw == "BUY" else "SELL"
        price = float(order.get("ap") or order.get("p") or 0.0)
        qty = float(order.get("z") or order.get("q") or 0.0)
        if not (price > 0.0 and qty > 0.0):
            return
        self._last_force_order_ms = max(self._last_force_order_ms, ev_ms)
        fo = ForceOrderEvent(
            symbol=symbol,
            ts_ms=ev_ms,
            side=side,
            price=price,
            qty=qty,
            quote_qty=price * qty,
            order_status=str(order.get("X") or "FILLED"),
        )
        self._on_force_order(fo)
