"""Thin ccxt.pro.bingx gateway for LIVE USDT-M swap execution."""

from __future__ import annotations

import asyncio
import contextvars
import datetime
import email.utils
import hashlib
import logging
import math
from collections.abc import Callable
from dataclasses import dataclass
from enum import StrEnum
from typing import Any, Literal, cast

import ccxt
import ccxt.pro as ccxtpro
from ccxt.base.types import ConstructorArgs

from pt_platform.config import ExecutionConfig, is_symbol_in_monitoring_denylist
from pt_platform.strategies.common import round_tick

LOGGER = logging.getLogger("pt_platform.execution.bingx_gateway")


def account_fingerprint(mode_label: Literal["LIVE"], api_key: str) -> str:
    """Derive deterministic account identifier matching historical SHA-256 prefix format."""
    # High-entropy API key DB partition ID (not password storage; preserves execution.db keys).
    # codeql[py/weak-sensitive-data-hashing]
    digest = hashlib.sha256(api_key.encode()).hexdigest()[:20]
    return f"bingx_{mode_label.lower()}_{digest}"
_RESP_HDRS_VAR: contextvars.ContextVar[list[dict[str, Any]] | None] = contextvars.ContextVar(
    "bingx_resp_headers", default=None
)


@dataclass(frozen=True, slots=True)
class QuoteSnapshot:
    """BingX quote separating confirmed exchange quote_ts_ms from HTTP Date response_ts_ms."""

    bid: float
    ask: float
    mark: float
    ts_ms: int
    quote_ts_ms: int
    response_ts_ms: int = 0


class GatewayErrorKind(StrEnum):
    IN_FLIGHT = "IN_FLIGHT"
    RATE_LIMIT = "RATE_LIMIT"
    AUTH_P0 = "AUTH_P0"
    REJECT = "REJECT"


def classify_ccxt_error(exc: BaseException) -> GatewayErrorKind:
    """Classify CCXT exceptions according to OMS retry/alert policy."""
    if isinstance(exc, ccxt.AuthenticationError):
        return GatewayErrorKind.AUTH_P0
    if isinstance(exc, (ccxt.RateLimitExceeded, ccxt.DDoSProtection)):
        return GatewayErrorKind.RATE_LIMIT
    if isinstance(exc, ccxt.DuplicateOrderId):
        return GatewayErrorKind.IN_FLIGHT
    if isinstance(exc, (ccxt.InvalidOrder, ccxt.InsufficientFunds, ccxt.BadRequest)):
        return GatewayErrorKind.REJECT
    if isinstance(exc, (ccxt.NetworkError, ccxt.RequestTimeout, ccxt.ExchangeNotAvailable)):
        return GatewayErrorKind.IN_FLIGHT
    return GatewayErrorKind.IN_FLIGHT


def split_fill_window(lo: int, hi: int) -> tuple[tuple[int, int], tuple[int, int]]:
    """Split inclusive time buckets. Never skip a saturated millisecond."""
    if lo >= hi:
        raise RuntimeError(f"Fill history saturated at {lo} ms, cursor advancement blocked")
    mid = (lo + hi) // 2
    return (lo, mid), (mid + 1, hi)


class BingXGateway:
    """Single-per-process ccxt.pro.bingx LIVE USDT-M swap gateway."""

    def __init__(self, cfg: ExecutionConfig) -> None:
        self._cfg = cfg
        self.hedged: bool = cfg.hedged
        self.position_mode_synced: bool = False
        self._leverage_cache: dict[tuple[str, bool], int] = {}
        self._mark_hdr_lock = asyncio.Lock()
        self._ws_state_cb: Callable[[str], None] | None = None
        self.mode_label: Literal["LIVE"] = "LIVE"
        self.account_id: str = account_fingerprint(self.mode_label, cfg.api_key)
        ex_cfg: ConstructorArgs = {
            "apiKey": cfg.api_key,
            "secret": cfg.api_secret,
            "enableRateLimit": True,
            "options": {
                "defaultType": "swap",
                "listenKeyRefreshRate": cfg.listen_key_refresh_ms,
            },
        }
        self._ex: Any = ccxtpro.bingx(ex_cfg)
        self._ex.clients = {}
        self._ex.newUpdates = True
        self._ex.streaming.update(
            {
                "keepAlive": cfg.ws_keep_alive_ms,
                "maxPingPongMisses": 2,
            }
        )
        LOGGER.info("BingXGateway initialized in LIVE mode")
        self._install_listen_key_keepalive()
        self._install_transport_hooks()

    def set_ws_state_callback(self, callback: Callable[[str], None] | None) -> None:
        self._ws_state_cb = callback

    def _install_transport_hooks(self) -> None:
        ex = self._ex
        orig_on_rest = getattr(ex, "on_rest_response", None)
        if callable(orig_on_rest):
            def _wrapped_on_rest(
                status: Any,
                reason: Any,
                url: Any,
                method: Any,
                headers: Any,
                body: Any,
                req_headers: Any,
                req_body: Any,
            ) -> Any:
                holder = _RESP_HDRS_VAR.get()
                if holder is not None and isinstance(headers, dict):
                    holder.append(dict(cast(dict[str, Any], headers)))
                return orig_on_rest(
                    status, reason, url, method, headers, body, req_headers, req_body
                )

            ex.on_rest_response = _wrapped_on_rest

        for hook_name, event_name in (
            ("on_connected", "connected"),
            ("on_close", "closed"),
            ("on_error", "error"),
        ):
            orig = getattr(ex, hook_name, None)
            if callable(orig):
                def _make_hook(orig_fn: Any, ev: str) -> Any:
                    def _hook(client: Any, arg: Any = None) -> Any:
                        try:
                            return orig_fn(client, arg)
                        finally:
                            cb = self._ws_state_cb
                            if cb is not None and "?listenKey=" in str(getattr(client, "url", "")):
                                cb(ev)

                    return _hook

                setattr(ex, hook_name, _make_hook(orig, event_name))

    def _private_ws_client(self) -> Any | None:
        listen_key = self._ex.safe_string(self._ex.options, "listenKey")
        raw_api_urls: object = self._ex.urls.get("api")
        api_urls = cast(dict[str, object], raw_api_urls) if isinstance(raw_api_urls, dict) else {}
        raw_ws_urls: object = api_urls.get("ws")
        ws_urls = cast(dict[str, Any], raw_ws_urls) if isinstance(raw_ws_urls, dict) else {}
        base_url = self._ex.safe_string(ws_urls, "linear")
        if not listen_key or not base_url:
            return None
        url = f"{base_url}?listenKey={listen_key}"
        raw_clients: object = getattr(self._ex, "clients", None)
        if not isinstance(raw_clients, dict):
            return None
        return cast(dict[str, Any], raw_clients).get(url)

    def private_ws_feed_ready(self, feed: Literal["orders", "positions"]) -> bool:
        """Return True when the private WS socket is connected and subscribed for *feed*."""
        client = self._private_ws_client()
        if client is None:
            return False
        closed_fn = getattr(client, "closed", None)
        if callable(closed_fn) and closed_fn():
            return False
        if getattr(client, "error", None) is not None:
            return False
        connected = getattr(client, "connected", None)
        if (
            connected is None
            or not connected.done()
            or connected.cancelled()
            or connected.exception() is not None
        ):
            return False
        raw_subs: object = getattr(client, "subscriptions", None)
        subs = cast(dict[str, object], raw_subs) if isinstance(raw_subs, dict) else {}
        if "swap:private" not in subs:
            return False
        raw_futures: object = getattr(client, "futures", None)
        futures = cast(dict[str, object], raw_futures) if isinstance(raw_futures, dict) else {}
        prefix = "swap:order" if feed == "orders" else "swap:positions"
        return any(k == prefix or k.startswith(f"{prefix}:") for k in futures)

    def private_ws_client_unhealthy(self) -> bool:
        """Return True if an active private WS client is closed or errored."""
        raw_clients: object = getattr(self._ex, "clients", None)
        clients = cast(dict[object, object], raw_clients) if isinstance(raw_clients, dict) else {}
        for url, client in list(clients.items()):
            if "?listenKey=" not in str(url):
                continue
            closed_fn = getattr(client, "closed", None)
            if callable(closed_fn) and closed_fn():
                return True
            if getattr(client, "error", None) is not None:
                return True
            connected: Any = getattr(client, "connected", None)
            if connected is not None and connected.done() and (
                connected.cancelled() or connected.exception() is not None
            ):
                return True
        return False

    def _install_listen_key_keepalive(self) -> None:
        """Prevent ccxt.pro.bingx from minting a fresh listenKey every refresh interval."""
        ex = self._ex

        async def _keep_alive(params: dict[str, Any] | None = None) -> None:
            listen_key = ex.safe_string(ex.options, "listenKey")
            if listen_key is None:
                return
            try:
                await ex.userAuthPrivatePutUserDataStream({"listenKey": listen_key})
            except ccxt.BaseError as error:
                LOGGER.warning("BingX listenKey keepalive failed: %s", error)
                raw_api_urls: object = ex.urls.get("api")
                api_urls = (
                    cast(dict[str, object], raw_api_urls)
                    if isinstance(raw_api_urls, dict)
                    else {}
                )
                raw_ws_urls: object = api_urls.get("ws")
                ws_urls = cast(dict[str, Any], raw_ws_urls) if isinstance(raw_ws_urls, dict) else {}
                for ws_type in ("spot", "linear", "inverse"):
                    base_url = ex.safe_string(ws_urls, ws_type)
                    if base_url is None:
                        continue
                    url = f"{base_url}?listenKey={listen_key}"
                    if url not in ex.clients:
                        continue
                    client = ex.clients[url]
                    for message_hash in list(client.futures.keys()):
                        client.reject(error, message_hash)
                ex.options["listenKey"] = None
                ex.options["lastAuthenticatedTime"] = 0
                return
            ex.options["lastAuthenticatedTime"] = ex.milliseconds()
            refresh_ms = int(ex.safe_integer(ex.options, "listenKeyRefreshRate", 3_600_000))
            next_ms = max(60_000, min(refresh_ms // 2, 1_800_000))
            ex.delay(next_ms, ex.keep_alive_listen_key, params or {})

        ex.keep_alive_listen_key = _keep_alive

    async def start(self) -> None:
        await self._ex.load_markets()
        if self._cfg.api_key and self._cfg.api_secret:
            await self.sync_position_mode(self._cfg.hedged)

    async def _read_hedged(self) -> bool:
        mode: object = await self._ex.fetch_position_mode()
        hedged: object = (
            cast(dict[str, object], mode).get("hedged") if isinstance(mode, dict) else None
        )
        if not isinstance(hedged, bool):
            raise TypeError("Missing or invalid BingX hedged flag")
        return hedged

    async def sync_position_mode(self, desired_hedged: bool) -> bool:
        self.position_mode_synced = False
        current = await self._read_hedged()
        if current != desired_hedged:
            await self._ex.set_position_mode(desired_hedged)
            current = await self._read_hedged()
            if current != desired_hedged:
                raise RuntimeError(
                    f"Position mode verify mismatch: wanted {desired_hedged}, got {current}"
                )
        self.hedged = current
        self.position_mode_synced = True
        return current

    async def ensure_leverage(self, symbol: str, leverage: int) -> None:
        """Idempotently set per-symbol leverage on BingX before entry submission."""
        if leverage < 1:
            raise ValueError(f"leverage must be >= 1, got {leverage}")
        cache_key = (symbol, self.hedged)
        if self._leverage_cache.get(cache_key) == leverage:
            return
        sides: tuple[str, ...] = ("LONG", "SHORT") if self.hedged else ("BOTH",)
        try:
            for side in sides:
                resp: object = await self._ex.set_leverage(leverage, symbol, {"side": side})
                if isinstance(resp, dict):
                    code: object = cast(dict[str, object], resp).get("code")
                    if code is not None and str(code) not in ("0", ""):
                        raise ccxt.ExchangeError(
                            f"BingX set_leverage({symbol}, {leverage}x, {side}) failed: {resp}"
                        )
        except (ccxt.BaseError, OSError) as exc:
            LOGGER.warning(
                "BingX %s set_leverage(%s, %dx) failed: %s",
                self.mode_label,
                symbol,
                leverage,
                exc,
            )
            raise
        self._leverage_cache[cache_key] = leverage

    def has_market(self, symbol: str) -> bool:
        markets: object = self._ex.markets
        raw_m: object = (
            cast(dict[str, object], markets).get(symbol) if isinstance(markets, dict) else None
        )
        if not isinstance(raw_m, dict):
            return False
        m = cast(dict[str, object], raw_m)
        return bool(
            m.get("active") and m.get("swap") and m.get("linear") and m.get("quote") == "USDT"
        )

    def is_market_delisting_or_monitoring(self, symbol: str) -> bool:
        """Inspect denylist and cached exchange market metadata without REST."""
        if is_symbol_in_monitoring_denylist(symbol, self._cfg.monitoring_denylist):
            return True
        markets: object = self._ex.markets
        raw_m: object = (
            cast(dict[str, object], markets).get(symbol) if isinstance(markets, dict) else None
        )
        if not isinstance(raw_m, dict):
            return False
        m = cast(dict[str, object], raw_m)
        if m.get("active") is False:
            return True
        raw_info: object = m.get("info")
        if not isinstance(raw_info, dict):
            return False
        info = cast(dict[str, object], raw_info)
        for key in ("status", "contractStatus", "symbolStatus"):
            val = str(info.get(key) or "").strip().upper()
            if val in {
                "CLOSE",
                "PRE_SETTLE",
                "SETTLING",
                "PRE_DELIVERING",
                "DELIVERING",
                "DELIVERED",
                "DELIST",
                "DELISTING",
                "DELISTED",
                "MONITORING",
                "HALT",
                "BREAK",
            }:
                return True
        if str(info.get("apiStateOpen") or "").strip().lower() == "false":
            return True
        tags: object = info.get("tags")
        if isinstance(tags, (list, tuple, set)):
            typed_tags = cast(list[object] | tuple[object, ...] | set[object], tags)
            lowered = {str(t).strip().lower() for t in typed_tags}
            if lowered & {"monitoring", "delist", "delisting"}:
                return True
        return False

    def market(self, symbol: str) -> dict[str, Any]:
        return dict(self._ex.market(symbol))

    def market_rules(self, symbol: str) -> tuple[float, float, float, float]:
        """Return `(min_qty, step_size, tick_size, min_notional)` from BingX market metadata."""
        m = self.market(symbol)
        raw_prec: object = m.get("precision")
        raw_lim: object = m.get("limits")
        precision = cast(dict[str, Any], raw_prec) if isinstance(raw_prec, dict) else {}
        limits = cast(dict[str, Any], raw_lim) if isinstance(raw_lim, dict) else {}
        raw_amt: object = limits.get("amount")
        raw_cost: object = limits.get("cost")
        amt_lim = cast(dict[str, Any], raw_amt) if isinstance(raw_amt, dict) else {}
        cost_lim = cast(dict[str, Any], raw_cost) if isinstance(raw_cost, dict) else {}
        min_qty = float(amt_lim.get("min") or 0.0)
        step_size = float(precision.get("amount") or 0.0)
        tick_size = float(precision.get("price") or 0.0)
        min_notional = float(cost_lim.get("min") or 0.0)
        return min_qty, step_size, tick_size, min_notional

    def format_price(self, symbol: str, price: float) -> float:
        return float(self._ex.price_to_precision(symbol, price))

    def _format_tick(
        self, symbol: str, price: float, *, mode: Literal["floor", "ceil"]
    ) -> float:
        """Format a price to tick precision outward in the requested direction."""
        markets = getattr(self._ex, "markets", None)
        if (
            isinstance(markets, dict)
            and symbol in markets
            and getattr(self._ex, "precisionMode", ccxt.TICK_SIZE) == ccxt.TICK_SIZE
        ):
            _, _, tick_size, _ = self.market_rules(symbol)
            if math.isfinite(tick_size) and tick_size > 0.0:
                return round_tick(price, tick_size, mode=mode)
        return self.format_price(symbol, price)

    def format_sl_price(
        self, symbol: str, price: float, *, direction: Literal["LONG", "SHORT"]
    ) -> float:
        """Format an SL price to tick precision outward without CCXT nearest-round drift."""
        return self._format_tick(symbol, price, mode="floor" if direction == "LONG" else "ceil")

    def format_be_price(
        self, symbol: str, price: float, *, direction: Literal["LONG", "SHORT"]
    ) -> float:
        """Format a breakeven SL away from entry into profit so fee_floor stays covered."""
        return self._format_tick(symbol, price, mode="ceil" if direction == "LONG" else "floor")

    def format_amount(self, symbol: str, amount: float) -> float:
        return float(self._ex.amount_to_precision(symbol, amount))

    @staticmethod
    def _parse_http_date_ms(hdrs: Any, symbol: str) -> int:
        if not isinstance(hdrs, dict):
            return 0
        hmap = cast(dict[str, object], hdrs)
        date_hdr: object = hmap.get("Date") or hmap.get("date")
        if not isinstance(date_hdr, str) or not date_hdr.strip():
            return 0
        try:
            dt = email.utils.parsedate_to_datetime(date_hdr.strip())
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=datetime.UTC)
            return int(dt.timestamp() * 1000)
        except (TypeError, ValueError, OverflowError):
            LOGGER.warning("Invalid BingX Date header for %s: %r", symbol, date_hdr)
            return 0

    async def fetch_quote_detail(self, symbol: str) -> QuoteSnapshot:
        """Fetch live BBO + markPrice separating confirmed quote_ts_ms from HTTP Date."""
        t = await self._ex.fetch_ticker(symbol)
        hdrs_holder: list[dict[str, Any]] = []
        async with self._mark_hdr_lock:
            self._ex.last_response_headers = None
            token = _RESP_HDRS_VAR.set(hdrs_holder)
            try:
                mp = await self._ex.fetch_mark_price(symbol)
            finally:
                _RESP_HDRS_VAR.reset(token)
            hdrs: Any = (
                hdrs_holder[-1]
                if hdrs_holder
                else getattr(self._ex, "last_response_headers", None)
            )
        response_ts_ms = self._parse_http_date_ms(hdrs, symbol)
        raw_info: object = mp.get("info")
        if raw_info is not None and not isinstance(raw_info, dict):
            LOGGER.warning("Invalid raw BingX mark payload for %s", symbol)
            return QuoteSnapshot(0.0, 0.0, 0.0, 0, 0, response_ts_ms)
        info = cast(dict[str, Any], raw_info) if isinstance(raw_info, dict) else {}
        mark_raw: Any = mp.get("markPrice")
        mark_raw = info.get("markPrice") if mark_raw is None else mark_raw
        ts_mark_raw: Any = mp.get("timestamp")
        ts_mark_raw = info.get("time") if ts_mark_raw is None else ts_mark_raw
        try:
            values: tuple[Any, Any, Any] = (t.get("bid"), t.get("ask"), mark_raw)
            timestamps: tuple[Any, Any] = (t.get("timestamp"), ts_mark_raw)
            if any(isinstance(v, bool) for v in (*values, *timestamps)):
                raise ValueError("Boolean quote field")
            bid, ask, mark = (float(v or 0.0) for v in values)
            ts_ticker, quote_ts_ms = (int(v or 0) for v in timestamps)
        except (ValueError, TypeError, OverflowError):
            LOGGER.warning("Invalid numeric BingX quote fields for %s", symbol)
            return QuoteSnapshot(0.0, 0.0, 0.0, 0, 0, response_ts_ms)

        if not (
            math.isfinite(bid)
            and math.isfinite(ask)
            and math.isfinite(mark)
            and 0.0 < bid <= ask
            and mark > 0.0
        ):
            return QuoteSnapshot(0.0, 0.0, 0.0, ts_ticker, quote_ts_ms, response_ts_ms)
        return QuoteSnapshot(bid, ask, mark, ts_ticker, quote_ts_ms, response_ts_ms)

    async def fetch_quote(self, symbol: str) -> tuple[float, float, float, int, int]:
        """Fetch live BingX `(bid, ask, mark, ts_ticker_ms, quote_ts_ms)`.

        Never substitutes HTTP `Date` or local wall-clock time as `quote_ts_ms`.
        """
        snap = await self.fetch_quote_detail(symbol)
        return snap.bid, snap.ask, snap.mark, snap.ts_ms, snap.quote_ts_ms

    @property
    def balance_codes(self) -> tuple[str, ...]:
        return ("USDT",)

    def free_balance(self, bal: dict[str, Any]) -> float | None:
        raw_free: object = bal.get("free")
        free_map = cast(dict[str, object], raw_free) if isinstance(raw_free, dict) else {}
        for code in self.balance_codes:
            entry: object = bal.get(code)
            raw: object = (
                cast(dict[str, object], entry).get("free") if isinstance(entry, dict) else None
            )
            if raw is None:
                raw = free_map.get(code)
            if raw is None:
                continue
            if isinstance(raw, bool) or not isinstance(raw, (int, float, str)):
                return None
            try:
                amount = float(raw)
            except (TypeError, ValueError, OverflowError):
                return None
            return amount if math.isfinite(amount) else None
        return None

    async def fetch_free_balance_usdt(self) -> float:
        return self.free_balance(await self._ex.fetch_balance()) or 0.0

    async def create_entry_order(
        self,
        *,
        symbol: str,
        side: Literal["buy", "sell"],
        order_type: Literal["limit", "market"],
        amount: float,
        price: float | None,
        sl_price: float,
        tp_price: float,
        client_order_id: str,
        post_only: bool,
    ) -> dict[str, Any]:
        fmt_amt = self.format_amount(symbol, amount)
        fmt_price = self.format_price(symbol, price) if price is not None else None
        sl_dir: Literal["LONG", "SHORT"] = "LONG" if side == "buy" else "SHORT"
        fmt_sl = self.format_sl_price(symbol, sl_price, direction=sl_dir)
        fmt_tp = self.format_price(symbol, tp_price)

        if not math.isfinite(fmt_amt) or fmt_amt <= 0.0:
            raise ValueError(f"Rounded amount <= 0 for {symbol}: {fmt_amt}")
        prices = (fmt_sl, fmt_tp) if fmt_price is None else (fmt_sl, fmt_price, fmt_tp)
        if not all(math.isfinite(value) and value > 0.0 for value in prices):
            raise ValueError(f"Invalid rounded price for {symbol}")
        if fmt_price is not None:
            if side == "buy" and not (fmt_sl < fmt_price < fmt_tp):
                raise ValueError(
                    f"Bad rounded LONG {symbol}: sl={fmt_sl} entry={fmt_price} tp={fmt_tp}"
                )
            if side == "sell" and not (fmt_tp < fmt_price < fmt_sl):
                raise ValueError(
                    f"Bad rounded SHORT {symbol}: tp={fmt_tp} entry={fmt_price} sl={fmt_sl}"
                )
        else:
            if side == "buy" and not (fmt_sl < fmt_tp):
                raise ValueError(f"Bad rounded LONG SL/TP {symbol}: sl={fmt_sl} tp={fmt_tp}")
            if side == "sell" and not (fmt_tp < fmt_sl):
                raise ValueError(f"Bad rounded SHORT SL/TP {symbol}: tp={fmt_tp} sl={fmt_sl}")

        params: dict[str, Any] = {
            "clientOrderId": client_order_id,
            "hedged": self.hedged,
            "stopLoss": {
                "triggerPrice": fmt_sl,
                "type": "STOP_MARKET",
                "workingType": "MARK_PRICE",
            },
            "takeProfit": {
                "triggerPrice": fmt_tp,
                "type": "TAKE_PROFIT_MARKET",
                "workingType": "MARK_PRICE",
            },
        }
        if post_only and order_type == "limit":
            params["postOnly"] = True

        return await self._ex.create_order(symbol, order_type, side, fmt_amt, fmt_price, params)

    def _close_params(self, side: Literal["buy", "sell"]) -> dict[str, Any]:
        if self.hedged:
            return {"hedged": True, "positionSide": "LONG" if side == "sell" else "SHORT"}
        return {"hedged": False, "positionSide": "BOTH", "reduceOnly": True}

    async def place_protection_order(
        self,
        *,
        symbol: str,
        close_side: Literal["buy", "sell"],
        kind: Literal["STOP_MARKET", "TAKE_PROFIT_MARKET"],
        amount: float,
        trigger_price: float,
        client_order_id: str,
    ) -> dict[str, Any]:
        fmt_amt = self.format_amount(symbol, amount)
        if kind == "STOP_MARKET":
            sl_dir: Literal["LONG", "SHORT"] = "LONG" if close_side == "sell" else "SHORT"
            fmt_trig = self.format_sl_price(symbol, trigger_price, direction=sl_dir)
        else:
            fmt_trig = self.format_price(symbol, trigger_price)
        key = "stopLossPrice" if kind == "STOP_MARKET" else "takeProfitPrice"
        LOGGER.info("Submitting %s on %s for local attempt %s", kind, symbol, client_order_id)
        # Conditional orders are linked by exchange IDs only. Never send a client ID.
        params: dict[str, Any] = {
            **self._close_params(close_side),
            "workingType": "MARK_PRICE",
            key: fmt_trig,
        }
        return await self._ex.create_order(symbol, "market", close_side, fmt_amt, None, params)

    async def emergency_close_position(
        self,
        *,
        symbol: str,
        close_side: Literal["buy", "sell"],
        amount: float,
        client_order_id: str,
    ) -> dict[str, Any]:
        fmt_amt = self.format_amount(symbol, amount)
        params: dict[str, Any] = {
            **self._close_params(close_side),
            "clientOrderId": client_order_id,
        }
        return await self._ex.create_order(symbol, "market", close_side, fmt_amt, None, params)

    async def fetch_order(self, order_id: str, symbol: str) -> dict[str, Any]:
        return await self._ex.fetch_order(order_id, symbol)

    async def fetch_order_by_client_id(self, coid: str, symbol: str) -> dict[str, Any]:
        return await self._ex.fetch_order("", symbol, params={"clientOrderId": coid})

    async def cancel_order(self, order_id: str, symbol: str) -> dict[str, Any]:
        return await self._ex.cancel_order(order_id, symbol)

    async def fetch_open_orders(self, symbol: str | None = None) -> list[dict[str, Any]]:
        return await self._ex.fetch_open_orders(symbol)

    async def fetch_positions(self, symbols: list[str] | None = None) -> list[dict[str, Any]]:
        return await self._ex.fetch_positions(symbols)

    async def fetch_my_trades(
        self,
        symbol: str,
        *,
        since: int | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        if not symbol:
            raise ValueError("BingX fetch_my_trades requires a non-empty symbol")
        # Linear allFillOrders accepts startTs/endTs, but has no offset or ID cursor.
        # Split saturated windows before handing any fills to the durable cursor.
        now = int(self._ex.milliseconds())
        start = since if since is not None else now - 30 * 86_400_000
        hi_bound = max(start, now + 5_000)
        result: list[dict[str, Any]] = []
        windows = [(start, hi_bound)]
        while windows:
            lo, hi = windows.pop()
            if hi - lo > 7 * 86_400_000 - 2:
                windows.extend(reversed(split_fill_window(lo, hi)))
                continue
            # Pad boundaries by one millisecond to tolerate exclusive endpoints.
            # Do not pass CCXT's client-side limit, which can silently drop same-ms fills.
            rows = await self._ex.fetch_my_trades(
                symbol, since=max(lo - 1, 0), params={"until": hi + 1}
            )
            if any(not row.get("timestamp") for row in rows):
                raise ValueError(f"Missing fill timestamp on {symbol}")
            bucket = [row for row in rows if lo <= int(row["timestamp"]) <= hi]
            if len(rows) >= limit:
                windows.extend(reversed(split_fill_window(lo, hi)))
                continue
            result.extend(bucket)
        return result

    async def watch_orders(self) -> list[dict[str, Any]]:
        return await self._ex.watch_orders()

    async def watch_positions(self) -> list[dict[str, Any]]:
        return await self._ex.watch_positions()

    async def watch_balance(self) -> dict[str, Any]:
        return await self._ex.watch_balance()

    async def close(self) -> None:
        await self._ex.close()
