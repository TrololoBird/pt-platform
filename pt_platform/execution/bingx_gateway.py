"""Thin ccxt.pro.bingx gateway (<=250 lines) for VST sandbox & swap execution."""

from __future__ import annotations

import logging
from enum import StrEnum
from typing import Any, Literal

import ccxt
import ccxt.pro as ccxtpro

from pt_platform.config import ExecutionConfig

LOGGER = logging.getLogger("pt_platform.execution.bingx_gateway")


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
    if isinstance(exc, (ccxt.InvalidOrder, ccxt.InsufficientFunds, ccxt.BadRequest)):
        return GatewayErrorKind.REJECT
    if isinstance(exc, (ccxt.NetworkError, ccxt.RequestTimeout, ccxt.ExchangeNotAvailable)):
        return GatewayErrorKind.IN_FLIGHT
    return GatewayErrorKind.IN_FLIGHT


class BingXGateway:
    """Single-per-process ccxt.pro.bingx swap gateway with strict VST host guard."""

    def __init__(self, cfg: ExecutionConfig) -> None:
        self._cfg = cfg
        self.hedged: bool = cfg.hedged
        self.position_mode_synced: bool = False
        self.mode_label: str = "VST" if cfg.vst_sandbox else "LIVE"
        ex_cfg: dict[str, Any] = {
            "apiKey": cfg.api_key,
            "secret": cfg.api_secret,
            "enableRateLimit": True,
            "options": {
                "defaultType": "swap",
                "listenKeyRefreshRate": cfg.listen_key_refresh_ms,
            },
        }
        self._ex: Any = ccxtpro.bingx(ex_cfg)  # type: ignore[arg-type]
        self._ex.newUpdates = True
        self._ex.streaming.update(
            {
                "keepAlive": cfg.ws_keep_alive_ms,
                "maxPingPongMisses": 2,
            }
        )
        if cfg.vst_sandbox:
            self._ex.set_sandbox_mode(True)
            api_urls = self._ex.urls.get("api") or {}
            swap_url = str(api_urls.get("swap", ""))
            ws_url = str((api_urls.get("ws") or {}).get("linear", ""))
            assert "vst" in swap_url.lower(), f"Expected BingX VST REST URL, got: {swap_url}"
            assert "vst" in ws_url.lower(), f"Expected BingX VST WS URL, got: {ws_url}"
            LOGGER.info("BingXGateway initialized in VST sandbox mode (%s)", swap_url)
        else:
            LOGGER.warning("BingXGateway initialized in LIVE mode")

    async def start(self) -> None:
        await self._ex.load_markets()
        if self._cfg.api_key and self._cfg.api_secret:
            await self.sync_position_mode(self._cfg.hedged)

    async def sync_position_mode(self, desired_hedged: bool) -> bool:
        try:
            mode_info = await self._ex.fetch_position_mode()
            current = bool(mode_info.get("hedged", False))
            if current != desired_hedged:
                await self._ex.set_position_mode(desired_hedged)
                current = desired_hedged
            self.hedged = current
            self.position_mode_synced = True
            return self.hedged
        except Exception as exc:
            self.position_mode_synced = False
            LOGGER.error("Position mode sync failed (entries blocked): %s", exc)
            raise

    def market(self, symbol: str) -> dict[str, Any]:
        return dict(self._ex.market(symbol))

    def market_rules(self, symbol: str) -> tuple[float, float, float, float]:
        """Return `(min_qty, step_size, tick_size, min_notional)` from BingX market metadata."""
        m = self.market(symbol)
        precision = m.get("precision") or {}
        limits = m.get("limits") or {}
        amt_lim = limits.get("amount") or {}
        cost_lim = limits.get("cost") or {}
        min_qty = float(amt_lim.get("min") or 0.0)
        step_size = float(precision.get("amount") or 0.0)
        tick_size = float(precision.get("price") or 0.0)
        min_notional = float(cost_lim.get("min") or 0.0)
        return min_qty, step_size, tick_size, min_notional

    def format_price(self, symbol: str, price: float) -> float:
        return float(self._ex.price_to_precision(symbol, price))

    def format_amount(self, symbol: str, amount: float) -> float:
        return float(self._ex.amount_to_precision(symbol, amount))

    async def fetch_quote(self, symbol: str) -> tuple[float, float, float]:
        """Fetch live BingX bid/ask/mark without substituting last price on missing fields."""
        t = await self._ex.fetch_ticker(symbol)
        info = t.get("info") or {}
        bid = float(t.get("bid") or 0.0)
        ask = float(t.get("ask") or 0.0)
        mark = float(info.get("markPrice") or t.get("markPrice") or 0.0)
        return bid, ask, mark

    async def fetch_free_balance_usdt(self) -> float:
        bal = await self._ex.fetch_balance()
        for code in ("VST", "USDT"):
            entry = bal.get(code)
            if isinstance(entry, dict) and entry.get("free") is not None:
                return float(entry["free"])
        free_map = bal.get("free") or {}
        return float(free_map.get("VST") or free_map.get("USDT") or 0.0)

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
        fmt_sl = self.format_price(symbol, sl_price)
        fmt_tp = self.format_price(symbol, tp_price)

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
        fmt_trig = self.format_price(symbol, trigger_price)
        key = "stopLossPrice" if kind == "STOP_MARKET" else "takeProfitPrice"
        params: dict[str, Any] = {
            "clientOrderId": client_order_id,
            "hedged": self.hedged,
            "reduceOnly": True,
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
            "clientOrderId": client_order_id,
            "hedged": self.hedged,
            "reduceOnly": True,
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
        return await self._ex.fetch_my_trades(symbol, since=since, limit=limit)

    async def watch_orders(self) -> list[dict[str, Any]]:
        return await self._ex.watch_orders()

    async def watch_positions(self) -> list[dict[str, Any]]:
        return await self._ex.watch_positions()

    async def watch_balance(self) -> dict[str, Any]:
        return await self._ex.watch_balance()

    async def close(self) -> None:
        await self._ex.close()
