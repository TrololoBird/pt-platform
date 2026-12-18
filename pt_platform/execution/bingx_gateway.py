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
        except Exception as exc:
            LOGGER.warning("Position mode sync fallback to config (%s): %s", desired_hedged, exc)
            self.hedged = desired_hedged
        return self.hedged

    def market(self, symbol: str) -> dict[str, Any]:
        return dict(self._ex.market(symbol))

    def format_price(self, symbol: str, price: float) -> float:
        return float(self._ex.price_to_precision(symbol, price))

    def format_amount(self, symbol: str, amount: float) -> float:
        return float(self._ex.amount_to_precision(symbol, amount))

    async def fetch_quote(self, symbol: str) -> tuple[float, float, float]:
        t = await self._ex.fetch_ticker(symbol)
        bid = float(t.get("bid") or t.get("last") or 0.0)
        ask = float(t.get("ask") or t.get("last") or 0.0)
        mark = float((t.get("info") or {}).get("markPrice") or t.get("last") or 0.0)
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

    async def cancel_order(self, order_id: str, symbol: str) -> dict[str, Any]:
        return await self._ex.cancel_order(order_id, symbol)

    async def fetch_open_orders(self, symbol: str | None = None) -> list[dict[str, Any]]:
        return await self._ex.fetch_open_orders(symbol)

    async def fetch_positions(self, symbols: list[str] | None = None) -> list[dict[str, Any]]:
        return await self._ex.fetch_positions(symbols)

    async def fetch_my_trades(
        self, symbol: str | None = None, limit: int = 50
    ) -> list[dict[str, Any]]:
        return await self._ex.fetch_my_trades(symbol, limit=limit)

    async def watch_orders(self) -> list[dict[str, Any]]:
        return await self._ex.watch_orders()

    async def watch_positions(self) -> list[dict[str, Any]]:
        return await self._ex.watch_positions()

    async def watch_balance(self) -> dict[str, Any]:
        return await self._ex.watch_balance()

    async def close(self) -> None:
        await self._ex.close()
