"""Strict domain data contracts shared across collector, execution, and delivery."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from enum import StrEnum
from typing import Literal, TypedDict

Timeframe = Literal["1m", "5m", "15m", "30m", "1h", "4h", "1d"]

TF_MS: dict[Timeframe, int] = {
    "1m": 60_000,
    "5m": 300_000,
    "15m": 900_000,
    "30m": 1_800_000,
    "1h": 3_600_000,
    "4h": 14_400_000,
    "1d": 86_400_000,
}

COLLECTOR_TFS: tuple[Timeframe, ...] = ("5m", "15m", "30m", "1h", "4h", "1d")

Direction = Literal["LONG", "SHORT"]
EntryMode = Literal["LIMIT", "MARKET", "POST_ONLY"]


class OrderStatus(StrEnum):
    """Canonical OMS order lifecycle states."""

    QUEUED = "QUEUED"
    IN_FLIGHT = "IN_FLIGHT"
    SUBMITTED = "SUBMITTED"
    WORKING = "WORKING"
    PARTIALLY_FILLED = "PARTIALLY_FILLED"
    FILLED = "FILLED"
    CANCELLED = "CANCELLED"
    EXPIRED = "EXPIRED"
    REJECTED = "REJECTED"
    CLOSED = "CLOSED"


@dataclass(frozen=True, slots=True)
class Instrument:
    """Binance USD-M perpetual contract specification and BingX mapping."""

    symbol: str
    exchange_id: str
    base: str
    quote: str
    tick_size: float
    step_size: float
    min_qty: float
    min_notional: float
    price_precision: int
    amount_precision: int
    volume_24h_usdt: float
    tradable_on_bingx: bool
    is_active: bool
    updated_at_ms: int


@dataclass(frozen=True, slots=True)
class Candle:
    """Single OHLCV bar with native taker buy quote volume."""

    symbol: str
    tf: Timeframe
    open_ts: int
    close_ts: int
    open: float
    high: float
    low: float
    close: float
    volume: float
    quote_volume: float
    taker_buy_quote_volume: float
    trades_count: int
    is_closed: bool = True


@dataclass(frozen=True, slots=True)
class TickerSnapshot:
    """Latest ticker and mark-price snapshot from !ticker@arr / !markPrice@arr."""

    symbol: str
    ts_ms: int
    last_price: float
    mark_price: float
    index_price: float
    funding_rate: float
    next_funding_ts: int
    volume_24h_usdt: float
    price_change_pct_24h: float


@dataclass(frozen=True, slots=True)
class OiFundingPoint:
    """Point-in-time Open Interest and funding rate measurement."""

    symbol: str
    ts_ms: int
    open_interest: float
    open_interest_usdt: float
    funding_rate: float
    mark_price: float
    index_price: float
    next_funding_ts: int


@dataclass(frozen=True, slots=True)
class ForceOrderEvent:
    """Forced liquidation event from Binance !forceOrder@arr."""

    symbol: str
    ts_ms: int
    side: Literal["BUY", "SELL"]
    price: float
    qty: float
    quote_qty: float
    order_status: str


@dataclass(frozen=True, slots=True)
class TradePlan:
    """Deterministic strategy output consumed idempotently by pt-executor."""

    plan_id: str
    symbol: str
    tf: Timeframe
    strategy: str
    strategy_bar_ts: int
    direction: Direction
    entry_mode: EntryMode
    entry_price: float
    sl_price: float
    tp_price: float
    created_at_ms: int
    expires_at_ms: int
    risk_scale: float
    reason: str

    @staticmethod
    def make_plan_id(
        *,
        symbol: str,
        tf: Timeframe,
        strategy: str,
        strategy_bar_ts: int,
        direction: Direction,
    ) -> str:
        """Build a deterministic 24-char hex plan_id for idempotent execution."""
        raw = f"{symbol}|{tf}|{strategy}|{strategy_bar_ts}|{direction}".encode()
        return hashlib.sha256(raw).hexdigest()[:24]


OrderOwner = Literal["BOT", "EXTERNAL"]
OrderRole = Literal["ENTRY", "SL", "TP", "EMERGENCY"]


@dataclass(frozen=True, slots=True)
class OrderState:
    """Snapshot of an OMS order persisted in execution.db."""

    client_order_id: str
    exchange_order_id: str | None
    plan_id: str | None
    symbol: str
    side: Literal["BUY", "SELL"]
    order_type: str
    status: OrderStatus
    price: float | None
    amount: float
    filled: float
    avg_price: float | None
    sl_price: float | None
    tp_price: float | None
    created_at_ms: int
    updated_at_ms: int
    raw_error: str = ""
    owner: OrderOwner = "BOT"
    role: OrderRole = "ENTRY"
    reduce_only: bool = False
    position_side: str = "BOTH"
    expires_at_ms: int | None = None


class CollectorHealthDict(TypedDict):
    """Structured runtime health payload for pt-collector."""

    symbols_total: int
    symbols_bingx: int
    ws_shards_connected: int
    ws_shards_total: int
    ws_reconnects: int
    candles_written: int
    force_orders_written: int
    oi_points_written: int
    cpu_pct: float
    loop_lag_p95_ms: float
    loop_lag_max_ms: float
    gc_pause_max_ms: float
    last_exchange_event_ms: int
    backfill_complete: bool
    degraded: bool
    wal_busy: int
    wal_log: int
    wal_checkpointed: int
    runtime_errors: dict[str, int]
