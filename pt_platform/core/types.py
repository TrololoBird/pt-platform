"""Strict domain data contracts shared across collector, execution, and delivery."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import Any, Literal, NotRequired, TypedDict, TypeIs
from zoneinfo import ZoneInfo

import numpy as np
from numpy.typing import NDArray

FloatArr = NDArray[np.float64]
IntArr = NDArray[np.int64]
BoolArr = NDArray[np.bool_]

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

def is_timeframe(value: object) -> TypeIs[Timeframe]:
    """Validate external timeframe values before using the Literal contract."""
    return isinstance(value, str) and value in TF_MS


COLLECTOR_TFS: tuple[Timeframe, ...] = ("5m", "15m", "30m", "1h", "4h", "1d")

Direction = Literal["LONG", "SHORT"]
EntryMode = Literal["LIMIT", "MARKET", "POST_ONLY"]
OrderOwner = Literal["BOT", "EXTERNAL"]
OrderRole = Literal["ENTRY", "SL", "TP", "TP1", "EMERGENCY"]
ExecMode = Literal["LIVE"]
MarketKind = Literal["futures", "spot"]
GridWeightingMode = Literal["equal_risk", "notional_asymmetric"]
CmeSessionMode = Literal["5-day", "7-day"]
DEFAULT_MCAP_SYMBOL_MAP: dict[str, str] = {"HYPE": "HYPEH", "LIT": "LITL"}
DecisionVerdict = Literal[
    "PLAN_FORMED",
    "WATCH",
    "REJECTED",
    "CONFLICT",
    "NO_SETUP",
    "NO_STRATEGY_TF",
]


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
    """Binance USD-M perpetual contract specification and BingX LIVE mapping."""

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
    tradable_on_bingx_live: bool = False
    bingx_checked_ms: int = 0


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
    """Latest ticker and mark-price snapshot with independent channel timestamps."""

    symbol: str
    ts_ms: int
    last_price: float
    mark_price: float
    index_price: float
    funding_rate: float
    next_funding_ts: int
    volume_24h_usdt: float
    price_change_pct_24h: float
    ts_ticker_ms: int = 0
    ts_mark_ms: int = 0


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
class MarketSnapshot:
    """Unified OHLCV + per-bar OI validity mask + force_orders snapshot.

    Shared by strategies, web chart, scanners, and PNG renderer so every consumer
    computes indicators on identical closed-bar inputs.
    """

    symbol: str
    tf: Timeframe
    open_ts: IntArr
    close_ts: IntArr
    open: FloatArr
    high: FloatArr
    low: FloatArr
    close: FloatArr
    volume: FloatArr
    quote_volume: FloatArr
    taker_buy_quote_volume: FloatArr
    oi_value: FloatArr
    oi_ts_ms: IntArr
    oi_valid: BoolArr
    force_orders: list[ForceOrderEvent] = field(default_factory=list[ForceOrderEvent])
    closed_through_ms: int = 0
    version: int = 0
    oi_prev_value: FloatArr | None = None
    oi_prev_ts_ms: IntArr | None = None
    oi_prev_valid: BoolArr | None = None

    @property
    def n_bars(self) -> int:
        return int(self.close.shape[0])

    @property
    def oi_available(self) -> bool:
        return bool(self.oi_valid.size > 0 and self.oi_valid[-1])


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
    meta_json: str = "{}"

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
    account_id: str = "default"
    mode: ExecMode = "LIVE"
    protection_pending: bool = False
    event_ts_ms: int = 0


@dataclass(frozen=True, slots=True)
class PositionState:
    """Snapshot of a position persisted in execution.db."""

    symbol: str
    position_side: str
    side: Direction
    amount: float
    entry_price: float
    mark_price: float | None
    unrealized_pnl: float
    leverage: float
    sl_price: float | None
    tp_price: float | None
    origin: Literal["INTERNAL", "EXTERNAL", "UNKNOWN"]
    opened_at_ms: int
    updated_at_ms: int
    account_id: str = "default"
    mode: ExecMode = "LIVE"
    event_ts_ms: int = 0


@dataclass(frozen=True, slots=True)
class SpotInstrument:
    """Binance Spot USDT instrument mapped to its corresponding USD-M futures symbol."""

    symbol: str
    exchange_id: str
    base: str
    quote: str
    futures_symbol: str | None
    is_active: bool
    updated_at_ms: int


@dataclass(frozen=True, slots=True)
class DecisionTraceRecord:
    """Authoritative closed-bar evaluation trace persisted by pt-collector in market.db."""

    trace_id: str
    symbol: str
    market: MarketKind
    tf: Timeframe
    bar_open_ts: int
    bar_close_ts: int
    evaluated_at_ms: int
    verdict: DecisionVerdict
    plan_id: str | None
    expires_at_ms: int
    observations_json: str
    reasons_json: str
    metrics_json: str
    calc_window: int = 500

    @staticmethod
    def make_trace_id(
        *,
        symbol: str,
        market: MarketKind,
        tf: Timeframe,
        bar_open_ts: int,
    ) -> str:
        raw = f"{market}|{symbol}|{tf}|{bar_open_ts}".encode()
        return hashlib.sha256(raw).hexdigest()[:24]


class CollectorHealthDict(TypedDict):
    """Structured runtime health payload for pt-collector."""

    symbols_total: int
    symbols_bingx: int
    ws_shards_connected: int
    ws_shards_total: int
    ws_reconnects: int
    candles_written: int
    force_orders_written: int
    force_orders_dropped: int
    oi_points_written: int
    oi_errors: int
    cpu_pct: float
    loop_lag_p95_ms: float
    loop_lag_max_ms: float
    gc_pause_max_ms: float
    last_exchange_event_ms: int
    backfill_complete: bool
    degraded: bool
    degraded_reasons: list[str]
    wal_busy: int
    wal_log: int
    wal_checkpointed: int
    runtime_errors: dict[str, int]
    channel_ages_ms: dict[str, int]
    orderbook_status: dict[str, Any]
    spot_1d_ready: bool
    spot_symbols_total: int
    tf_last_close_ms: dict[str, int]
    close_metrics: NotRequired[dict[str, int]]
    tf_batch_state: NotRequired[dict[str, dict[str, int]]]
    build_info: NotRequired[dict[str, Any]]
    worker_errors: NotRequired[int]
    dead_letter_count: NotRequired[int]
    pending_evaluations: NotRequired[int]


_CME_CT = ZoneInfo("America/Chicago")


def cme_market_schedule(
    now_ms: int,
    *,
    session_mode: CmeSessionMode = "7-day",
    weekend_cancel_before_open_hours: float = 3.0,
) -> dict[str, Any]:
    """Evaluate America/Chicago CME trading session state for 5-day vs 7-day schedules."""
    now_ct = datetime.fromtimestamp(now_ms / 1000.0, tz=UTC).astimezone(_CME_CT)
    wd = now_ct.weekday()
    hm = now_ct.hour * 60 + now_ct.minute

    if session_mode == "7-day":
        if wd == 5 and 120 <= hm < 240:
            reopen = now_ct.replace(hour=4, minute=0, second=0, microsecond=0)
            return {
                "session_mode": "7-day",
                "timezone": "America/Chicago",
                "is_closed": True,
                "break_kind": "WEEKEND_MAINT",
                "reopen_ms": int(reopen.astimezone(UTC).timestamp() * 1000),
                "cancel_weekend_orders": False,
            }
        if wd <= 4 and 960 <= hm < 962:
            reopen = now_ct.replace(hour=16, minute=2, second=0, microsecond=0)
            return {
                "session_mode": "7-day",
                "timezone": "America/Chicago",
                "is_closed": True,
                "break_kind": "DAILY_MAINT",
                "reopen_ms": int(reopen.astimezone(UTC).timestamp() * 1000),
                "cancel_weekend_orders": False,
            }
        return {
            "session_mode": "7-day",
            "timezone": "America/Chicago",
            "is_closed": False,
            "break_kind": "OPEN",
            "reopen_ms": now_ms,
            "cancel_weekend_orders": False,
        }

    is_weekend = (wd == 4 and hm >= 960) or wd == 5 or (wd == 6 and hm < 1020)
    if is_weekend:
        days_to_sun = (6 - wd) % 7
        sun_open = (now_ct + timedelta(days=days_to_sun)).replace(
            hour=17, minute=0, second=0, microsecond=0
        )
        reopen_ms = int(sun_open.astimezone(UTC).timestamp() * 1000)
        hours_to_open = max((reopen_ms - now_ms) / 3_600_000.0, 0.0)
        return {
            "session_mode": "5-day",
            "timezone": "America/Chicago",
            "is_closed": True,
            "break_kind": "WEEKEND_CLOSE",
            "reopen_ms": reopen_ms,
            "hours_to_open": round(hours_to_open, 3),
            "cancel_weekend_orders": hours_to_open <= weekend_cancel_before_open_hours,
        }
    if wd <= 3 and 960 <= hm < 1020:
        reopen = now_ct.replace(hour=17, minute=0, second=0, microsecond=0)
        return {
            "session_mode": "5-day",
            "timezone": "America/Chicago",
            "is_closed": True,
            "break_kind": "DAILY_BREAK",
            "reopen_ms": int(reopen.astimezone(UTC).timestamp() * 1000),
            "cancel_weekend_orders": False,
        }
    return {
        "session_mode": "5-day",
        "timezone": "America/Chicago",
        "is_closed": False,
        "break_kind": "OPEN",
        "reopen_ms": now_ms,
        "cancel_weekend_orders": False,
    }
