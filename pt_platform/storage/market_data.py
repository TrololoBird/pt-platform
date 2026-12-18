"""Unified OHLCV + OI + force_orders loader shared by SignalEngine, Web API, and PNG renderer."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, Protocol

import numpy as np

from pt_platform.core.types import TF_MS
from pt_platform.indicators.common import OHLCVArrays


class _SQLiteReader(Protocol):
    def fetchall(self, sql: str, params: Sequence[Any] = ()) -> list[Any]: ...


@dataclass(frozen=True, slots=True)
class MarketSeriesData:
    """Consistent OHLCV, fresh OI alignment flag, and force_orders for one `(symbol, tf)`."""

    ohlcv: OHLCVArrays
    force_orders: list[tuple[int, float]]
    oi_available: bool


def load_market_series(
    reader: _SQLiteReader,
    symbol: str,
    tf: str,
    *,
    limit: int = 260,
    min_bars: int = 1,
    include_oi: bool = True,
    include_force_orders: bool = True,
) -> MarketSeriesData | None:
    """Load up to *limit* closed candles + freshness-bounded OI + force_orders consistently."""
    rows = reader.fetchall(
        """
        SELECT open_ts, open, high, low, close, volume, quote_volume, taker_buy_quote_volume
        FROM candles
        WHERE symbol = ? AND tf = ?
        ORDER BY open_ts DESC
        LIMIT ?;
        """,
        (symbol, tf, limit),
    )
    if len(rows) < min_bars:
        return None
    rows.reverse()

    open_ts = np.array([int(r["open_ts"]) for r in rows], dtype=np.int64)
    open_p = np.array([float(r["open"]) for r in rows], dtype=np.float64)
    high = np.array([float(r["high"]) for r in rows], dtype=np.float64)
    low = np.array([float(r["low"]) for r in rows], dtype=np.float64)
    close = np.array([float(r["close"]) for r in rows], dtype=np.float64)
    volume = np.array([float(r["volume"]) for r in rows], dtype=np.float64)
    q_vol = np.array([float(r["quote_volume"]) for r in rows], dtype=np.float64)
    tb_qv = np.array([float(r["taker_buy_quote_volume"]) for r in rows], dtype=np.float64)

    min_ts = int(open_ts[0])
    tf_ms = TF_MS.get(tf, 3_600_000)  # type: ignore[arg-type]
    max_oi_age_ms = max(tf_ms * 3, 1_800_000)

    oi_arr: np.ndarray | None = None
    oi_available = False
    if include_oi:
        oi_rows = reader.fetchall(
            """
            SELECT ts_ms, open_interest
            FROM market_context
            WHERE symbol = ? AND ts_ms >= ? AND open_interest IS NOT NULL AND open_interest > 0
            ORDER BY ts_ms ASC;
            """,
            (symbol, max(0, min_ts - max_oi_age_ms)),
        )
        if oi_rows:
            oi_ts = np.array([int(r["ts_ms"]) for r in oi_rows], dtype=np.int64)
            oi_vals = np.array([float(r["open_interest"]) for r in oi_rows], dtype=np.float64)
            bar_close_ts = open_ts + tf_ms
            idx = np.searchsorted(oi_ts, bar_close_ts, side="right") - 1
            safe_idx = np.maximum(idx, 0)
            age_ms = bar_close_ts - oi_ts[safe_idx]
            fresh_mask = (idx >= 0) & (age_ms <= max_oi_age_ms)
            mapped = np.where(fresh_mask, oi_vals[safe_idx], 0.0)
            if bool(np.any(mapped > 0.0)):
                oi_arr = mapped
                oi_available = bool(mapped[-1] > 0.0)

    force_orders: list[tuple[int, float]] = []
    if include_force_orders:
        fo_rows = reader.fetchall(
            """
            SELECT ts_ms, quote_qty
            FROM force_orders
            WHERE symbol = ? AND ts_ms >= ?
            ORDER BY ts_ms ASC;
            """,
            (symbol, min_ts),
        )
        force_orders = [(int(r["ts_ms"]), float(r["quote_qty"])) for r in fo_rows]

    ohlcv = OHLCVArrays(
        open_ts=open_ts,
        open=open_p,
        high=high,
        low=low,
        close=close,
        volume=volume,
        quote_volume=q_vol,
        taker_buy_quote_volume=tb_qv,
        open_interest=oi_arr,
    )
    return MarketSeriesData(ohlcv=ohlcv, force_orders=force_orders, oi_available=oi_available)
