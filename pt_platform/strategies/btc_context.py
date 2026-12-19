"""Closed BTC context for decision records and the terminal. Never a plan trigger."""

from typing import Any

import numpy as np

from pt_platform.core.types import TF_MS, Timeframe
from pt_platform.indicators.common import rsi_wilder
from pt_platform.indicators.divergences import rsi_trendline_last
from pt_platform.storage.db import DBWriter, ReadOnlyPool
from pt_platform.storage.market_store import CANONICAL_CALC_WINDOW


def btc_context(
    db: DBWriter | ReadOnlyPool, close_ms: int,
    cache: dict[str, dict[str, Any]] | None = None,
) -> dict[str, dict[str, Any]]:
    result: dict[str, dict[str, Any]] = {}
    frames: tuple[Timeframe, ...] = ("4h", "1d")
    for tf in frames:
        step = TF_MS[tf]
        end = ((close_ms + 1) // step) * step - 1
        if cache and cache.get(tf, {}).get("close_ms") == end:
            result[tf] = cache[tf]
            continue
        rows = db.fetchall(
            """SELECT close_ts, close FROM candles
               WHERE symbol='BTC/USDT:USDT' AND tf=? AND open_ts<=?
               ORDER BY open_ts DESC LIMIT ?""",
            (tf, end + 1 - step, CANONICAL_CALC_WINDOW),
        )
        if len(rows) < 15 or rows[0]["close_ts"] != end:
            continue
        close = np.array([r["close"] for r in reversed(rows)], dtype=np.float64)
        rsi = rsi_wilder(close, 14)
        result[tf] = dict(close_ms=end, rsi=round(float(rsi[-1]), 2),
                          trend=rsi_trendline_last(rsi, close, tf).event)
    return result
