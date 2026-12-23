"""Immutable publication context for forward signal statistics."""

import math
import sqlite3
from typing import Any

from pt_platform.core.json_codec import loads
from pt_platform.core.types import TF_MS, is_timeframe


def plan_metadata(raw: str) -> dict[str, Any]:
    context = loads(raw)
    if not isinstance(context, dict):
        raise TypeError("Plan metadata must be a JSON object")
    return context


def engine_cohort(strategy: str, version: object) -> str:
    if strategy == "profile_strategy" and version == "profile-2026":
        return "profile_2026"
    return "legacy"


def liquidity_class(symbol: str, volume: object) -> str:
    if isinstance(volume, bool) or not isinstance(volume, int | float):
        return "unknown"
    if volume <= 0 or (isinstance(volume, float) and not math.isfinite(volume)):
        return "unknown"
    if symbol.partition("/")[0] in {"BTC", "ETH", "SOL", "BNB"}:
        return "major"
    return "100M+" if volume >= 100_000_000 else "25-100M" if volume >= 25_000_000 else "<25M"


def backfill_outcomes(conn: sqlite3.Connection) -> None:
    """Infer the entry bar from persisted timestamps, independent of candle retention."""
    updates = []
    for pid, strategy, meta, symbol in conn.execute(
        """SELECT plan_id, p.strategy, p.meta_json, p.symbol
           FROM trade_plans p JOIN signal_outcomes USING(plan_id)"""
    ):
        context = plan_metadata(meta)
        updates.append(
            (
                engine_cohort(strategy, context.get("policy_version")),
                liquidity_class(symbol, context.get("volume_24h_usdt", 0)),
                pid,
            )
        )
    conn.executemany(
        """UPDATE signal_outcomes SET engine_cohort=?, liquidity_class=?,
           resolution_tf=CASE WHEN filled_at_ms-filled_bar_ts=299999 THEN '5m'
                              WHEN filled_bar_ts IS NOT NULL THEN tf END
           WHERE plan_id=?""",
        updates,
    )


PRICE_RISK_FORMULA = "price_risk_v2"
LEGACY_EXCURSION_FORMULA = "legacy_fee_denom"
_FIVE = TF_MS["5m"]
type ExcursionBar = tuple[int, float, float, float]


def price_excursions(
    entry: float, sl: float, direction: str, confirmed: float, adverse: float,
) -> tuple[float, float] | None:
    """Gross price-risk units, never fee-adjusted or absolute-epsilon clamped."""
    risk = abs(entry - sl)
    if (
        risk <= 0
        or direction not in ("LONG", "SHORT")
        or not all(math.isfinite(v) for v in (entry, sl, confirmed, adverse, risk))
    ):
        return None
    sign = 1 if direction == "LONG" else -1
    mfe = max(0.0, sign * (confirmed - entry) / risk)
    mae = max(0.0, sign * (entry - adverse) / risk)
    return (mfe, mae) if math.isfinite(mfe) and math.isfinite(mae) else None


def _retained_excursion_bars(
    conn: sqlite3.Connection, symbol: str, tf: str, start: int, end: int,
) -> dict[int, ExcursionBar]:
    return {
        int(ts): (int(close_ts), float(low), float(high), float(close))
        for ts, close_ts, low, high, close in conn.execute(
            """SELECT open_ts,close_ts,low,high,close FROM candles
               WHERE symbol=? AND tf=? AND open_ts>=? AND open_ts<=? AND close_ts<=?
               ORDER BY open_ts""",
            (symbol, tf, start, end, end),
        )
    }


def _reconstruct_excursions(
    conn: sqlite3.Connection, *, symbol: str, tf: str, direction: str,
    entry: float, sl: float, start: int, fill: int, end: int, resolution: str | None,
) -> tuple[float, float] | None:
    """Recreate the exact entry bar and a contiguous, nonoverlapping native/fine path."""
    if not is_timeframe(tf) or end < fill or fill < start or start % _FIVE:
        return None
    fill_width = fill - start + 1
    if fill_width not in (_FIVE, TF_MS[tf]):
        return None
    native_allowed = resolution == tf and tf != "5m"
    if fill_width != _FIVE and not native_allowed:
        return None
    fine = _retained_excursion_bars(conn, symbol, "5m", start, end)
    native = _retained_excursion_bars(conn, symbol, tf, start, end) if native_allowed else {}
    fine_start = min(fine, default=end + 1)
    cursor = start
    mfe = mae = 0.0
    while cursor <= end:
        filling = cursor == start
        if filling:
            width = fill_width
        elif native_allowed and cursor + TF_MS[tf] <= fine_start:
            width = TF_MS[tf]
        else:
            width = _FIVE
        bar = (fine if width == _FIVE else native).get(cursor)
        if bar is None or cursor % width or bar[0] != cursor + width - 1:
            return None
        close_ts, low, high, close = bar
        if not (low <= close <= high) or (filling and not low <= entry <= high):
            return None
        favorable, adverse = (high, low) if direction == "LONG" else (low, high)
        result = price_excursions(entry, sl, direction, close if filling else favorable, adverse)
        if result is None:
            return None
        mfe, mae = max(mfe, result[0]), max(mae, result[1])
        cursor = close_ts + 1
    return (mfe, mae) if cursor == end + 1 else None


def backfill_excursions(conn: sqlite3.Connection) -> None:
    """Only the collector migration writes statistics; incomplete legacy values stay tagged."""
    conn.execute(
        """UPDATE signal_outcomes SET excursion_formula=?
           WHERE status IN ('ACTIVE','HIT_TP','HIT_SL','EXPIRED_OPEN')""",
        (LEGACY_EXCURSION_FORMULA,),
    )
    updates = []
    for pid, symbol, tf, direction, entry, sl, start, fill, end, resolution in conn.execute(
        """SELECT plan_id,symbol,tf,direction,entry_price,sl_price,filled_bar_ts,filled_at_ms,
                  CASE WHEN status='ACTIVE' THEN last_checked_ts ELSE resolved_at_ms END,
                  resolution_tf
           FROM signal_outcomes WHERE excursion_formula=?
             AND filled_bar_ts IS NOT NULL AND filled_at_ms IS NOT NULL""",
        (LEGACY_EXCURSION_FORMULA,),
    ):
        if end is None:
            continue
        rebuilt = _reconstruct_excursions(
            conn, symbol=symbol, tf=tf, direction=direction, entry=entry, sl=sl,
            start=start, fill=fill, end=end, resolution=resolution,
        )
        if rebuilt is not None:
            updates.append((*rebuilt, PRICE_RISK_FORMULA, pid))
    conn.executemany(
        "UPDATE signal_outcomes SET mfe_r=?,mae_r=?,excursion_formula=? WHERE plan_id=?",
        updates,
    )
