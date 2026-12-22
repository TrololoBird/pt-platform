"""Immutable publication context for forward signal statistics."""

import math
import sqlite3

from pt_platform.core.json_codec import loads


def engine_cohort(strategy: str, version: object) -> str:
    if strategy == "profile_strategy" and version == "profile-2026":
        return "profile_2026"
    return "legacy"


def liquidity_class(symbol: str, volume: float | None) -> str:
    if volume is None or not math.isfinite(volume) or volume <= 0:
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
        context = loads(meta)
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
