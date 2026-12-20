"""Immutable publication context for forward signal statistics."""

import sqlite3
from statistics import median

from pt_platform.core.json_codec import loads


def engine_cohort(strategy: str, version: object) -> str:
    if strategy == "profile_strategy" and version == "profile-2026":
        return "profile_2026"
    return "legacy"


def liquidity_class(conn: sqlite3.Connection, symbol: str, created: int) -> str:
    if symbol.partition("/")[0] in {"BTC", "ETH", "SOL", "BNB"}:
        return "major"
    day = 86_400_000
    rows = conn.execute(
        """SELECT quote_volume FROM candles
           WHERE symbol=? AND tf='1d' AND open_ts BETWEEN ? AND ? ORDER BY open_ts DESC""",
        (symbol, created // day * day - 14 * day, created - day),
    )
    volumes = [float(row[0]) for row in rows]
    if len(volumes) < 7:
        return "unknown"
    volume = median(volumes)
    return "100M+" if volume >= 100_000_000 else "25-100M" if volume >= 25_000_000 else "<25M"


def backfill_outcomes(conn: sqlite3.Connection) -> None:
    """Infer the entry bar from persisted timestamps, independent of candle retention."""
    updates = []
    for pid, strategy, meta, symbol, created in conn.execute(
        """SELECT plan_id, p.strategy, p.meta_json, p.symbol, p.created_at_ms
           FROM trade_plans p JOIN signal_outcomes USING(plan_id)"""
    ):
        updates.append(
            (
                engine_cohort(strategy, loads(meta).get("policy_version")),
                liquidity_class(conn, symbol, created),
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
