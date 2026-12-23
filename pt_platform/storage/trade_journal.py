"""Executor-owned evidence for FIFO journal entries and sampled mark excursions."""

import math
import sqlite3

from pt_platform.core.types import TradePlan
from pt_platform.storage.db import DBWriter
from pt_platform.storage.outcome_context import plan_metadata

JOURNAL_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS entry_journal (
    account_id TEXT NOT NULL,
    mode TEXT NOT NULL,
    plan_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    tf TEXT NOT NULL,
    setup_type TEXT,
    entry_origin TEXT,
    target_source TEXT,
    policy_version TEXT,
    PRIMARY KEY (account_id, mode, plan_id)
);

CREATE TABLE IF NOT EXISTS position_marks (
    account_id TEXT NOT NULL,
    mode TEXT NOT NULL,
    symbol TEXT NOT NULL,
    position_side TEXT NOT NULL,
    side TEXT NOT NULL,
    observed_at_ms INTEGER NOT NULL,
    mark_price REAL NOT NULL,
    PRIMARY KEY (account_id, mode, symbol, position_side, side, observed_at_ms, mark_price)
) WITHOUT ROWID;
"""


def record_entry_plan(writer: DBWriter, plan: TradePlan, *, account_id: str, mode: str) -> None:
    """Freeze the original entry context before submitting an order."""
    meta = plan_metadata(plan.meta_json)
    keys = ("setup_type", "entry_origin", "target_source", "policy_version")
    values = [meta.get(key) for key in keys]
    if any(value is not None and not isinstance(value, str) for value in values):
        raise ValueError("Entry journal metadata must contain text or null")
    writer.execute(
        """INSERT INTO entry_journal
           (account_id,mode,plan_id,symbol,tf,setup_type,entry_origin,target_source,policy_version)
           VALUES (?,?,?,?,?,?,?,?,?) ON CONFLICT(account_id,mode,plan_id) DO NOTHING""",
        (account_id, mode, plan.plan_id, plan.symbol, plan.tf, *values),
    )


def record_position_mark(
    conn: sqlite3.Connection,
    account_id: str,
    mode: str,
    symbol: str,
    position_side: str,
    side: str,
    observed_at_ms: int,
    mark_price: float | None,
) -> None:
    """Only store fresh observations, never a previous mark carried by an upsert."""
    if mark_price is None or not math.isfinite(mark_price) or mark_price <= 0:
        return
    conn.execute(
        """INSERT INTO position_marks
           (account_id,mode,symbol,position_side,side,observed_at_ms,mark_price)
           VALUES (?,?,?,?,?,?,?) ON CONFLICT DO NOTHING""",
        (account_id, mode, symbol, position_side, side, observed_at_ms, mark_price),
    )


def enrich_closed_trade(conn: sqlite3.Connection, rowid: int) -> None:
    """Signed, unleveraged percentage excursions bounded by the lot's actual fill times.

    A nonzero count means sampled coverage only. No observations means NULL extrema.
    Include entry and exit executions as known endpoints when there are samples.
    """
    conn.execute(
        """UPDATE trades_pnl AS t SET
           (tf,setup_type,entry_origin,target_source,policy_version) = (
              SELECT tf,setup_type,entry_origin,target_source,policy_version
              FROM entry_journal j
              WHERE j.account_id=t.account_id AND j.mode=t.mode AND j.symbol=t.symbol
                AND j.plan_id=t.plan_id
           ),
           (mfe_pct,mae_pct,excursion_samples) = (
              SELECT 100.0 * CASE t.side
                       WHEN 'LONG' THEN max(0, max(m.mark_price)-t.entry_price,
                                               t.exit_price-t.entry_price)
                       ELSE max(0, t.entry_price-min(m.mark_price), t.entry_price-t.exit_price)
                     END / NULLIF(t.entry_price, 0),
                     100.0 * CASE t.side
                       WHEN 'LONG' THEN min(0, min(m.mark_price)-t.entry_price,
                                               t.exit_price-t.entry_price)
                       ELSE min(0, t.entry_price-max(m.mark_price), t.entry_price-t.exit_price)
                     END / NULLIF(t.entry_price, 0),
                     count(*)
              FROM position_marks m
              WHERE m.account_id=t.account_id AND m.mode=t.mode AND m.symbol=t.symbol
                AND m.position_side=t.position_side AND m.side=t.side
                AND m.observed_at_ms BETWEEN t.opened_at_ms AND t.closed_at_ms
           ) WHERE t.rowid=?""",
        (rowid,),
    )
