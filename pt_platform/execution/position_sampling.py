"""Sample open positions independently of the executor's protection loop."""

import asyncio
import logging
import sqlite3
import time
from typing import Any

import ccxt

from pt_platform.execution.bingx_gateway import BingXGateway
from pt_platform.execution.oms import OrderManagementSystem
from pt_platform.storage.db import DBWriter
from pt_platform.storage.execution_store import parse_positive_float, position_direction_and_side
from pt_platform.storage.trade_journal import record_position_mark

LOGGER = logging.getLogger(__name__)


def record_snapshot(
    writer: DBWriter,
    positions: list[dict[str, Any]],
    *,
    account_id: str,
    mode: str,
    hedged: bool,
    request_started_ms: int,
    observed_at_ms: int,
) -> None:
    """REST updateTime can refer to the last size change, so timestamp marks on receipt."""
    with writer.transaction() as conn:
        for position in positions:
            direction, ps, amount = position_direction_and_side(position, hedged=hedged)
            symbol = position.get("symbol")
            mark = parse_positive_float(position.get("markPrice"))
            if not symbol or direction is None or not amount > 0 or mark is None:
                continue
            scope = (account_id, mode, symbol, ps)
            updated = conn.execute(
                """UPDATE positions
                   SET mark_price = ?,
                       mark_updated_at_ms = ?
                   WHERE account_id=? AND mode=? AND symbol=? AND position_side=?
                     AND amount > 0 AND side=? AND event_ts_ms <= ? AND mark_updated_at_ms <= ?""",
                (mark, observed_at_ms, *scope, direction, request_started_ms, observed_at_ms),
            )
            # Never let a rejected response bypass the update guard through the journal.
            if updated.rowcount or not conn.execute(
                """SELECT 1 FROM positions
                   WHERE account_id=? AND mode=? AND symbol=? AND position_side=?""",
                scope,
            ).fetchone():
                record_position_mark(conn, *scope, direction, observed_at_ms, mark)


async def sample_open_positions(
    writer: DBWriter, gateway: BingXGateway, oms: OrderManagementSystem, stop: asyncio.Event
) -> None:
    """BingX WS updates omit markPrice. Fetch at most one account snapshot per 30 s."""
    while not stop.is_set():
        await asyncio.sleep(30)
        if stop.is_set() or oms.auth_locked or not oms.reconciled:
            continue
        try:
            active = await asyncio.to_thread(
                writer.fetchone,
                "SELECT 1 FROM positions WHERE account_id=? AND mode=? AND amount>0 LIMIT 1",
                (gateway.account_id, gateway.mode_label),
            )
            if active is None:
                continue
            request_started_ms = int(time.time() * 1000)
            positions = await gateway.fetch_positions()
            await asyncio.to_thread(
                record_snapshot,
                writer,
                positions,
                account_id=gateway.account_id,
                mode=gateway.mode_label,
                hedged=gateway.hedged,
                request_started_ms=request_started_ms,
                observed_at_ms=int(time.time() * 1000),
            )
        except (ccxt.BaseError, OSError, sqlite3.Error, ValueError, TypeError) as exc:
            LOGGER.warning("Position mark sampling failed: %s", exc)
