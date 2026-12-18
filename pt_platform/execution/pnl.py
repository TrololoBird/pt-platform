"""Per-symbol paginated fill sync and FIFO closed-trade PnL reconstruction."""

from __future__ import annotations

import logging
import time
from collections import deque
from dataclasses import dataclass
from typing import Any, Protocol

from pt_platform.execution.store import record_closed_trade, record_fill
from pt_platform.storage.db import DBWriter

LOGGER = logging.getLogger("pt_platform.execution.pnl")


class _FillsGateway(Protocol):
    async def fetch_my_trades(
        self,
        symbol: str,
        *,
        since: int | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]: ...


@dataclass
class _OpenLot:
    side: str  # "LONG" or "SHORT"
    qty: float
    price: float
    fee_per_unit: float
    opened_at_ms: int
    plan_id: str | None


def list_symbols_for_fill_sync(writer: DBWriter) -> list[str]:
    """Return all symbols with open positions or recent orders in execution.db."""
    rows = writer.fetchall(
        """
        SELECT symbol FROM positions
        UNION
        SELECT DISTINCT symbol FROM orders
        UNION
        SELECT DISTINCT symbol FROM fills_cursor;
        """
    )
    return sorted({str(r["symbol"]) for r in rows if r["symbol"]})


async def sync_fills_for_symbol(
    writer: DBWriter,
    gateway: _FillsGateway,
    symbol: str,
    *,
    page_limit: int = 100,
    max_pages: int = 5,
) -> int:
    """Paginate fetch_my_trades(symbol=...) using fills_cursor and reconstruct trades_pnl."""
    cur_row = writer.fetchone(
        "SELECT last_ts_ms, last_fill_id FROM fills_cursor WHERE symbol = ?;",
        (symbol,),
    )
    since_ms = int(cur_row["last_ts_ms"]) if cur_row is not None else None
    max_ts = since_ms or 0
    last_fid = str(cur_row["last_fill_id"]) if cur_row is not None else ""
    inserted = 0

    for _ in range(max_pages):
        trades = await gateway.fetch_my_trades(symbol, since=since_ms, limit=page_limit)
        if not trades:
            break
        trades.sort(key=lambda t: (int(t.get("timestamp") or 0), str(t.get("id") or "")))
        page_new = 0
        for tr in trades:
            fid = str(tr.get("id") or "")
            if not fid:
                continue
            ts_ms = int(tr.get("timestamp") or time.time() * 1000)
            fee_obj = tr.get("fee") or {}
            if record_fill(
                writer,
                fill_id=fid,
                client_order_id=str(tr.get("clientOrderId") or "") or None,
                exchange_order_id=str(tr.get("order") or "") or None,
                symbol=str(tr.get("symbol") or symbol),
                side=str(tr.get("side") or "buy").upper(),
                price=float(tr.get("price") or 0.0),
                amount=float(tr.get("amount") or 0.0),
                fee=float(fee_obj.get("cost") or 0.0),
                fee_currency=str(fee_obj.get("currency") or "USDT"),
                ts_ms=ts_ms,
            ):
                inserted += 1
                page_new += 1
            if ts_ms >= max_ts:
                max_ts = ts_ms
                last_fid = fid
        if len(trades) < page_limit or page_new == 0:
            break
        since_ms = max_ts

    if max_ts > 0:
        now_ms = int(time.time() * 1000)
        with writer.transaction() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO fills_cursor "
                "(symbol, last_ts_ms, last_fill_id, updated_at_ms) VALUES (?, ?, ?, ?);",
                (symbol, max_ts, last_fid, now_ms),
            )
    if inserted > 0:
        reconstruct_trades_pnl_from_fills(writer, symbol)
    return inserted


def reconstruct_trades_pnl_from_fills(writer: DBWriter, symbol: str) -> int:
    """Reconstruct closed trades strictly from real fills (FIFO, real prices & fees)."""
    rows = writer.fetchall(
        """
        SELECT f.fill_id, f.side, f.price, f.amount, f.fee, f.ts_ms,
               COALESCE(o1.plan_id, o2.plan_id) AS plan_id
        FROM fills f
        LEFT JOIN orders o1
               ON f.client_order_id IS NOT NULL AND o1.client_order_id = f.client_order_id
        LEFT JOIN orders o2
               ON f.exchange_order_id IS NOT NULL AND o2.exchange_order_id = f.exchange_order_id
        WHERE f.symbol = ?
        ORDER BY f.ts_ms ASC, f.fill_id ASC;
        """,
        (symbol,),
    )
    lots: deque[_OpenLot] = deque()
    written = 0

    for r in rows:
        fill_id = str(r["fill_id"])
        side_raw = str(r["side"]).upper()
        fill_dir = "LONG" if side_raw == "BUY" else "SHORT"
        qty = float(r["amount"])
        price = float(r["price"])
        fee = float(r["fee"])
        ts_ms = int(r["ts_ms"])
        plan_id = str(r["plan_id"]) if r["plan_id"] is not None else None
        if qty <= 0.0 or price <= 0.0:
            continue
        fee_per_unit = fee / qty

        # Match against opposite open lots (FIFO)
        remaining = qty
        match_idx = 0
        while remaining > 1e-12 and lots and lots[0].side != fill_dir:
            lot = lots[0]
            closed_qty = min(remaining, lot.qty)
            total_fee = closed_qty * (lot.fee_per_unit + fee_per_unit)
            trade_id = f"{symbol}_{fill_id}_{match_idx}"
            if record_closed_trade(
                writer,
                trade_id=trade_id,
                plan_id=lot.plan_id or plan_id,
                symbol=symbol,
                side=lot.side,
                entry_price=lot.price,
                exit_price=price,
                amount=closed_qty,
                fee_total=total_fee,
                opened_at_ms=lot.opened_at_ms,
                closed_at_ms=ts_ms,
            ):
                written += 1
            lot.qty -= closed_qty
            remaining -= closed_qty
            match_idx += 1
            if lot.qty <= 1e-12:
                lots.popleft()

        if remaining > 1e-12:
            lots.append(
                _OpenLot(
                    side=fill_dir,
                    qty=remaining,
                    price=price,
                    fee_per_unit=fee_per_unit,
                    opened_at_ms=ts_ms,
                    plan_id=plan_id,
                )
            )
    return written
