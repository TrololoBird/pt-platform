"""SQLite persistence helpers for data/execution.db (sole writer: pt-executor)."""

from __future__ import annotations

from typing import Any

from pt_platform.core.types import OrderState, OrderStatus
from pt_platform.storage.db import DBWriter


def map_ccxt_status(raw: str | None, *, filled: float, amount: float) -> OrderStatus:
    """Map CCXT unified order status string to canonical OrderStatus."""
    s = (raw or "").lower()
    if s in ("closed", "filled"):
        return OrderStatus.FILLED
    if s in ("canceled", "cancelled"):
        return OrderStatus.CANCELLED
    if s == "expired":
        return OrderStatus.EXPIRED
    if s == "rejected":
        return OrderStatus.REJECTED
    if filled > 0.0 and filled < amount:
        return OrderStatus.PARTIALLY_FILLED
    if s == "open":
        return OrderStatus.WORKING
    return OrderStatus.SUBMITTED


def upsert_order_conn(
    conn: Any,
    ord_obj: dict[str, Any],
    *,
    plan_id: str | None,
    now_ms: int,
) -> OrderStatus:
    """Insert or update one order from CCXT dict inside an active transaction."""
    coid = str(ord_obj.get("clientOrderId") or ord_obj.get("id"))
    ex_id = str(ord_obj.get("id") or "") or None
    sym = str(ord_obj.get("symbol") or "")
    side_raw = str(ord_obj.get("side") or "buy").upper()
    side = "BUY" if side_raw == "BUY" else "SELL"
    amt = float(ord_obj.get("amount") or 0.0)
    filled = float(ord_obj.get("filled") or 0.0)
    status = map_ccxt_status(ord_obj.get("status"), filled=filled, amount=amt)

    conn.execute(
        """
        INSERT INTO orders (
            client_order_id, exchange_order_id, plan_id, symbol, side, order_type,
            status, price, amount, filled, avg_price, created_at_ms, updated_at_ms
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(client_order_id) DO UPDATE SET
            exchange_order_id = COALESCE(excluded.exchange_order_id, orders.exchange_order_id),
            status = excluded.status,
            filled = excluded.filled,
            avg_price = COALESCE(excluded.avg_price, orders.avg_price),
            updated_at_ms = excluded.updated_at_ms;
        """,
        (
            coid,
            ex_id,
            plan_id,
            sym,
            side,
            str(ord_obj.get("type") or "limit").upper(),
            status.value,
            float(ord_obj["price"]) if ord_obj.get("price") is not None else None,
            amt,
            filled,
            float(ord_obj["average"]) if ord_obj.get("average") is not None else None,
            now_ms,
            now_ms,
        ),
    )
    return status


def insert_queued_order(writer: DBWriter, state: OrderState) -> None:
    """Persist deterministic clientOrderId BEFORE sending order to exchange."""
    with writer.transaction() as conn:
        conn.execute(
            """
            INSERT INTO orders (
                client_order_id, exchange_order_id, plan_id, symbol, side, order_type,
                status, price, amount, filled, avg_price, sl_price, tp_price,
                created_at_ms, updated_at_ms, raw_error
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
            """,
            (
                state.client_order_id,
                state.exchange_order_id,
                state.plan_id,
                state.symbol,
                state.side,
                state.order_type,
                state.status.value,
                state.price,
                state.amount,
                state.filled,
                state.avg_price,
                state.sl_price,
                state.tp_price,
                state.created_at_ms,
                state.updated_at_ms,
                state.raw_error,
            ),
        )


def update_order_status(
    writer: DBWriter,
    coid: str,
    *,
    status: OrderStatus,
    now_ms: int,
    exchange_order_id: str | None = None,
    filled: float | None = None,
    avg_price: float | None = None,
    raw_error: str = "",
) -> None:
    with writer.transaction() as conn:
        conn.execute(
            """
            UPDATE orders
            SET status = ?,
                exchange_order_id = COALESCE(?, exchange_order_id),
                filled = COALESCE(?, filled),
                avg_price = COALESCE(?, avg_price),
                raw_error = CASE WHEN ? != '' THEN ? ELSE raw_error END,
                updated_at_ms = ?
            WHERE client_order_id = ?;
            """,
            (
                status.value,
                exchange_order_id,
                filled,
                avg_price,
                raw_error,
                raw_error,
                now_ms,
                coid,
            ),
        )


def upsert_positions_ws(writer: DBWriter, positions: list[dict[str, Any]], now_ms: int) -> None:
    with writer.transaction() as conn:
        for pos in positions:
            sym = str(pos.get("symbol") or "")
            if not sym:
                continue
            amt = abs(float(pos.get("contracts") or pos.get("amount") or 0.0))
            if amt <= 0.0:
                conn.execute("DELETE FROM positions WHERE symbol = ?;", (sym,))
                continue
            conn.execute(
                """
                INSERT INTO positions (
                    symbol, side, amount, entry_price, mark_price, unrealized_pnl,
                    leverage, origin, updated_at_ms
                ) VALUES (?, ?, ?, ?, ?, ?, ?, 'INTERNAL', ?)
                ON CONFLICT(symbol) DO UPDATE SET
                    side = excluded.side,
                    amount = excluded.amount,
                    entry_price = excluded.entry_price,
                    mark_price = excluded.mark_price,
                    unrealized_pnl = excluded.unrealized_pnl,
                    updated_at_ms = excluded.updated_at_ms;
                """,
                (
                    sym,
                    str(pos.get("side") or "long").upper(),
                    amt,
                    float(pos.get("entryPrice") or 0.0),
                    float(pos.get("markPrice") or 0.0),
                    float(pos.get("unrealizedPnl") or 0.0),
                    float(pos.get("leverage") or 1.0),
                    now_ms,
                ),
            )


def record_fill(
    writer: DBWriter,
    *,
    fill_id: str,
    client_order_id: str | None,
    exchange_order_id: str | None,
    symbol: str,
    side: str,
    price: float,
    amount: float,
    fee: float,
    fee_currency: str,
    ts_ms: int,
) -> bool:
    """Insert a fill idempotently into execution.db fills."""
    with writer.transaction() as conn:
        cur = conn.execute(
            """
            INSERT OR IGNORE INTO fills (
                fill_id, client_order_id, exchange_order_id, symbol, side,
                price, amount, fee, fee_currency, ts_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
            """,
            (
                fill_id,
                client_order_id,
                exchange_order_id,
                symbol,
                side,
                price,
                amount,
                fee,
                fee_currency,
                ts_ms,
            ),
        )
        return cur.rowcount == 1


def record_closed_trade(
    writer: DBWriter,
    *,
    trade_id: str,
    plan_id: str | None,
    symbol: str,
    side: str,
    entry_price: float,
    exit_price: float,
    amount: float,
    fee_total: float,
    opened_at_ms: int,
    closed_at_ms: int,
) -> bool:
    """Compute gross/net PnL and record a closed BingX VST trade in trades_pnl."""
    mult = 1.0 if side.upper() in ("LONG", "BUY") else -1.0
    gross_pnl = (exit_price - entry_price) * amount * mult
    net_pnl = gross_pnl - fee_total
    with writer.transaction() as conn:
        cur = conn.execute(
            """
            INSERT OR IGNORE INTO trades_pnl (
                trade_id, plan_id, symbol, side, entry_price, exit_price, amount,
                gross_pnl, fee_total, net_pnl, opened_at_ms, closed_at_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
            """,
            (
                trade_id,
                plan_id,
                symbol,
                side.upper(),
                entry_price,
                exit_price,
                amount,
                gross_pnl,
                fee_total,
                net_pnl,
                opened_at_ms,
                closed_at_ms,
            ),
        )
        return cur.rowcount == 1


def list_in_flight_orders(writer: DBWriter) -> list[tuple[str, str | None, str]]:
    """Return `(client_order_id, exchange_order_id, symbol)` for IN_FLIGHT orders."""
    rows = writer.fetchall(
        """
        SELECT client_order_id, exchange_order_id, symbol
        FROM orders
        WHERE status = 'IN_FLIGHT';
        """
    )
    return [
        (
            str(r["client_order_id"]),
            str(r["exchange_order_id"]) if r["exchange_order_id"] is not None else None,
            str(r["symbol"]),
        )
        for r in rows
    ]


def list_stale_working_orders(
    writer: DBWriter,
    *,
    older_than_ms: int,
) -> list[tuple[str, str, str]]:
    """Return `(client_order_id, exchange_order_id, symbol)` for stale WORKING orders."""
    rows = writer.fetchall(
        """
        SELECT client_order_id, exchange_order_id, symbol
        FROM orders
        WHERE status = 'WORKING'
          AND exchange_order_id IS NOT NULL
          AND created_at_ms < ?;
        """,
        (older_than_ms,),
    )
    return [
        (str(r["client_order_id"]), str(r["exchange_order_id"]), str(r["symbol"]))
        for r in rows
    ]
