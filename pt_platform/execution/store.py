"""SQLite persistence helpers for data/execution.db (sole writer: pt-executor)."""

from __future__ import annotations

from typing import Any

from pt_platform.core.types import OrderOwner, OrderRole, OrderState, OrderStatus
from pt_platform.storage.db import DBWriter
from pt_platform.storage.schemas import EXECUTION_SCHEMA_SQL

_STATUS_RANK: dict[str, int] = {
    OrderStatus.QUEUED.value: 0,
    OrderStatus.IN_FLIGHT.value: 1,
    OrderStatus.SUBMITTED.value: 2,
    OrderStatus.WORKING.value: 3,
    OrderStatus.PARTIALLY_FILLED.value: 4,
    OrderStatus.FILLED.value: 5,
    OrderStatus.CANCELLED.value: 5,
    OrderStatus.EXPIRED.value: 5,
    OrderStatus.REJECTED.value: 5,
    OrderStatus.CLOSED.value: 6,
}


def ensure_execution_schema(writer: DBWriter) -> None:
    """Apply execution.db schema and idempotently migrate v1 tables to v2."""
    writer.init_schema(EXECUTION_SCHEMA_SQL)
    with writer.transaction() as conn:
        ord_cols = {str(r["name"]) for r in conn.execute("PRAGMA table_info(orders);").fetchall()}
        for col, ddl in (
            ("owner", "ALTER TABLE orders ADD COLUMN owner TEXT NOT NULL DEFAULT 'EXTERNAL';"),
            ("role", "ALTER TABLE orders ADD COLUMN role TEXT NOT NULL DEFAULT 'ENTRY';"),
            ("reduce_only", "ALTER TABLE orders ADD COLUMN reduce_only INTEGER DEFAULT 0;"),
            ("position_side", "ALTER TABLE orders ADD COLUMN position_side TEXT DEFAULT 'BOTH';"),
            ("expires_at_ms", "ALTER TABLE orders ADD COLUMN expires_at_ms INTEGER;"),
        ):
            if col not in ord_cols:
                conn.execute(ddl)
        pos_rows = conn.execute("PRAGMA table_info(positions);").fetchall()
        pos_cols = {str(r["name"]) for r in pos_rows}
        if "position_side" not in pos_cols:
            conn.execute("DROP TABLE positions;")
            conn.execute(
                "CREATE TABLE positions (symbol TEXT NOT NULL, position_side TEXT NOT NULL "
                "DEFAULT 'BOTH', side TEXT NOT NULL, amount REAL NOT NULL, entry_price REAL "
                "NOT NULL, mark_price REAL, unrealized_pnl REAL NOT NULL DEFAULT 0.0, "
                "leverage REAL NOT NULL DEFAULT 1.0, sl_price REAL, tp_price REAL, "
                "origin TEXT NOT NULL DEFAULT 'INTERNAL', opened_at_ms INTEGER NOT NULL DEFAULT 0, "
                "updated_at_ms INTEGER NOT NULL, PRIMARY KEY (symbol, position_side));"
            )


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
    if filled > 0.0 and amount > 0.0 and filled < amount:
        return OrderStatus.PARTIALLY_FILLED
    if s == "open":
        return OrderStatus.WORKING
    return OrderStatus.SUBMITTED


def infer_order_meta(ord_obj: dict[str, Any]) -> tuple[OrderOwner, OrderRole, bool, str]:
    """Infer `(owner, role, reduce_only, position_side)` from a CCXT order dict."""
    coid = str(ord_obj.get("clientOrderId") or "")
    raw_info = ord_obj.get("info")
    info: dict[str, Any] = raw_info if isinstance(raw_info, dict) else {}
    owner: OrderOwner = "BOT" if coid.startswith("pt_") else "EXTERNAL"
    otype = str(ord_obj.get("type") or info.get("type") or "").upper()
    reduce_only = bool(
        ord_obj.get("reduceOnly")
        or info.get("reduceOnly") in (True, "true", "TRUE", 1, "1")
        or info.get("closePosition") in (True, "true", "TRUE", 1, "1")
    )
    if "TAKE_PROFIT" in otype or (reduce_only and ord_obj.get("takeProfitPrice") is not None):
        role: OrderRole = "TP"
    elif "STOP" in otype or (reduce_only and ord_obj.get("stopLossPrice") is not None):
        role = "SL"
    elif coid.endswith("_emg"):
        role = "EMERGENCY"
    else:
        role = "ENTRY"
    pos_side = str(info.get("positionSide") or ord_obj.get("positionSide") or "BOTH").upper()
    if pos_side not in ("LONG", "SHORT", "BOTH"):
        pos_side = "BOTH"
    return owner, role, reduce_only, pos_side


def _resolve_monotonic_status(
    prev_status: str, new_status: OrderStatus, prev_filled: float, new_filled: float
) -> OrderStatus:
    """Prevent stale REST/WS responses from rolling back terminal or more-advanced states."""
    prev_rank = _STATUS_RANK.get(prev_status, 0)
    new_rank = _STATUS_RANK.get(new_status.value, 0)
    if prev_status == OrderStatus.FILLED.value:
        return OrderStatus.FILLED
    if prev_rank >= 5 and new_rank < 5:
        return OrderStatus(prev_status)
    if new_rank < prev_rank and new_filled <= prev_filled:
        return OrderStatus(prev_status)
    return new_status


def upsert_order_conn(
    conn: Any,
    ord_obj: dict[str, Any],
    *,
    plan_id: str | None,
    now_ms: int,
) -> tuple[OrderStatus, float, float]:
    """Monotonically upsert one order; returns `(final_status, prev_filled, new_filled)`."""
    coid = str(ord_obj.get("clientOrderId") or ord_obj.get("id"))
    ex_id = str(ord_obj.get("id") or "") or None
    sym = str(ord_obj.get("symbol") or "")
    side = "BUY" if str(ord_obj.get("side") or "buy").upper() == "BUY" else "SELL"
    amt = float(ord_obj.get("amount") or 0.0)
    raw_filled = float(ord_obj.get("filled") or 0.0)
    raw_status = map_ccxt_status(ord_obj.get("status"), filled=raw_filled, amount=amt)
    owner, role, reduce_only, pos_side = infer_order_meta(ord_obj)

    existing = conn.execute(
        "SELECT status, filled FROM orders WHERE client_order_id = ?;",
        (coid,),
    ).fetchone()
    prev_filled = float(existing["filled"]) if existing is not None else 0.0
    final_filled = max(prev_filled, raw_filled)
    final_status = (
        _resolve_monotonic_status(str(existing["status"]), raw_status, prev_filled, final_filled)
        if existing is not None
        else raw_status
    )

    conn.execute(
        """
        INSERT INTO orders (
            client_order_id, exchange_order_id, plan_id, symbol, side, order_type,
            owner, role, reduce_only, position_side, status, price, amount, filled,
            avg_price, created_at_ms, updated_at_ms
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(client_order_id) DO UPDATE SET
            exchange_order_id = COALESCE(excluded.exchange_order_id, orders.exchange_order_id),
            plan_id = COALESCE(orders.plan_id, excluded.plan_id),
            owner = CASE WHEN orders.owner = 'BOT' THEN 'BOT' ELSE excluded.owner END,
            status = excluded.status,
            filled = MAX(orders.filled, excluded.filled),
            avg_price = COALESCE(excluded.avg_price, orders.avg_price),
            updated_at_ms = excluded.updated_at_ms;
        """,
        (
            coid, ex_id, plan_id, sym, side,
            str(ord_obj.get("type") or "limit").upper(),
            owner, role, 1 if reduce_only else 0, pos_side,
            final_status.value,
            float(ord_obj["price"]) if ord_obj.get("price") is not None else None,
            amt, final_filled,
            float(ord_obj["average"]) if ord_obj.get("average") is not None else None,
            now_ms, now_ms,
        ),
    )
    return final_status, prev_filled, final_filled


def insert_queued_order(writer: DBWriter, state: OrderState) -> None:
    """Persist deterministic clientOrderId BEFORE sending order to exchange."""
    with writer.transaction() as conn:
        conn.execute(
            """
            INSERT INTO orders (
                client_order_id, exchange_order_id, plan_id, symbol, side, order_type,
                owner, role, reduce_only, position_side, status, price, amount, filled,
                avg_price, sl_price, tp_price, expires_at_ms, created_at_ms, updated_at_ms,
                raw_error
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
            """,
            (
                state.client_order_id, state.exchange_order_id, state.plan_id,
                state.symbol, state.side, state.order_type, state.owner, state.role,
                1 if state.reduce_only else 0, state.position_side, state.status.value,
                state.price, state.amount, state.filled, state.avg_price,
                state.sl_price, state.tp_price, state.expires_at_ms,
                state.created_at_ms, state.updated_at_ms, state.raw_error,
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
) -> OrderStatus:
    """Monotonically update an order row; never rolls back status or filled."""
    with writer.transaction() as conn:
        row = conn.execute(
            "SELECT status, filled FROM orders WHERE client_order_id = ?;",
            (coid,),
        ).fetchone()
        if row is None:
            return status
        prev_filled = float(row["filled"])
        new_filled = max(prev_filled, filled) if filled is not None else prev_filled
        prev_st = str(row["status"])
        final_status = _resolve_monotonic_status(prev_st, status, prev_filled, new_filled)
        conn.execute(
            """
            UPDATE orders
            SET status = ?,
                exchange_order_id = COALESCE(?, exchange_order_id),
                filled = ?,
                avg_price = COALESCE(?, avg_price),
                raw_error = CASE WHEN ? != '' THEN ? ELSE raw_error END,
                updated_at_ms = ?
            WHERE client_order_id = ?;
            """,
            (
                final_status.value, exchange_order_id, new_filled,
                avg_price, raw_error, raw_error, now_ms, coid,
            ),
        )
        return final_status


def position_side_from_ccxt(pos: dict[str, Any], *, hedged: bool) -> str:
    """Resolve canonical `(LONG | SHORT | BOTH)` position_side key."""
    raw_info = pos.get("info")
    info: dict[str, Any] = raw_info if isinstance(raw_info, dict) else {}
    raw = str(info.get("positionSide") or pos.get("positionSide") or "").upper()
    if raw in ("LONG", "SHORT", "BOTH"):
        return raw
    if hedged:
        side = str(pos.get("side") or "long").upper()
        return "LONG" if side == "LONG" else "SHORT"
    return "BOTH"


def upsert_positions_ws(
    writer: DBWriter,
    positions: list[dict[str, Any]],
    now_ms: int,
    *,
    hedged: bool = False,
) -> None:
    """Upsert positions by `(symbol, position_side)`; preserve NULL markPrice."""
    with writer.transaction() as conn:
        for pos in positions:
            sym = str(pos.get("symbol") or "")
            if not sym:
                continue
            pos_side = position_side_from_ccxt(pos, hedged=hedged)
            amt = abs(float(pos.get("contracts") or pos.get("amount") or 0.0))
            if amt <= 0.0:
                conn.execute(
                    "DELETE FROM positions WHERE symbol = ? AND position_side = ?;",
                    (sym, pos_side),
                )
                continue
            raw_mark = pos.get("markPrice")
            mark_val = float(raw_mark) if raw_mark is not None and float(raw_mark) > 0.0 else None
            conn.execute(
                """
                INSERT INTO positions (
                    symbol, position_side, side, amount, entry_price, mark_price,
                    unrealized_pnl, leverage, origin, opened_at_ms, updated_at_ms
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'INTERNAL', ?, ?)
                ON CONFLICT(account_id, mode, symbol, position_side) DO UPDATE SET
                    side = excluded.side,
                    amount = excluded.amount,
                    entry_price = excluded.entry_price,
                    mark_price = COALESCE(excluded.mark_price, positions.mark_price),
                    unrealized_pnl = excluded.unrealized_pnl,
                    updated_at_ms = excluded.updated_at_ms;
                """,
                (
                    sym, pos_side, str(pos.get("side") or "long").upper(), amt,
                    float(pos.get("entryPrice") or 0.0), mark_val,
                    float(pos.get("unrealizedPnl") or 0.0),
                    float(pos.get("leverage") or 1.0), now_ms, now_ms,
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
                fill_id, client_order_id, exchange_order_id, symbol, side,
                price, amount, fee, fee_currency, ts_ms,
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
    """Compute gross/net PnL from real fills and persist into trades_pnl."""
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
                trade_id, plan_id, symbol, side.upper(), entry_price, exit_price,
                amount, gross_pnl, fee_total, net_pnl, opened_at_ms, closed_at_ms,
            ),
        )
        return cur.rowcount == 1


def list_in_flight_orders(writer: DBWriter) -> list[tuple[str, str | None, str, int]]:
    """Return `(client_order_id, exchange_order_id, symbol, created_at_ms)` for IN_FLIGHT."""
    rows = writer.fetchall(
        "SELECT client_order_id, exchange_order_id, symbol, created_at_ms "
        "FROM orders WHERE status = 'IN_FLIGHT';"
    )
    return [
        (
            str(r["client_order_id"]),
            str(r["exchange_order_id"]) if r["exchange_order_id"] is not None else None,
            str(r["symbol"]),
            int(r["created_at_ms"]),
        )
        for r in rows
    ]


def list_expired_bot_entries(
    writer: DBWriter,
    *,
    now_ms: int,
) -> list[tuple[str, str, str, str, float, float | None, float | None, str | None]]:
    """Return `(client_order_id, exchange_order_id, symbol, side, filled, sl, tp, plan_id)`."""
    rows = writer.fetchall(
        "SELECT client_order_id, exchange_order_id, symbol, side, filled, "
        "sl_price, tp_price, plan_id FROM orders "
        "WHERE owner = 'BOT' AND role = 'ENTRY' AND reduce_only = 0 "
        "AND status IN ('WORKING', 'PARTIALLY_FILLED') "
        "AND exchange_order_id IS NOT NULL AND expires_at_ms IS NOT NULL "
        "AND expires_at_ms <= ?;",
        (now_ms,),
    )
    return [
        (
            str(r["client_order_id"]), str(r["exchange_order_id"]), str(r["symbol"]),
            str(r["side"]), float(r["filled"]),
            float(r["sl_price"]) if r["sl_price"] is not None else None,
            float(r["tp_price"]) if r["tp_price"] is not None else None,
            str(r["plan_id"]) if r["plan_id"] is not None else None,
        )
        for r in rows
    ]


def update_consumed_plan(
    writer: DBWriter, *, plan_id: str, status: str, reason: str, ts_ms: int
) -> None:
    with writer.transaction() as conn:
        conn.execute(
            "UPDATE consumed_plans SET status = ?, reason = ?, ts_ms = ? WHERE plan_id = ?;",
            (status, reason, ts_ms, plan_id),
        )


def record_oms_event(
    writer: DBWriter, *, severity: str, event_type: str, symbol: str, message: str, now_ms: int
) -> None:
    with writer.transaction() as conn:
        conn.execute(
            "INSERT INTO oms_events (severity, event_type, symbol, message, created_at_ms) "
            "VALUES (?, ?, ?, ?, ?);",
            (severity, event_type, symbol, message, now_ms),
        )


def write_executor_heartbeat(
    writer: DBWriter, *, updated_at_ms: int, mode: str, reconciled: bool,
    last_reconcile_ms: int, ws_orders_ok: bool, ws_positions_ok: bool,
    position_mode_synced: bool, free_balance_usdt: float, last_error: str = "",
) -> None:
    with writer.transaction() as conn:
        conn.execute(
            "INSERT OR REPLACE INTO executor_heartbeat "
            "(id, updated_at_ms, mode, reconciled, last_reconcile_ms, ws_orders_ok, "
            "ws_positions_ok, position_mode_synced, free_balance_usdt, last_error) "
            "VALUES (1, ?, ?, ?, ?, ?, ?, ?, ?, ?);",
            (
                updated_at_ms, mode, 1 if reconciled else 0, last_reconcile_ms,
                1 if ws_orders_ok else 0, 1 if ws_positions_ok else 0,
                1 if position_mode_synced else 0, free_balance_usdt, last_error,
            ),
        )
