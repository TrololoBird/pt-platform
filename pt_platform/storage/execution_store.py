"""Unified SQLite persistence for data/execution.db scoped by (account_id, mode)."""

from __future__ import annotations

import logging
import math
import sqlite3
from collections.abc import Sequence
from typing import Any, Literal

from pt_platform.core.types import OrderOwner, OrderRole, OrderState, OrderStatus
from pt_platform.storage.db import DBWriter
from pt_platform.storage.schemas import EXECUTION_SCHEMA_SQL, migrate_execution_schema
from pt_platform.storage.trade_journal import enrich_closed_trade

LOGGER = logging.getLogger("pt_platform.storage.execution_store")

_NO_CANCELLED_PLANS: frozenset[str] = frozenset()
_STATUS_RANK: dict[str, int] = {
    OrderStatus.QUEUED.value: 1,
    OrderStatus.IN_FLIGHT.value: 2,
    OrderStatus.SUBMITTED.value: 3,
    OrderStatus.WORKING.value: 4,
    OrderStatus.PARTIALLY_FILLED.value: 5,
    OrderStatus.CANCELLED.value: 6,
    OrderStatus.EXPIRED.value: 6,
    OrderStatus.REJECTED.value: 6,
    OrderStatus.FILLED.value: 7,
    OrderStatus.CLOSED.value: 8,
}


def ensure_execution_schema(writer: DBWriter) -> None:
    """Apply execution.db schema and idempotent migrations."""
    writer.init_schema(EXECUTION_SCHEMA_SQL, migrate_fn=migrate_execution_schema)


def map_ccxt_status(raw_status: str | None, filled: float, amount: float) -> OrderStatus:
    s = (raw_status or "").lower()
    if s in ("closed", "filled"):
        return OrderStatus.FILLED
    if s in ("canceled", "cancelled"):
        return OrderStatus.CANCELLED
    if s == "expired":
        return OrderStatus.EXPIRED
    if s == "rejected":
        return OrderStatus.REJECTED
    if filled > 0.0 and (amount <= 0.0 or filled < amount):
        return OrderStatus.PARTIALLY_FILLED
    if s in ("open", "new", "working"):
        return OrderStatus.WORKING
    return OrderStatus.SUBMITTED


def parse_positive_float(raw: Any) -> float | None:
    """BingX may omit marks or return an empty string on position updates."""
    if isinstance(raw, bool):
        return None
    try:
        value = float(raw)
    except (TypeError, ValueError, OverflowError):
        return None
    return value if math.isfinite(value) and value > 0 else None


def parse_finite_float(raw: Any, default: float = 0.0) -> float:
    """Parse finite numeric exchange field, rejecting booleans, blanks, NaN, and Inf."""
    if raw is None or isinstance(raw, bool):
        return default
    if isinstance(raw, str) and not raw.strip():
        return default
    try:
        value = float(raw)
    except (TypeError, ValueError, OverflowError):
        return default
    return value if math.isfinite(value) else default


def parse_opt_finite_float(raw: Any) -> float | None:
    """Parse optional finite float exchange field without coercing blanks or NaN."""
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, str) and not raw.strip():
        return None
    try:
        value = float(raw)
    except (TypeError, ValueError, OverflowError):
        return None
    return value if math.isfinite(value) else None


def parse_int_ts(raw: Any, default: int) -> int:
    """Parse integer millisecond timestamp from exchange payloads safely."""
    if raw is None or isinstance(raw, bool):
        return default
    try:
        val = int(float(raw)) if isinstance(raw, str) else int(raw)
    except (TypeError, ValueError, OverflowError):
        return default
    return val if val > 0 else default


def parse_position_state(
    pos_obj: dict[str, Any],
    *,
    hedged: bool,
) -> tuple[Literal["LONG", "SHORT"] | None, str, float | None]:
    """Normalize `(direction, position_side, abs_amount_or_none)` BEFORE taking abs().

    Returns `None` for quantity when exchange payload omits or corrupts numeric size
    (so corrupt/NaN payloads are never confused with a genuine 0.0 flat close).
    """
    raw_info = pos_obj.get("info")
    info: dict[str, Any] = raw_info if isinstance(raw_info, dict) else {}

    # Extract signed quantity before abs()
    signed_amt: float | None = None
    for key in ("positionAmt", "pa", "posAmt"):
        val = info.get(key)
        if val is not None and str(val).strip() != "":
            parsed = parse_opt_finite_float(val)
            if parsed is not None:
                signed_amt = parsed
                break
            LOGGER.warning("Ignoring invalid %s value: %r", key, val)

    raw_contracts = pos_obj.get("contracts")
    if raw_contracts is None:
        raw_contracts = pos_obj.get("amount")
    has_raw_signed = signed_amt is not None
    if signed_amt is None and raw_contracts is not None:
        signed_amt = parse_opt_finite_float(raw_contracts)
        if signed_amt is None and str(raw_contracts).strip() != "":
            LOGGER.warning("Ignoring invalid contracts value: %r", raw_contracts)
    abs_amt = abs(signed_amt) if signed_amt is not None and math.isfinite(signed_amt) else None

    raw_ps = str(
        info.get("positionSide") or info.get("ps") or pos_obj.get("positionSide") or ""
    ).upper()
    raw_side = str(pos_obj.get("side") or "").upper()

    direction: Literal["LONG", "SHORT"] | None = None
    if raw_ps in ("LONG", "SHORT"):
        direction = "LONG" if raw_ps == "LONG" else "SHORT"
    elif has_raw_signed and signed_amt is not None and signed_amt != 0.0:
        direction = "SHORT" if signed_amt < 0.0 else "LONG"
    elif raw_side in ("LONG", "SHORT"):
        direction = "LONG" if raw_side == "LONG" else "SHORT"
    elif signed_amt is not None and signed_amt < 0.0:
        direction = "SHORT"
    # Never coerce unsigned positive contracts without side/positionSide to LONG!

    if hedged:
        pos_side = raw_ps if raw_ps in ("LONG", "SHORT") else (direction or "BOTH")
    else:
        pos_side = "BOTH"

    return direction, pos_side, abs_amt


def position_direction_and_side(
    pos_obj: dict[str, Any],
    *,
    hedged: bool,
) -> tuple[Literal["LONG", "SHORT"] | None, str, float]:
    """Normalize `(direction, position_side, abs_amount)` BEFORE taking abs() (P0.5 fix)."""
    direction, pos_side, abs_amt = parse_position_state(pos_obj, hedged=hedged)
    return direction, pos_side, abs_amt if abs_amt is not None else 0.0


def infer_order_meta(
    ord_obj: dict[str, Any],
    *,
    known_bot_coids: set[str] | None = None,
    hedged: bool = False,
) -> tuple[OrderOwner, OrderRole, bool, str]:
    """Infer `(owner, role, reduce_only, position_side)` reading raw BingX `info` first.

    P0.4: `pt_` prefix alone is NOT trusted when `known_bot_coids` is provided; only
    provably persisted bot clientOrderIds are marked BOT.
    P0.5: Reads raw `info.type` and `info.ps`/`positionSide` before unified CCXT fields.
    """
    raw_info = ord_obj.get("info")
    info: dict[str, Any] = raw_info if isinstance(raw_info, dict) else {}
    coid = str(ord_obj.get("clientOrderId") or info.get("clientOrderId") or info.get("c") or "")

    if known_bot_coids is not None:
        owner: OrderOwner = "BOT" if (coid and coid in known_bot_coids) else "EXTERNAL"
    else:
        owner = "EXTERNAL"

    # Raw BingX order type has priority over CCXT unified type ("market")
    raw_type = str(info.get("type") or info.get("o") or ord_obj.get("type") or "").upper()
    has_sl = ord_obj.get("stopLossPrice") is not None or info.get("stopLoss") is not None
    has_tp = ord_obj.get("takeProfitPrice") is not None or info.get("takeProfit") is not None

    def _truthy_flag(val: Any) -> bool:
        if isinstance(val, bool):
            return val
        if isinstance(val, (int, float)):
            return val != 0
        if isinstance(val, str):
            return val.strip().lower() in ("true", "1", "yes")
        return False

    reduce_only = (
        _truthy_flag(ord_obj.get("reduceOnly"))
        or _truthy_flag(info.get("reduceOnly"))
        or _truthy_flag(info.get("R"))
        or _truthy_flag(info.get("closePosition"))
    )
    pos_side = str(
        info.get("positionSide") or info.get("ps") or ord_obj.get("positionSide") or "BOTH"
    ).upper()
    if not hedged or pos_side not in ("LONG", "SHORT", "BOTH"):
        pos_side = "BOTH"

    # In Hedge mode, CCXT strips reduceOnly; closing side pair (LONG+SELL or SHORT+BUY) is closing
    o_side = str(ord_obj.get("side") or info.get("side") or info.get("S") or "").upper()
    if (
        hedged
        and pos_side in ("LONG", "SHORT")
        and ((pos_side == "LONG" and o_side == "SELL") or (pos_side == "SHORT" and o_side == "BUY"))
    ):
        reduce_only = True

    if "TAKE_PROFIT" in raw_type or (reduce_only and has_tp and not has_sl):
        role: OrderRole = "TP"
    elif "STOP" in raw_type or (reduce_only and has_sl and not has_tp):
        role = "SL"
    elif reduce_only and "MARKET" in raw_type:
        role = "EMERGENCY"
    else:
        role = "ENTRY"
    return owner, role, reduce_only, pos_side


def mark_fills_dirty_if_present_conn(
    conn: sqlite3.Connection,
    *,
    account_id: str,
    mode: str,
    symbol: str,
    now_ms: int,
) -> None:
    """Flag fills_cursor.pnl_dirty=1 when fills exist so late order bindings rebuild PnL."""
    has_fills = conn.execute(
        "SELECT 1 FROM fills WHERE account_id=? AND mode=? AND symbol=? LIMIT 1;",
        (account_id, mode, symbol),
    ).fetchone()
    if has_fills is None:
        return
    conn.execute(
        """INSERT INTO fills_cursor(
            account_id, mode, symbol, last_ts_ms, pnl_dirty, updated_at_ms
        ) VALUES (?, ?, ?, 0, 1, ?)
        ON CONFLICT(account_id, mode, symbol)
        DO UPDATE SET
            pnl_dirty = 1,
            updated_at_ms = MAX(fills_cursor.updated_at_ms, excluded.updated_at_ms);""",
        (account_id, mode, symbol, now_ms),
    )


def list_dirty_pnl_symbols(writer: DBWriter, *, account_id: str, mode: str) -> list[str]:
    rows = writer.fetchall(
        "SELECT symbol FROM fills_cursor WHERE account_id=? AND mode=? AND pnl_dirty=1;",
        (account_id, mode),
    )
    return [str(r["symbol"]) for r in rows if r["symbol"]]


def insert_queued_order(writer: DBWriter, state: OrderState) -> None:
    with writer.transaction() as conn:
        conn.execute(
            """
            INSERT INTO orders (
                client_order_id, account_id, mode, exchange_order_id, plan_id, symbol, side,
                order_type, owner, role, reduce_only, position_side, status,
                price, amount, filled, avg_price, sl_price, tp_price,
                expires_at_ms, protection_pending, event_ts_ms,
                created_at_ms, updated_at_ms, raw_error
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(account_id,mode,symbol,position_side,client_order_id) DO UPDATE SET
                exchange_order_id = COALESCE(excluded.exchange_order_id, orders.exchange_order_id),
                plan_id = COALESCE(orders.plan_id, excluded.plan_id),
                status = excluded.status,
                price = excluded.price,
                amount = excluded.amount,
                filled = MAX(orders.filled, excluded.filled),
                avg_price = COALESCE(excluded.avg_price, orders.avg_price),
                sl_price = COALESCE(excluded.sl_price, orders.sl_price),
                tp_price = COALESCE(excluded.tp_price, orders.tp_price),
                expires_at_ms = COALESCE(excluded.expires_at_ms, orders.expires_at_ms),
                protection_pending = MAX(orders.protection_pending, excluded.protection_pending),
                event_ts_ms = MAX(orders.event_ts_ms, excluded.event_ts_ms),
                updated_at_ms = excluded.updated_at_ms,
                raw_error = excluded.raw_error;
            """,
            (
                state.client_order_id,
                state.account_id,
                state.mode,
                state.exchange_order_id,
                state.plan_id,
                state.symbol,
                state.side,
                state.order_type,
                state.owner,
                state.role,
                1 if state.reduce_only else 0,
                state.position_side,
                state.status.value,
                state.price,
                state.amount,
                state.filled,
                state.avg_price,
                state.sl_price,
                state.tp_price,
                state.expires_at_ms,
                1 if state.protection_pending else 0,
                state.event_ts_ms,
                state.created_at_ms,
                state.updated_at_ms,
                state.raw_error,
            ),
        )
        if state.owner == "BOT":
            mark_fills_dirty_if_present_conn(
                conn,
                account_id=state.account_id,
                mode=state.mode,
                symbol=state.symbol,
                now_ms=state.updated_at_ms,
            )


def load_known_bot_coids(conn: sqlite3.Connection, *, account_id: str, mode: str) -> set[str]:
    rows = conn.execute(
        "SELECT client_order_id FROM orders WHERE account_id = ? AND mode = ? AND owner = 'BOT';",
        (account_id, mode),
    ).fetchall()
    return {str(r["client_order_id"]) for r in rows}


def upsert_order_conn(
    conn: sqlite3.Connection,
    ord_obj: dict[str, Any],
    *,
    account_id: str = "default",
    mode: str = "LIVE",
    plan_id: str | None = None,
    now_ms: int,
    hedged: bool = False,
) -> tuple[float, float, str]:
    """Monotonically upsert an order from REST/WS; returns `(prev_filled, new_filled, coid)`."""
    raw_info = ord_obj.get("info")
    info: dict[str, Any] = raw_info if isinstance(raw_info, dict) else {}
    coid = str(ord_obj.get("clientOrderId") or info.get("clientOrderId") or info.get("c") or "")
    ex_id = str(ord_obj.get("id") or info.get("orderId") or info.get("i") or "") or None
    symbol = str(ord_obj.get("symbol") or "")
    _, role_hint, _, ps = infer_order_meta(ord_obj, known_bot_coids=set(), hedged=hedged)
    if role_hint in ("SL", "TP"):
        # Conditional client IDs can be absent or inherited from the entry.
        if not ex_id:
            return 0.0, 0.0, ""
        coid = f"conditional:{ex_id}"
    reclaimed_external = False
    if ex_id:
        # Reclaim an EXTERNAL stub if a known BOT order with NULL exchange_order_id matches coid.
        bot_match = None
        if coid and role_hint not in ("SL", "TP"):
            bot_match = conn.execute(
                "SELECT client_order_id, exchange_order_id FROM orders "
                "WHERE account_id=? AND mode=? AND symbol=? AND position_side=? "
                "AND client_order_id=? AND owner='BOT' LIMIT 1;",
                (account_id, mode, symbol, ps, coid),
            ).fetchone()
        match = conn.execute(
            "SELECT client_order_id, owner FROM orders WHERE account_id = ? AND mode = ? "
            "AND symbol=? AND position_side=? AND exchange_order_id = ? LIMIT 1;",
            (account_id, mode, symbol, ps, ex_id),
        ).fetchone()
        if (
            bot_match is not None
            and not bot_match["exchange_order_id"]
            and match is not None
            and str(match["owner"]) == "EXTERNAL"
            and str(match["client_order_id"]) in (ex_id, f"external:{ex_id}")
        ):
            conn.execute(
                "DELETE FROM orders WHERE account_id=? AND mode=? AND symbol=? "
                "AND position_side=? AND client_order_id=? AND owner='EXTERNAL';",
                (account_id, mode, symbol, ps, str(match["client_order_id"])),
            )
            match = None
            reclaimed_external = True
        coid = str(match["client_order_id"]) if match is not None else coid or ex_id
    if not coid:
        return 0.0, 0.0, ""

    if ex_id:
        prior = conn.execute(
            """SELECT exchange_order_id FROM orders WHERE account_id=? AND mode=?
               AND symbol=? AND position_side=? AND client_order_id=?""",
            (account_id, mode, symbol, ps, coid),
        ).fetchone()
        if prior and prior[0] and prior[0] != ex_id:
            coid = f"external:{ex_id}"
    amount = parse_finite_float(ord_obj.get("amount"), 0.0)
    remaining_in = parse_opt_finite_float(ord_obj.get("remaining"))
    filled_raw = parse_opt_finite_float(ord_obj.get("filled"))
    if amount <= 0.0 and remaining_in is not None and remaining_in > 0.0:
        prior_filled = filled_raw if filled_raw is not None and filled_raw >= 0.0 else 0.0
        amount = remaining_in + prior_filled
    filled_in = (
        filled_raw
        if filled_raw is not None and filled_raw >= 0.0
        else (
            max(amount - remaining_in, 0.0)
            if (amount > 0.0 and remaining_in is not None and remaining_in >= 0.0)
            else 0.0
        )
    )
    new_status = map_ccxt_status(ord_obj.get("status"), filled_in, amount).value
    event_ts = parse_int_ts(ord_obj.get("lastUpdateTimestamp") or ord_obj.get("timestamp"), now_ms)

    existing = conn.execute(
        """
        SELECT status, filled, avg_price, owner, role, reduce_only, position_side,
               plan_id, exchange_order_id, sl_price, tp_price, expires_at_ms,
               protection_pending, event_ts_ms
        FROM orders WHERE account_id=? AND mode=?
            AND symbol=? AND position_side=? AND client_order_id = ?;
        """,
        (account_id, mode, symbol, ps, coid),
    ).fetchone()

    prev_filled = float(existing["filled"]) if existing is not None else 0.0
    final_filled = max(prev_filled, filled_in)
    final_status = new_status
    if existing is not None:
        old_st = str(existing["status"])
        old_ev_ts = int(existing["event_ts_ms"] or 0)
        old_rank = _STATUS_RANK.get(old_st, 0)
        new_rank = _STATUS_RANK.get(new_status, 0)
        if (
            old_rank > new_rank
            or (old_rank >= 6 and event_ts < old_ev_ts)
            or old_st == OrderStatus.FILLED.value
            or (amount > 0.0 and final_filled >= amount - 1e-12 and filled_in < prev_filled)
        ):
            final_status = old_st

    avg_in = parse_positive_float(ord_obj.get("average") or ord_obj.get("price"))
    if existing is not None:
        old_ev_ts = int(existing["event_ts_ms"] or 0)
        old_avg = float(existing["avg_price"]) if existing["avg_price"] is not None else None
        # Do not overwrite avg_price with stale lower-filled or older event
        if filled_in < prev_filled or (event_ts < old_ev_ts and old_avg is not None):
            avg_price = old_avg
        else:
            avg_price = avg_in if avg_in is not None else old_avg
        final_ev_ts = max(old_ev_ts, event_ts)
    else:
        avg_price = avg_in
        final_ev_ts = event_ts

    known_bot: set[str] = set()
    inf_owner, inf_role, inf_ro, inf_ps = infer_order_meta(
        ord_obj, known_bot_coids=known_bot, hedged=hedged
    )
    owner = str(existing["owner"]) if existing is not None else inf_owner
    role = str(existing["role"]) if existing is not None else inf_role
    reduce_only = int(existing["reduce_only"]) if existing is not None else (1 if inf_ro else 0)
    pos_side = str(existing["position_side"]) if existing is not None else inf_ps
    eff_plan = str(existing["plan_id"]) if (existing and existing["plan_id"]) else plan_id

    # Mark protection_pending=1 whenever a BOT ENTRY grows filled qty or reaches FILLED (P0.6)
    prev_prot = int(existing["protection_pending"]) if existing is not None else 0
    prot_pending = prev_prot
    became_filled = final_status == OrderStatus.FILLED.value and (
        existing is None or str(existing["status"]) != OrderStatus.FILLED.value
    )
    if owner == "BOT" and role == "ENTRY" and (final_filled > prev_filled + 1e-12 or became_filled):
        prot_pending = 1

    price_val = parse_opt_finite_float(ord_obj.get("price"))
    sl_val = (
        float(existing["sl_price"])
        if existing is not None and existing["sl_price"] is not None
        else parse_positive_float(ord_obj.get("stopLossPrice"))
    )
    tp_val = (
        float(existing["tp_price"])
        if existing is not None and existing["tp_price"] is not None
        else parse_positive_float(ord_obj.get("takeProfitPrice"))
    )
    exp_val = (
        int(existing["expires_at_ms"])
        if existing is not None and existing["expires_at_ms"] is not None
        else None
    )

    conn.execute(
        """
        INSERT INTO orders (
            client_order_id, account_id, mode, exchange_order_id, plan_id, symbol, side,
            order_type, owner, role, reduce_only, position_side, status,
            price, amount, filled, avg_price, sl_price, tp_price,
            expires_at_ms, protection_pending, event_ts_ms,
            created_at_ms, updated_at_ms, raw_error
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, '')
        ON CONFLICT(account_id,mode,symbol,position_side,client_order_id) DO UPDATE SET
            exchange_order_id = COALESCE(excluded.exchange_order_id, orders.exchange_order_id),
            plan_id = COALESCE(orders.plan_id, excluded.plan_id),
            status = excluded.status,
            filled = MAX(orders.filled, excluded.filled),
            avg_price = COALESCE(excluded.avg_price, orders.avg_price),
            protection_pending = MAX(orders.protection_pending, excluded.protection_pending),
            event_ts_ms = MAX(orders.event_ts_ms, excluded.event_ts_ms),
            updated_at_ms = excluded.updated_at_ms;
        """,
        (
            coid,
            account_id,
            mode,
            ex_id,
            eff_plan,
            str(ord_obj.get("symbol") or ""),
            str(ord_obj.get("side") or "buy").upper(),
            str(info.get("type") or ord_obj.get("type") or "limit").upper(),
            owner,
            role,
            reduce_only,
            pos_side,
            final_status,
            price_val,
            amount,
            final_filled,
            avg_price,
            sl_val,
            tp_val,
            exp_val,
            prot_pending,
            final_ev_ts,
            parse_int_ts(ord_obj.get("timestamp"), now_ms),
            now_ms,
        ),
    )
    eff_ex_id = ex_id or (
        str(existing["exchange_order_id"])
        if existing and existing["exchange_order_id"]
        else None
    )
    binding_changed = (
        reclaimed_external
        or (existing is None and (owner == "BOT" or eff_plan is not None))
        or (
            existing is not None
            and (
                str(existing["owner"]) != owner
                or (str(existing["plan_id"]) if existing["plan_id"] else None) != eff_plan
                or (
                    str(existing["exchange_order_id"])
                    if existing["exchange_order_id"]
                    else None
                )
                != eff_ex_id
            )
        )
    )
    if binding_changed and symbol:
        mark_fills_dirty_if_present_conn(
            conn,
            account_id=account_id,
            mode=mode,
            symbol=symbol,
            now_ms=now_ms,
        )
    return prev_filled, final_filled, coid


def clear_protection_pending(
    writer: DBWriter,
    *,
    client_order_id: str,
    account_id: str,
    mode: str,
    symbol: str,
    position_side: str,
) -> None:
    with writer.transaction() as conn:
        conn.execute(
            "UPDATE orders SET protection_pending = 0 WHERE account_id=? "
            "AND mode=? AND symbol=? AND position_side=? AND client_order_id = ?;",
            (account_id, mode, symbol, position_side, client_order_id),
        )


def list_protection_pending_entries(
    writer: DBWriter, *, account_id: str, mode: str
) -> list[sqlite3.Row]:
    return writer.fetchall(
        """
        SELECT client_order_id, symbol, side, position_side, filled, amount,
               sl_price, tp_price, plan_id
        FROM orders
        WHERE account_id = ? AND mode = ? AND owner = 'BOT' AND role = 'ENTRY'
          AND protection_pending = 1 AND (filled > 0 OR status = 'FILLED');
        """,
        (account_id, mode),
    )


def list_non_terminal_orders(writer: DBWriter, *, account_id: str, mode: str) -> list[sqlite3.Row]:
    """Return ALL non-terminal BOT orders (QUEUED/SUBMITTED/IN_FLIGHT/WORKING/PARTIALLY_FILLED)."""
    return writer.fetchall(
        """
        SELECT client_order_id, exchange_order_id, symbol, status, created_at_ms,
               filled, amount, side, position_side, sl_price, tp_price, plan_id, role
        FROM orders
        WHERE account_id = ? AND mode = ? AND owner = 'BOT'
          AND status IN ('QUEUED', 'IN_FLIGHT', 'SUBMITTED', 'WORKING', 'PARTIALLY_FILLED');
        """,
        (account_id, mode),
    )


def list_expired_bot_entries(
    writer: DBWriter,
    now_ms: int,
    *,
    account_id: str = "default",
    mode: str = "LIVE",
    cancelled_plans: frozenset[str] = _NO_CANCELLED_PLANS,
) -> list[tuple[str, str, str, float, str, float | None, float | None, str | None]]:
    """Only BOT entries whose TTL expired or whose source signal was cancelled."""
    rows = writer.fetchall(
        """
        SELECT client_order_id, exchange_order_id, symbol, filled, side,
               sl_price, tp_price, plan_id, expires_at_ms
        FROM orders
        WHERE account_id = ? AND mode = ?
          AND owner = 'BOT' AND role = 'ENTRY' AND reduce_only = 0
          AND status IN ('WORKING', 'PARTIALLY_FILLED', 'SUBMITTED', 'IN_FLIGHT')
          AND exchange_order_id IS NOT NULL;
        """,
        (account_id, mode),
    )
    out: list[tuple[str, str, str, float, str, float | None, float | None, str | None]] = []
    for r in rows:
        vals: dict[str, Any] = dict(r)
        raw_pid = str(vals["plan_id"]) if vals["plan_id"] is not None else None
        base_pid = raw_pid.split(":leg", 1)[0] if raw_pid is not None else None
        exp = int(vals["expires_at_ms"] or 0)
        if (
            (raw_pid is not None and raw_pid in cancelled_plans)
            or (base_pid is not None and base_pid in cancelled_plans)
            or 0 < exp <= now_ms
        ):
            out.append(
                (
                    str(vals["client_order_id"]),
                    str(vals["exchange_order_id"]),
                    str(vals["symbol"]),
                    float(vals["filled"]),
                    str(vals["side"]),
                    float(vals["sl_price"]) if vals["sl_price"] is not None else None,
                    float(vals["tp_price"]) if vals["tp_price"] is not None else None,
                    raw_pid,
                )
            )
    return out


def update_order_status(
    writer: DBWriter,
    *,
    client_order_id: str,
    status: OrderStatus,
    now_ms: int,
    raw_error: str = "",
    account_id: str,
    mode: str,
    symbol: str,
    position_side: str,
) -> None:
    with writer.transaction() as conn:
        row = conn.execute(
            "SELECT status FROM orders "
            "WHERE account_id=? AND mode=? AND symbol=? AND position_side=? AND client_order_id=?;",
            (account_id, mode, symbol, position_side, client_order_id),
        ).fetchone()
        new_status = status.value
        if row is not None and _STATUS_RANK.get(str(row["status"]), 0) > _STATUS_RANK.get(
            new_status, 0
        ):
            new_status = str(row["status"])
        conn.execute(
            """
            UPDATE orders
            SET status = ?, raw_error = ?, updated_at_ms = ?
            WHERE account_id=? AND mode=? AND symbol=? AND position_side=? AND client_order_id = ?;
            """,
            (
                new_status,
                raw_error,
                now_ms,
                account_id,
                mode,
                symbol,
                position_side,
                client_order_id,
            ),
        )


def update_consumed_plan(
    writer: DBWriter,
    *,
    plan_id: str,
    status: str,
    reason: str,
    ts_ms: int,
    account_id: str = "default",
    mode: str = "LIVE",
) -> None:
    with writer.transaction() as conn:
        conn.execute(
            """
            INSERT INTO consumed_plans (plan_id, account_id, mode, status, reason, ts_ms)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(account_id,mode,plan_id) DO UPDATE SET
                status = excluded.status,
                reason = excluded.reason,
                ts_ms = excluded.ts_ms;
            """,
            (plan_id, account_id, mode, status, reason, ts_ms),
        )


def record_fills_batch(
    writer: DBWriter,
    fills: Sequence[
        tuple[str, str | None, str | None, str, str, str, float, float, float | None, str, int]
    ],
    *,
    account_id: str,
    mode: str,
    symbol: str,
) -> int:
    """Persist validated fills, enrich missing fee/clientOrderId idempotently, and mark dirty."""
    if not fills:
        return 0
    changed = 0
    last_ts = 0
    with writer.transaction() as conn:
        for (
            fill_id,
            coid,
            ex_id,
            sym,
            ps,
            side,
            price,
            amount,
            fee,
            fee_currency,
            ts_ms,
        ) in fills:
            cur = conn.execute(
                """
                INSERT OR IGNORE INTO fills (
                    fill_id, account_id, mode, client_order_id, exchange_order_id,
                    symbol, position_side, side, price, amount, fee, fee_currency, ts_ms
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                """,
                (
                    fill_id,
                    account_id,
                    mode,
                    coid,
                    ex_id,
                    sym,
                    ps,
                    side.upper(),
                    price,
                    amount,
                    fee,
                    fee_currency,
                    ts_ms,
                ),
            )
            if cur.rowcount == 1:
                changed += 1
                last_ts = max(last_ts, ts_ms)
            else:
                upd = conn.execute(
                    """
                    UPDATE fills
                    SET fee = CASE WHEN fee IS NULL AND ? IS NOT NULL THEN ? ELSE fee END,
                        fee_currency = CASE
                            WHEN (fee IS NULL OR fee_currency = 'UNKNOWN')
                                 AND ? <> 'UNKNOWN' THEN ?
                            ELSE fee_currency
                        END,
                        client_order_id = COALESCE(client_order_id, ?)
                    WHERE account_id = ? AND mode = ? AND symbol = ? AND position_side = ?
                      AND fill_id = ?
                      AND (
                          (fee IS NULL AND ? IS NOT NULL)
                          OR (fee_currency = 'UNKNOWN' AND ? <> 'UNKNOWN')
                          OR (client_order_id IS NULL AND ? IS NOT NULL)
                      );
                    """,
                    (
                        fee,
                        fee,
                        fee_currency,
                        fee_currency,
                        coid,
                        account_id,
                        mode,
                        sym,
                        ps,
                        fill_id,
                        fee,
                        fee_currency,
                        coid,
                    ),
                )
                if upd.rowcount == 1:
                    changed += 1
                    last_ts = max(last_ts, ts_ms)
        if changed > 0:
            conn.execute(
                """INSERT INTO fills_cursor(
                    account_id,mode,symbol,last_ts_ms,pnl_dirty,updated_at_ms
                )
                VALUES (?,?,?,0,1,?) ON CONFLICT(account_id,mode,symbol)
                DO UPDATE SET pnl_dirty=1,
                              updated_at_ms=MAX(
                                  fills_cursor.updated_at_ms, excluded.updated_at_ms
                              )""",
                (account_id, mode, symbol, last_ts),
            )
    return changed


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
    fee: float | None,
    fee_currency: str,
    ts_ms: int,
    account_id: str = "default",
    mode: str = "LIVE",
    position_side: str = "BOTH",
) -> bool:
    return (
        record_fills_batch(
            writer,
            [
                (
                    fill_id,
                    client_order_id,
                    exchange_order_id,
                    symbol,
                    position_side,
                    side,
                    price,
                    amount,
                    fee,
                    fee_currency,
                    ts_ms,
                )
            ],
            account_id=account_id,
            mode=mode,
            symbol=symbol,
        )
        == 1
    )


def record_closed_trade_conn(
    conn: sqlite3.Connection,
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
    account_id: str = "default",
    mode: str = "LIVE",
    position_side: str = "BOTH",
    fee_currency: str = "USDT",
    fee_incomplete: bool = False,
    close_origin: str = "BOT",
) -> bool:
    gross = (
        (exit_price - entry_price) * amount
        if side.upper() in ("LONG", "BUY")
        else (entry_price - exit_price) * amount
    )
    net = gross - fee_total
    cur = conn.execute(
        """
        INSERT OR IGNORE INTO trades_pnl (
            trade_id, account_id, mode, plan_id, symbol, position_side, side,
            entry_price, exit_price, amount, gross_pnl, fee_total,
            fee_currency, fee_incomplete, close_origin, net_pnl,
            opened_at_ms, closed_at_ms
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
        """,
        (
            trade_id,
            account_id,
            mode,
            plan_id,
            symbol,
            position_side,
            "LONG" if side.upper() in ("LONG", "BUY") else "SHORT",
            entry_price,
            exit_price,
            amount,
            gross,
            fee_total,
            fee_currency,
            1 if fee_incomplete else 0,
            close_origin,
            net,
            opened_at_ms,
            closed_at_ms,
        ),
    )
    if cur.rowcount == 1 and cur.lastrowid is not None:
        enrich_closed_trade(conn, cur.lastrowid)
    return cur.rowcount == 1


def write_executor_heartbeat(
    writer: DBWriter,
    *,
    updated_at_ms: int,
    mode: str,
    reconciled: bool,
    last_reconcile_ms: int,
    ws_orders_ok: bool,
    ws_positions_ok: bool,
    position_mode_synced: bool,
    free_balance_usdt: float,
    last_error: str = "",
    account_id: str = "default",
    auth_locked: bool = False,
    balance_updated_ms: int = 0,
    entry_allowed: bool = False,
    block_reason: str = "",
) -> None:
    with writer.transaction() as conn:
        conn.execute(
            """
            INSERT OR REPLACE INTO executor_heartbeat (
                id, account_id, updated_at_ms, mode, entry_allowed, block_reason,
                reconciled, last_reconcile_ms, ws_orders_ok, ws_positions_ok,
                position_mode_synced, auth_locked, free_balance_usdt,
                balance_updated_ms, last_error, schema_version, balance_age_ms
            ) VALUES (1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
            """,
            (
                account_id,
                updated_at_ms,
                mode,
                1 if entry_allowed else 0,
                block_reason[:120],
                1 if reconciled else 0,
                last_reconcile_ms,
                1 if ws_orders_ok else 0,
                1 if ws_positions_ok else 0,
                1 if position_mode_synced else 0,
                1 if auth_locked else 0,
                free_balance_usdt,
                balance_updated_ms,
                last_error[:500],
                conn.execute("PRAGMA user_version").fetchone()[0],
                max(0, updated_at_ms - balance_updated_ms) if balance_updated_ms else None,
            ),
        )


def record_oms_event(
    writer: DBWriter,
    *,
    severity: str,
    event_type: str,
    symbol: str,
    message: str,
    now_ms: int,
    account_id: str = "default",
    mode: str = "LIVE",
) -> None:
    with writer.transaction() as conn:
        conn.execute(
            """
            INSERT INTO oms_events (
                account_id, mode, severity, event_type, symbol, message, created_at_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?);
            """,
            (account_id, mode, severity, event_type, symbol, message[:1000], now_ms),
        )
