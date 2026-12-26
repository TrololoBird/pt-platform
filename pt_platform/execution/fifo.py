"""FIFO lot accounting and transactional realized PnL reconstruction."""

import logging
import math
from collections import deque
from dataclasses import dataclass
from typing import Any

from pt_platform.storage.db import DBWriter
from pt_platform.storage.execution_store import record_closed_trade_conn

LOGGER = logging.getLogger("pt_platform.execution.fifo")


@dataclass
class _OpenLot:
    side: str  # "LONG" or "SHORT"
    qty: float
    price: float
    fee_per_unit: float
    opened_at_ms: int
    plan_id: str | None
    fee_currency: str
    fee_incomplete: bool
    bot_entry: bool


def reconstruct_trades_pnl_from_fills(
    writer: DBWriter,
    symbol: str,
    *,
    account_id: str = "default",
    mode: str = "LIVE",
) -> int:
    """Atomically rebuild FIFO closed-trade PnL strictly scoped to (account_id, mode, symbol)."""
    rows = writer.fetchall_tuples(
        """
        SELECT f.fill_id, f.position_side, f.side, f.price, f.amount,
               f.fee, f.fee_currency, f.ts_ms,
               COALESCE(o2.plan_id, o1.plan_id) AS plan_id,
               COALESCE(o2.owner, o1.owner, 'EXTERNAL') AS owner,
               COALESCE(o2.role, o1.role) AS role
        FROM fills f
        LEFT JOIN orders o2
               ON o2.account_id = f.account_id AND o2.mode = f.mode AND o2.symbol = f.symbol
              AND o2.position_side = f.position_side
              AND o2.exchange_order_id IS NOT NULL AND o2.exchange_order_id <> ''
              AND o2.exchange_order_id = f.exchange_order_id
        LEFT JOIN orders o1
               ON o1.account_id = f.account_id AND o1.mode = f.mode AND o1.symbol = f.symbol
              AND o1.position_side = f.position_side
              AND o2.client_order_id IS NULL
              AND (f.exchange_order_id IS NULL OR o1.exchange_order_id IS NULL)
              AND f.client_order_id IS NOT NULL
              AND o1.client_order_id = f.client_order_id
        WHERE f.account_id = ? AND f.mode = ? AND f.symbol = ?
        ORDER BY f.ts_ms,
                 f.position_side,
                 length(COALESCE(f.exchange_order_id, '')),
                 COALESCE(f.exchange_order_id, ''),
                 length(f.fill_id),
                 f.fill_id;
        """,
        (account_id, mode, symbol),
    )

    if ":" in symbol:
        quote_ccy = symbol.split(":")[-1].upper()
    elif "/" in symbol:
        quote_ccy = symbol.split("/")[-1].upper()
    else:
        quote_ccy = "USDT"
    valid_fee_ccys = {quote_ccy}
    lots_by_ps: dict[str, deque[_OpenLot]] = {}
    closed_records: list[
        tuple[str, str | None, str, str, float, float, float, float, str, bool, str, int, int]
    ] = []

    _exit_roles = frozenset({"SL", "TP", "TP1", "EXIT", "EMERGENCY"})

    def _order_same_ts_bucket(
        bucket: list[tuple[Any, ...]],
        existing_lots: deque[_OpenLot] | None,
    ) -> list[tuple[Any, ...]]:
        """Process exits closing already-open lots before entries, and same-ms entry before SL."""
        if len(bucket) <= 1:
            return bucket
        open_side = existing_lots[0].side if existing_lots else None
        closing_exits: list[tuple[Any, ...]] = []
        entries: list[tuple[Any, ...]] = []
        remaining_exits: list[tuple[Any, ...]] = []
        others: list[tuple[Any, ...]] = []
        for row in bucket:
            role_str = str(row[10] or "").upper()
            side_str = str(row[2] or "").upper()
            fill_d = "LONG" if side_str == "BUY" else "SHORT"
            if role_str in _exit_roles:
                if open_side is not None and fill_d != open_side:
                    closing_exits.append(row)
                else:
                    remaining_exits.append(row)
            elif role_str == "ENTRY":
                entries.append(row)
            else:
                others.append(row)
        return [*closing_exits, *entries, *remaining_exits, *others]

    n_rows = len(rows)
    row_idx = 0
    while row_idx < n_rows:
        ts_key = int(rows[row_idx][7])
        ps_key = str(rows[row_idx][1] or "BOTH")
        end = row_idx + 1
        while (
            end < n_rows
            and int(rows[end][7]) == ts_key
            and str(rows[end][1] or "BOTH") == ps_key
        ):
            end += 1
        bucket_rows = _order_same_ts_bucket(rows[row_idx:end], lots_by_ps.get(ps_key))
        row_idx = end
        for (
            raw_fill_id,
            raw_ps,
            raw_side,
            raw_price,
            raw_amount,
            raw_fee,
            raw_fee_ccy,
            raw_ts_ms,
            raw_plan_id,
            raw_owner,
            raw_role,
        ) in bucket_rows:
            fill_id = str(raw_fill_id)
            ps = str(raw_ps or "BOTH")
            side_raw = str(raw_side or "").upper()
            if side_raw not in ("BUY", "SELL"):
                LOGGER.warning(
                    "Skipping fill %s on %s with invalid side %r", fill_id, symbol, side_raw
                )
                continue
            fill_dir = "LONG" if side_raw == "BUY" else "SHORT"
            qty = float(raw_amount)
            price = float(raw_price)
            fee_missing = raw_fee is None
            fee = 0.0 if fee_missing else float(raw_fee)
            raw_ccy = str(raw_fee_ccy or "").strip().upper()
            fee_ccy = raw_ccy if raw_ccy else "UNKNOWN"
            ts_ms = int(raw_ts_ms)
            plan_id = str(raw_plan_id) if raw_plan_id is not None else None
            is_bot = str(raw_owner) == "BOT"
            if (
                not math.isfinite(qty)
                or not math.isfinite(price)
                or not math.isfinite(fee)
                or qty <= 0.0
                or price <= 0.0
            ):
                LOGGER.warning(
                    "Skipping fill %s on %s with non-finite/invalid qty=%r price=%r fee=%r",
                    fill_id,
                    symbol,
                    qty,
                    price,
                    raw_fee,
                )
                continue
            fee_in_quote = (not fee_missing) and (fee_ccy in valid_fee_ccys)
            fee_per_unit = (fee / qty) if fee_in_quote else 0.0
            # Exact zero-fee sentinel from raw exchange fill (not a computed float equality).
            fee_incomplete = fee_missing or ((fee != 0.0) and (not fee_in_quote))  # NOSONAR
            lots = lots_by_ps.setdefault(ps, deque())

            # Consume every lot in FIFO order, but report only bot entries.
            remaining = qty
            match_idx = 0
            while remaining > 1e-12 and lots and lots[0].side != fill_dir:
                lot = lots[0]
                closed_qty = min(remaining, lot.qty)
                total_fee = closed_qty * (lot.fee_per_unit + fee_per_unit)
                trade_id = f"{account_id}_{mode}_{symbol}_{ps}_{fill_id}_{match_idx}"
                close_origin = "BOT" if is_bot else "EXTERNAL"
                if lot.fee_incomplete:
                    trade_fee_ccy = lot.fee_currency
                elif fee_incomplete or (fee != 0.0 and fee_ccy != "UNKNOWN"):
                    trade_fee_ccy = fee_ccy
                elif lot.fee_currency != "UNKNOWN":
                    trade_fee_ccy = lot.fee_currency
                else:
                    trade_fee_ccy = quote_ccy
                if lot.bot_entry:
                    closed_records.append(
                        (
                            trade_id,
                            lot.plan_id,
                            ps,
                            lot.side,
                            lot.price,
                            price,
                            closed_qty,
                            total_fee,
                            trade_fee_ccy,
                            lot.fee_incomplete or fee_incomplete,
                            close_origin,
                            lot.opened_at_ms,
                            ts_ms,
                        )
                    )
                lot.qty -= closed_qty
                remaining -= closed_qty
                match_idx += 1
                if lot.qty <= 1e-12:
                    lots.popleft()

            if remaining > 1e-12:
                lots.append(
                    _OpenLot(
                        side=fill_dir,
                        bot_entry=is_bot and raw_role == "ENTRY",
                        qty=remaining,
                        price=price,
                        fee_per_unit=fee_per_unit,
                        fee_currency=fee_ccy,
                        fee_incomplete=fee_incomplete,
                        opened_at_ms=ts_ms,
                        plan_id=plan_id,
                    )
                )

    written = 0
    with writer.transaction() as conn:
        conn.execute(
            "DELETE FROM trades_pnl WHERE account_id = ? AND mode = ? AND symbol = ?;",
            (account_id, mode, symbol),
        )
        for (
            trade_id,
            plan_id,
            ps,
            side,
            ep,
            xp,
            amt,
            fee_tot,
            f_ccy,
            f_inc,
            c_orig,
            open_ms,
            close_ms,
        ) in closed_records:
            if record_closed_trade_conn(
                conn,
                trade_id=trade_id,
                plan_id=plan_id,
                symbol=symbol,
                position_side=ps,
                side=side,
                entry_price=ep,
                exit_price=xp,
                amount=amt,
                fee_total=fee_tot,
                fee_currency=f_ccy,
                fee_incomplete=f_inc,
                close_origin=c_orig,
                opened_at_ms=open_ms,
                closed_at_ms=close_ms,
                account_id=account_id,
                mode=mode,
            ):
                written += 1
        conn.execute(
            "UPDATE fills_cursor SET pnl_dirty=0 WHERE account_id=? AND mode=? AND symbol=?",
            (account_id, mode, symbol),
        )
    return written
