"""Match exchange protection to persisted order IDs within one account/side/plan."""

from __future__ import annotations

import math
from collections.abc import Callable
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Literal, cast

from pt_platform.storage.db import DBWriter
from pt_platform.storage.execution_store import (
    infer_order_meta,
    parse_opt_finite_float,
    parse_positive_float,
)

Kind = Literal["STOP_MARKET", "TAKE_PROFIT_MARKET"]


def _as_str_dict(value: object) -> dict[str, object]:
    return cast(dict[str, object], value) if isinstance(value, dict) else {}


def exchange_ids(order: dict[str, Any]) -> tuple[str, str]:
    info = _as_str_dict(order.get("info"))
    oid = str(order.get("id") or info.get("orderId") or "")
    trigger = str(info.get("triggerOrderId") or order.get("triggerOrderId") or "")
    return oid, "" if trigger == "0" else trigger


@dataclass(frozen=True)
class Coverage:
    valid: bool
    owned: tuple[str, ...]
    foreign: bool
    verified_price: float | None = None


def inspect_coverage(
    orders: list[dict[str, Any]],
    *,
    symbol: str,
    position_side: str,
    close_side: str,
    kind: Kind,
    price: float,
    qty: float,
    known_ids: set[str],
    entry_ids: set[str],
    working_type: str | None = "MARK_PRICE",
    require_working_type: bool = True,
) -> Coverage:
    owned: list[str] = []
    verified_price = None
    foreign = False
    for order in orders:
        raw_info: object = order.get("info")
        if raw_info is not None and not isinstance(raw_info, dict):
            if order.get("symbol") == symbol and str(order.get("side")).lower() == close_side:
                foreign = True
            continue
        info = cast(dict[str, object], raw_info) if isinstance(raw_info, dict) else {}
        if (
            order.get("symbol") != symbol
            or str(order.get("side") or info.get("side")).lower() != close_side
        ):
            continue
        if str(info.get("type") or order.get("type")).upper() != kind:
            continue
        raw_ps = str(
            info.get("positionSide") or info.get("ps") or order.get("positionSide") or ""
        ).upper()
        expected_side = "LONG" if close_side == "sell" else "SHORT"
        if position_side == "BOTH" and raw_ps and raw_ps not in ("BOTH", expected_side):
            foreign = True
            continue
        if position_side != "BOTH" and raw_ps and raw_ps != position_side:
            continue
        _, _, reducing, _ = infer_order_meta(
            order, known_bot_coids=set(), hedged=position_side != "BOTH"
        )
        oid, trigger = exchange_ids(order)
        if (
            not oid
            or (position_side != "BOTH" and not raw_ps)
            or not (oid in known_ids or trigger in known_ids or trigger in entry_ids)
        ):
            foreign = True
            continue
        owned.append(oid)
        trigger_key = "stopLossPrice" if kind == "STOP_MARKET" else "takeProfitPrice"
        candidates: tuple[object, ...] = (
            info.get("stopPrice"),
            order.get(trigger_key),
            order.get("stopPrice"),
            order.get("triggerPrice"),
        )
        stop = next(
            (v for raw in candidates if (v := parse_positive_float(raw)) is not None),
            None,
        )
        remaining = order.get("remaining")
        if remaining is not None:
            amount = parse_positive_float(remaining)
        else:
            orig = parse_positive_float(
                info.get("origQty") or info.get("quantity") or order.get("amount")
            )
            raw_filled: object = (
                order.get("filled")
                if order.get("filled") is not None
                else info.get("executedQty")
            )
            filled = parse_opt_finite_float(raw_filled)
            if orig is not None and filled is not None and filled >= 0.0:
                rem = orig - filled
                amount = rem if math.isfinite(rem) and rem > 0.0 else None
            else:
                amount = None
        raw_wt: object = info.get("workingType")
        if raw_wt is None:
            raw_wt = order.get("workingType")
        if working_type is not None:
            if raw_wt is None:
                wt_ok = not require_working_type
            elif isinstance(raw_wt, str):
                wt_ok = raw_wt.strip().upper() == working_type.upper()
            else:
                wt_ok = False
        else:
            wt_ok = True
        raw_status = order.get("status")
        status = raw_status.strip().lower() if isinstance(raw_status, str) else ""
        if reducing and amount == qty and status == "open" and wt_ok:
            verified_price = stop
    if len(owned) != 1:
        verified_price = None
    return Coverage(verified_price == price, tuple(owned), foreign, verified_price)


@dataclass
class StopRisk:
    """Bound adverse price movement in quote currency for one owned position cycle."""

    writer: DBWriter
    scope: tuple[str, str, str, str, str]
    entry: float
    qty: float
    sign: int
    ceiling: Decimal

    def money(self, stop: float) -> Decimal:
        if parse_positive_float(stop) is None:
            raise ValueError("Invalid stop price")
        adverse = (Decimal(str(self.entry)) - Decimal(str(stop))) * self.sign
        return max(Decimal(0), adverse) * Decimal(str(self.qty))

    def confirm(self, stop: float) -> None:
        risk = self.money(stop)
        if risk > self.ceiling:
            raise ValueError("R-46: stop would increase confirmed monetary risk")
        base_pid = self.scope[4].split(":leg", 1)[0]
        cursor = self.writer.execute(
            """UPDATE orders SET confirmed_money_risk=?,sl_price=?
               WHERE account_id=? AND mode=? AND symbol=? AND position_side=?
                 AND (plan_id=? OR plan_id LIKE ?)
                 AND role='ENTRY' AND owner='BOT'""",
            (str(risk), stop, *self.scope[:4], base_pid, f"{base_pid}:leg%"),
        )
        if not cursor.rowcount:
            raise ValueError("Missing BOT entry for confirmed stop")
        self.ceiling = risk


def load_stop_risk(
    writer: DBWriter,
    scope: tuple[str, str, str, str, str],
    position_entry: float | None,
    qty: float,
    sign: int,
    format_stop: Callable[[float, float], float],
) -> StopRisk:
    base_pid = scope[4].split(":leg", 1)[0]
    rows = writer.fetchall(
        """SELECT o.confirmed_money_risk, o.sl_price, o.avg_price,
                  SUM(f.price * f.amount) / SUM(f.amount) AS fill_avg
           FROM orders o JOIN fills f USING(account_id, mode, symbol, position_side)
           WHERE o.account_id=? AND o.mode=? AND o.symbol=? AND o.position_side=?
             AND (o.plan_id=? OR o.plan_id LIKE ?) AND o.role='ENTRY' AND o.owner='BOT'
             AND (o.exchange_order_id=f.exchange_order_id OR
                  ((f.exchange_order_id IS NULL OR o.exchange_order_id IS NULL)
                   AND o.client_order_id=f.client_order_id))
           GROUP BY o.client_order_id""",
        (*scope[:4], base_pid, f"{base_pid}:leg%"),
    )
    if not rows:
        raise ValueError("Missing linked entry fills for stop risk")
    entry = position_entry or parse_positive_float(rows[0]["avg_price"])
    if entry is None:
        entry = parse_positive_float(rows[0]["fill_avg"])
    if entry is None or parse_positive_float(qty) is None:
        raise ValueError("Missing position basis for stop risk")
    guard = StopRisk(writer, scope, entry, qty, sign, Decimal(0))
    limits = [
        Decimal(str(row["confirmed_money_risk"])) for row in rows
        if row["confirmed_money_risk"] is not None
    ]
    if any(not limit.is_finite() or limit < 0 for limit in limits):
        raise ValueError("Invalid confirmed stop risk")
    guard.ceiling = (
        min(limits) if limits else guard.money(format_stop(float(rows[0]["sl_price"]), entry))
    )
    return guard
