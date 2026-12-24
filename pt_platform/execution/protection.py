"""Match exchange protection to persisted order IDs within one account/side/plan."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Literal

from pt_platform.storage.execution_store import infer_order_meta, parse_positive_float

Kind = Literal["STOP_MARKET", "TAKE_PROFIT_MARKET"]


def exchange_ids(order: dict[str, Any]) -> tuple[str, str]:
    raw_info = order.get("info")
    info = raw_info if isinstance(raw_info, dict) else {}
    oid = str(order.get("id") or info.get("orderId") or "")
    trigger = str(info.get("triggerOrderId") or order.get("triggerOrderId") or "")
    return oid, "" if trigger == "0" else trigger


@dataclass(frozen=True)
class Coverage:
    valid: bool
    owned: tuple[str, ...]
    foreign: bool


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
) -> Coverage:
    owned: list[str] = []
    valid = False
    foreign = False
    for order in orders:
        raw_info = order.get("info")
        if raw_info is not None and not isinstance(raw_info, dict):
            if order.get("symbol") == symbol and str(order.get("side")).lower() == close_side:
                foreign = True
            continue
        info = raw_info or {}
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
        stop = next(
            (
                v
                for raw in (
                    info.get("stopPrice"),
                    order.get(trigger_key),
                    order.get("stopPrice"),
                    order.get("triggerPrice"),
                )
                if (v := parse_positive_float(raw)) is not None
            ),
            None,
        )
        remaining = order.get("remaining")
        amount = parse_positive_float(
            remaining
            if remaining is not None
            else info.get("origQty") or info.get("quantity") or order.get("amount") or 0
        )
        raw_status = order.get("status")
        status = raw_status.strip().lower() if isinstance(raw_status, str) else ""
        valid = (
            reducing
            and stop == price
            and amount == qty
            and status == "open"
        )
    return Coverage(len(owned) == 1 and valid, tuple(owned), foreign)
