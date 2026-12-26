"""Match exchange protection to persisted order IDs within one account/side/plan."""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Any, Literal, cast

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
    valid = False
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
        valid = (
            reducing
            and stop == price
            and amount == qty
            and status == "open"
            and wt_ok
        )
    return Coverage(len(owned) == 1 and valid, tuple(owned), foreign)
