"""Position protection verification, repair, and emergency close for BingX OMS."""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from typing import Any, Literal, Protocol

from pt_platform.execution.store import (
    infer_order_meta,
    position_side_from_ccxt,
    upsert_order_conn,
)
from pt_platform.storage.db import DBWriter

LOGGER = logging.getLogger("pt_platform.execution.protection")


class ProtectionGatewayProtocol(Protocol):
    hedged: bool

    async def place_protection_order(
        self,
        *,
        symbol: str,
        close_side: Literal["buy", "sell"],
        kind: Literal["STOP_MARKET", "TAKE_PROFIT_MARKET"],
        amount: float,
        trigger_price: float,
        client_order_id: str,
    ) -> dict[str, Any]: ...
    async def emergency_close_position(
        self,
        *,
        symbol: str,
        close_side: Literal["buy", "sell"],
        amount: float,
        client_order_id: str,
    ) -> dict[str, Any]: ...
    async def cancel_order(self, order_id: str, symbol: str) -> dict[str, Any]: ...
    async def fetch_open_orders(self, symbol: str | None = None) -> list[dict[str, Any]]: ...
    async def fetch_positions(self, symbols: list[str] | None = None) -> list[dict[str, Any]]: ...


def _extract_trigger_price(ord_obj: dict[str, Any], *, is_sl: bool) -> float:
    raw_info = ord_obj.get("info")
    info: dict[str, Any] = raw_info if isinstance(raw_info, dict) else {}
    raw = ord_obj.get("stopLossPrice") if is_sl else ord_obj.get("takeProfitPrice")
    if raw is None:
        raw = ord_obj.get("triggerPrice") or ord_obj.get("stopPrice") or info.get("stopPrice")
    return float(raw or 0.0)


def _make_prot_coid(plan_id: str, suffix: str) -> str:
    clean = plan_id.replace("-", "")[:20]
    return f"pt_{clean}_{suffix}"[:36]


async def verify_or_repair_protection_impl(
    *,
    writer: DBWriter,
    gw: ProtectionGatewayProtocol,
    emit_p0: Callable[[str, str, str], None],
    symbol: str,
    direction: Literal["LONG", "SHORT"],
    expected_qty: float,
    sl_price: float,
    tp_price: float,
    plan_id: str,
) -> bool:
    """Verify SL/TP matches (symbol, position_side), reduceOnly, price, and qty; else repair."""
    target_ps = direction if gw.hedged else "BOTH"
    positions = await gw.fetch_positions([symbol])
    pos_amt = 0.0
    for p in positions:
        if str(p.get("symbol")) != symbol:
            continue
        ps = position_side_from_ccxt(p, hedged=gw.hedged)
        p_side = str(p.get("side") or "").upper()
        if ps == target_ps or (target_ps == "BOTH" and p_side == direction):
            pos_amt += abs(float(p.get("contracts") or p.get("amount") or 0.0))
    target_qty = pos_amt if pos_amt > 0.0 else expected_qty
    if target_qty <= 0.0:
        return True

    open_orders = await gw.fetch_open_orders(symbol)
    close_side_up = "SELL" if direction == "LONG" else "BUY"
    sl_qty = 0.0
    tp_qty = 0.0
    sl_price_ok = True
    tp_price_ok = True
    stale_prot_ids: list[str] = []

    for o in open_orders:
        _own, role, reduce_only, ps = infer_order_meta(o)
        o_side = str(o.get("side") or "").upper()
        if not reduce_only or role not in ("SL", "TP"):
            continue
        if ps != target_ps and not (target_ps == "BOTH" and ps == "BOTH"):
            continue
        if o_side != close_side_up:
            continue
        amt = float(o.get("remaining") or o.get("amount") or 0.0)
        oid = str(o.get("id") or "")
        if role == "SL":
            trig = _extract_trigger_price(o, is_sl=True)
            if trig <= 0.0 or abs(trig - sl_price) / max(sl_price, 1e-9) > 0.003:
                sl_price_ok = False
            sl_qty += amt
            if oid:
                stale_prot_ids.append(oid)
        elif role == "TP":
            trig = _extract_trigger_price(o, is_sl=False)
            if trig <= 0.0 or abs(trig - tp_price) / max(tp_price, 1e-9) > 0.003:
                tp_price_ok = False
            tp_qty += amt
            if oid:
                stale_prot_ids.append(oid)

    tol = max(target_qty * 0.01, 1e-8)
    if (
        sl_price_ok
        and tp_price_ok
        and abs(sl_qty - target_qty) <= tol
        and abs(tp_qty - target_qty) <= tol
    ):
        return True

    close_side: Literal["buy", "sell"] = "sell" if direction == "LONG" else "buy"
    for oid in stale_prot_ids:
        try:
            await gw.cancel_order(oid, symbol)
        except Exception as exc:
            LOGGER.warning("Cancel stale protection %s failed: %s", oid, exc)

    now_ms = int(time.time() * 1000)
    try:
        sl_coid = _make_prot_coid(plan_id, f"sl{now_ms % 10000}")
        tp_coid = _make_prot_coid(plan_id, f"tp{now_ms % 10000}")
        sl_resp = await gw.place_protection_order(
            symbol=symbol,
            close_side=close_side,
            kind="STOP_MARKET",
            amount=target_qty,
            trigger_price=sl_price,
            client_order_id=sl_coid,
        )
        tp_resp = await gw.place_protection_order(
            symbol=symbol,
            close_side=close_side,
            kind="TAKE_PROFIT_MARKET",
            amount=target_qty,
            trigger_price=tp_price,
            client_order_id=tp_coid,
        )
        with writer.transaction() as conn:
            for resp_obj, role_tag in ((sl_resp, "SL"), (tp_resp, "TP")):
                if resp_obj.get("clientOrderId") or resp_obj.get("id"):
                    upsert_order_conn(conn, resp_obj, plan_id=plan_id, now_ms=now_ms)
                    c_id = str(resp_obj.get("clientOrderId") or resp_obj.get("id"))
                    conn.execute(
                        "UPDATE orders SET owner='BOT', role=?, reduce_only=1, "
                        "position_side=? WHERE client_order_id=?;",
                        (role_tag, target_ps, c_id),
                    )
        return True
    except Exception as exc:
        emit_p0(
            f"Protection repair failed on {symbol} (qty={target_qty}): {exc}. Emergency close!",
            "PROTECTION_REPAIR_FAILED",
            symbol,
        )
        try:
            await gw.emergency_close_position(
                symbol=symbol,
                close_side=close_side,
                amount=target_qty,
                client_order_id=_make_prot_coid(plan_id, "emg"),
            )
        except Exception as close_exc:
            emit_p0(
                f"EMERGENCY CLOSE FAILED on {symbol}: {close_exc}",
                "EMERGENCY_CLOSE_FAILED",
                symbol,
            )
        return False
