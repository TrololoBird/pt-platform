"""Fail-closed automatic Profile admission and durable intraday slot accounting."""

from __future__ import annotations

import math
from typing import cast

from pt_platform.core.json_codec import JSONDecodeError, loads
from pt_platform.core.types import TradePlan
from pt_platform.storage.db import DBWriter

_SETUP_TYPES = (
    "PURE_BASE",
    "BASE_PLUS_BASE",
    "BASE_ON_BASE",
    "BASE_IN_BASE",
    "RANGE",
    "SETUP2_RANGE",
    "TRAP",
    "DOUBLE_TRAP",
    "PP",
)
_TARGET_SOURCES = ("SAME_TF_POC", "HTF_POC", "RANGE_EDGE", "RANGE_BOUNDARY", "PP")


def profile_rejection(plan: TradePlan) -> str:
    if plan.strategy != "profile_strategy":
        return "PROFILE_ONLY"
    if (
        plan.tf not in ("15m", "1h", "4h", "1d")
        or plan.entry_mode != "POST_ONLY"
        or plan.direction not in ("LONG", "SHORT")
    ):
        return "INVALID_PROFILE_ENTRY"
    try:
        raw_meta: object = loads(plan.meta_json)
    except JSONDecodeError, TypeError:
        return "INVALID_PROFILE_METADATA"
    if not isinstance(raw_meta, dict):
        return "INVALID_PROFILE_METADATA"
    meta = cast(dict[str, object], raw_meta)
    if (
        meta.get("policy_version") != "profile-2026"
        or meta.get("setup_class") != "AUTO_LIMIT"
        or meta.get("entry_origin") not in ("FRVP_POC", "PP", "RANGE_EDGE", "RANGE_BOUNDARY")
        or meta.get("setup_type") not in _SETUP_TYPES
        or meta.get("target_source") not in _TARGET_SOURCES
    ):
        return "INVALID_PROFILE_METADATA"
    max_scale = 0.5 if plan.tf in ("15m", "1h") else 1.0
    raw_scale = meta.get("risk_scale")
    if (
        isinstance(raw_scale, bool)
        or not isinstance(raw_scale, (int, float))
        or not math.isfinite(float(raw_scale))
        or raw_scale <= 0.0
        or float(raw_scale) > max_scale + 1e-9
        or abs(float(raw_scale) - plan.risk_scale) > 1e-9
    ):
        return "INVALID_PROFILE_RISK_SCALE"
    return ""


def intraday_occupied(writer: DBWriter, *, account_id: str, mode: str) -> bool:
    """Count unresolved BOT entries even between fill and position snapshots.

    Historical orders without a journal cannot prove a higher timeframe. Keep them
    reserved until cancellation without fills or complete FIFO close evidence.
    """
    scope = (account_id, mode)
    row = writer.fetchone(
        """
        WITH observed AS (
            SELECT symbol, position_side, exchange_order_id IS NULL AS by_client,
                   coalesce(exchange_order_id, client_order_id) AS ref, sum(amount) AS qty
            FROM fills WHERE account_id=? AND mode=?
            GROUP BY symbol, position_side, by_client, ref
        ), closed AS (
            SELECT plan_id, symbol, position_side, sum(amount) AS qty
            FROM trades_pnl WHERE account_id=? AND mode=?
            GROUP BY plan_id, symbol, position_side
        )
        SELECT 1 FROM orders o
        LEFT JOIN entry_journal j USING (account_id,mode,plan_id,symbol)
        LEFT JOIN closed c USING (plan_id,symbol,position_side)
        LEFT JOIN observed ex ON ex.symbol=o.symbol AND ex.position_side=o.position_side
            AND ex.by_client=0 AND ex.ref=o.exchange_order_id
        LEFT JOIN observed cl ON cl.symbol=o.symbol AND cl.position_side=o.position_side
            AND cl.by_client=1 AND cl.ref=o.client_order_id
        WHERE o.account_id=? AND o.mode=? AND o.owner='BOT' AND o.role='ENTRY'
          AND coalesce(j.tf,'') NOT IN ('4h','1d')
          AND (o.status IN ('QUEUED','IN_FLIGHT','SUBMITTED','WORKING','PARTIALLY_FILLED')
               OR max(o.filled, coalesce(ex.qty,0) + coalesce(cl.qty,0),
                      CASE WHEN o.status='FILLED' THEN o.amount ELSE 0 END)
                   > coalesce(c.qty,0) + 1e-12)
        LIMIT 1
        """,
        scope * 3,
    )
    return row is not None


def intraday_slot_blocked(
    writer: DBWriter,
    *,
    tf: str,
    account_id: str,
    mode: str,
    single_intraday_slot: bool,
) -> bool:
    """Enforce the global 15m/1h single-slot lock only when explicitly enabled."""
    return (
        single_intraday_slot
        and tf in ("15m", "1h")
        and intraday_occupied(writer, account_id=account_id, mode=mode)
    )
