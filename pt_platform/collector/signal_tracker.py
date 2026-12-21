"""Forward-only estimates for published futures plans using persisted closed candles."""

import sqlite3
from collections.abc import Iterator, Set
from typing import Any

from pt_platform.core.types import TF_MS
from pt_platform.indicators.common import OHLCVArrays
from pt_platform.indicators.liquidity_detector import compute_liquidity_detector
from pt_platform.storage.db import DBWriter
from pt_platform.storage.market_store import load_market_snapshot, seed_signal_outcomes
from pt_platform.strategies.common import StrategyPolicy

_STEP = TF_MS["5m"]
_HOLD_DAYS = {"15m": 3, "30m": 3, "1h": 7, "4h": 14, "1d": 14}
_UPDATE = """
    UPDATE signal_outcomes SET status=:status, entry_price=:entry_price,
        tp1_hit=:tp1_hit, tp1_hit_at_ms=:tp1_hit_at_ms,
        same_bar_conflict=:same_bar_conflict, filled_at_ms=:filled_at_ms,
        filled_bar_ts=:filled_bar_ts, resolved_at_ms=:resolved_at_ms,
        resolved_price=:resolved_price, result_r=:result_r, mfe_r=:mfe_r, mae_r=:mae_r,
        resolution_tf=:resolution_tf, last_checked_ts=:last_checked_ts, updated_at_ms=:updated_at_ms
    WHERE plan_id=:plan_id
"""
# Updating status also rewrites two indexes. Keep unchanged rows off that path.
_PROGRESS = """
    UPDATE signal_outcomes SET tp1_hit=:tp1_hit, tp1_hit_at_ms=:tp1_hit_at_ms,
        result_r=:result_r, mfe_r=:mfe_r, mae_r=:mae_r,
        resolution_tf=:resolution_tf, last_checked_ts=:last_checked_ts, updated_at_ms=:updated_at_ms
    WHERE plan_id=:plan_id
"""
_OPEN = """
    SELECT plan_id, symbol, tf, direction, status, created_at_ms, expires_at_ms,
        entry_price, sl_price, tp_price, tp1_price, tp1_hit, tp1_hit_at_ms, filled_at_ms,
        filled_bar_ts, result_r, mfe_r, mae_r, last_checked_ts, same_bar_conflict,
        resolved_at_ms, resolved_price, resolution_tf,
        (SELECT json_extract(meta_json,'$.zone_id') FROM trade_plans p
          WHERE p.plan_id=signal_outcomes.plan_id) AS zone_id
    FROM signal_outcomes WHERE status IN ('PENDING','ACTIVE') AND created_at_ms <= ?
"""
_BARS = """SELECT open_ts,close_ts,low,high,close,open FROM candles
           WHERE symbol=? AND tf=? AND open_ts>=? AND open_ts<? AND close_ts<=?
           ORDER BY open_ts"""


def _closed_bars(
    conn: sqlite3.Connection,
    plan: sqlite3.Row,
    now_ms: int,
    catch_up: bool,
) -> Iterator[sqlite3.Row]:
    """Use native bars only for the pruned prefix. Never count overlapping bars twice."""
    symbol = plan["symbol"]
    start = (
        plan["created_at_ms"] if plan["last_checked_ts"] is None else plan["last_checked_ts"] + 1
    )
    if catch_up and plan["tf"] != "5m":
        first = conn.execute(
            "SELECT min(open_ts) FROM candles WHERE symbol=? AND tf='5m'",
            (symbol,),
        ).fetchone()[0]
        boundary = first if first is not None else now_ms
        if boundary > ((start + _STEP - 1) // _STEP) * _STEP:
            # A native bar straddling the boundary would mask the retained 5m tail.
            until = min(boundary - 1, now_ms) if first is not None else now_ms
            for bar in conn.execute(_BARS, (symbol, plan["tf"], start, boundary, until)):
                yield bar
                start = bar["close_ts"] + 1
    yield from conn.execute(_BARS, (symbol, "5m", start, now_ms, now_ms))


def _advance(state: dict[str, Any], bar: sqlite3.Row, policy: StrategyPolicy) -> bool:
    """Apply one close, returning True for a terminal outcome."""
    ts, end, low, high, close, opening = bar
    entry, sl, tp = state["entry_price"], state["sl_price"], state["tp_price"]
    filling = state["status"] == "PENDING"
    state["last_checked_ts"] = end
    # Record the coarsest bar from entry onwards. Pruning cannot upgrade precision.
    source = "5m" if end - ts + 1 == _STEP else state["tf"]
    if filling or state["resolution_tf"] in (None, "5m"):
        state["resolution_tf"] = source
    if filling:
        if ts > state["expires_at_ms"]:
            state.update(status="EXPIRED_NO_FILL", resolved_at_ms=state["expires_at_ms"])
            return True
        long = state["direction"] == "LONG"
        if (opening >= tp if long else opening <= tp) or (
            not low <= entry <= high and (high >= tp if long else low <= tp)
        ):
            state.update(status="CANCELLED_BEFORE_FILL", resolved_at_ms=end)
            return True
        if not low <= entry <= high:
            return False
        state.update(status="ACTIVE", filled_at_ms=end, filled_bar_ts=ts)

    sign = 1 if state["direction"] == "LONG" else -1
    favorable, adverse = (high, low) if sign == 1 else (low, high)
    cost = entry * (policy.maker_fee_rate + policy.spread_cost_rate)
    risk = abs(entry - sl) + cost + sl * policy.taker_fee_rate
    state["mfe_r"] = max(state["mfe_r"] or 0, sign * (favorable - entry) / risk)
    state["mae_r"] = max(state["mae_r"] or 0, sign * (entry - adverse) / risk)

    stop = sign * (adverse - sl) <= 0
    # On the fill bar a favorable wick may precede the entry. Require a confirming close.
    confirmed = close if filling else favorable
    tp1 = state["tp1_price"]
    if not stop and tp1 is not None and not state["tp1_hit"] and sign * (confirmed - tp1) >= 0:
        state.update(tp1_hit=1, tp1_hit_at_ms=end)
    price = close
    if stop:
        price = sl
        state.update(
            status="HIT_SL",
            same_bar_conflict=int(filling or sign * (favorable - tp) >= 0),
        )
    elif sign * (confirmed - tp) >= 0:
        price = tp
        state["status"] = "HIT_TP"
    elif end - state["filled_at_ms"] > _HOLD_DAYS.get(state["tf"], 3) * TF_MS["1d"]:
        state["status"] = "EXPIRED_OPEN"

    exit_fee = price * policy.taker_fee_rate
    state["result_r"] = (sign * (price - entry) - cost - exit_fee) / risk
    if state["status"] == "ACTIVE":
        return False
    state.update(resolved_at_ms=end, resolved_price=price)
    return True


def _zone_retired(writer: DBWriter, state: dict[str, Any], end: int) -> bool:
    """Recheck a native close if its 5m bar arrived first, including after restart."""
    step = TF_MS[state["tf"]]
    snap = load_market_snapshot(
        writer,
        state["symbol"],
        state["tf"],
        as_of_open_ts=end + 1 - step,
        include_oi=False,
        include_force_orders=False,
    )
    if snap is None or int(snap.close_ts[-1]) != end:
        return False
    result = compute_liquidity_detector(
        OHLCVArrays.from_snapshot(snap, include_oi=False), symbol=state["symbol"], tf=state["tf"]
    )
    if any(
        z.zone_id == state["zone_id"]
        and z.state in ("ACTIVE", "TRAP", "DOUBLE_TRAP")
        and (z.direction == "BULL") == (state["direction"] == "LONG")
        for z in result.zones
    ):
        return False
    state.update(status="CANCELLED_BEFORE_FILL", resolved_at_ms=end)
    return True


def _advance_closed(
    writer: DBWriter,
    conn: sqlite3.Connection,
    plan: sqlite3.Row,
    state: dict[str, Any],
    policy: StrategyPolicy,
    now_ms: int,
    catch_up: bool,
) -> None:
    """Merge native invalidations with fills. A coincident 5m touch takes precedence."""
    bars = _closed_bars(conn, plan, now_ms, catch_up)
    if state["status"] != "PENDING" or not state["zone_id"]:
        for bar in bars:
            if _advance(state, bar, policy):
                break
        return
    step = TF_MS[state["tf"]]
    since = state["last_checked_ts"] or state["created_at_ms"]
    # Include the last boundary again when the native shard arrived after 5m.
    native = conn.execute(
        _BARS,
        (
            state["symbol"],
            state["tf"],
            since + 1 - step,
            now_ms,
            min(now_ms, state["expires_at_ms"]),
        ),
    )
    bar = next(bars, None)
    for boundary in native:
        end = boundary["close_ts"]
        while bar is not None and bar["close_ts"] <= end:
            if _advance(state, bar, policy):
                return
            bar = next(bars, None)
        if state["status"] != "PENDING":
            break
        # Do not cancel across a possible fill while its 5m close is still in flight.
        if (state["last_checked_ts"] or 0) < end:
            if boundary["low"] <= state["entry_price"] <= boundary["high"]:
                return
            if boundary["open_ts"] >= state["created_at_ms"] and _advance(state, boundary, policy):
                return
        if _zone_retired(writer, state, end):
            return
    while bar is not None:
        if _advance(state, bar, policy):
            return
        bar = next(bars, None)


def track_signals(
    writer: DBWriter,
    policy: StrategyPolicy,
    *,
    now_ms: int,
    catch_up: bool = False,
    symbols: Set[str] | None = None,
) -> int:
    """Seed missing outcomes once, then advance only unresolved signals in one transaction."""
    if symbols is not None and not symbols:
        return 0
    with writer.transaction(defer_checkpoint=not catch_up) as conn:
        seeded = seed_signal_outcomes(conn, now_ms) if catch_up else 0
        updates = []
        progress = []
        cursor = conn.execute(_OPEN, (now_ms,))
        columns = tuple(desc[0] for desc in cursor.description)
        for plan in cursor:
            if symbols is not None and plan["symbol"] not in symbols:
                continue
            state = dict(zip(columns, plan, strict=True))
            _advance_closed(writer, conn, plan, state, policy, now_ms, catch_up)
            # Wall time can run ahead of a buffered WS close during restart. Only a
            # persisted candle that covers the TTL boundary can confirm expiry.
            if (
                state["status"] == "PENDING"
                and state["last_checked_ts"] is not None
                and state["last_checked_ts"] >= state["expires_at_ms"]
            ):
                state.update(status="EXPIRED_NO_FILL", resolved_at_ms=state["expires_at_ms"])
            if (
                state["last_checked_ts"] != plan["last_checked_ts"]
                or state["status"] != plan["status"]
            ):
                state["updated_at_ms"] = now_ms
                if state["status"] == plan["status"]:
                    progress.append(state)
                else:
                    updates.append(state)
        conn.executemany(_PROGRESS, progress)
        conn.executemany(_UPDATE, updates)
        cancelled = [s for s in updates if s["status"] == "CANCELLED_BEFORE_FILL"]
        for table in ("trade_plans", "alerts"):
            conn.executemany(
                f"UPDATE {table} SET expires_at_ms=:resolved_at_ms WHERE plan_id=:plan_id",
                cancelled,
            )
    return seeded
