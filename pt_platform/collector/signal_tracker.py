"""Forward-only estimates for published futures plans using persisted closed candles."""

import math
import sqlite3
from collections.abc import Iterator, Set
from threading import Lock
from typing import Any
from weakref import WeakKeyDictionary

from pt_platform.core.json_codec import JSONDecodeError, dumps_str, loads
from pt_platform.core.types import TF_MS, is_timeframe
from pt_platform.indicators.common import OHLCVArrays
from pt_platform.indicators.liquidity_detector import (
    LiquidityZone,
    ZoneKind,
    advance_zone_across_bars,
    compute_liquidity_detector,
)
from pt_platform.storage.db import DBWriter
from pt_platform.storage.market_store import (
    load_frvp_source_bars,
    load_market_snapshot,
    seed_signal_outcomes,
)
from pt_platform.storage.outcome_context import (
    FEE_DENOM_FORMULA,
    PRICE_RISK_FORMULA,
    price_excursions,
)
from pt_platform.storage.recovery import recovery_trigger
from pt_platform.strategies.common import (
    StrategyPolicy,
    compute_grid_allocations,
    round_tick,
)

# Reconnect catch-up and live flushes may overlap on different collector threads.
_tracking = Lock()
_checked: WeakKeyDictionary[DBWriter, dict[str, int]] = WeakKeyDictionary()
type ZoneCache = dict[tuple[str, str, int], tuple[int, dict[str, LiquidityZone], OHLCVArrays]]

_STEP = TF_MS["5m"]
_UPDATE = """
    UPDATE signal_outcomes SET status=:status, cancel_reason=:cancel_reason,
        entry_price=:entry_price,
        tp1_hit=:tp1_hit, tp1_hit_at_ms=:tp1_hit_at_ms,
        same_bar_conflict=:same_bar_conflict, filled_at_ms=:filled_at_ms,
        filled_bar_ts=:filled_bar_ts, resolved_at_ms=:resolved_at_ms,
        resolved_price=:resolved_price, result_r=:result_r,
        oms_result_r=:oms_result_r, oms_be_hit=:oms_be_hit,
        mfe_r=:mfe_r, mae_r=:mae_r,
        excursion_formula=:excursion_formula,
        grid_state_json=:grid_state_json,
        resolution_tf=:resolution_tf, last_checked_ts=:last_checked_ts, updated_at_ms=:updated_at_ms
    WHERE plan_id=:plan_id
"""
# Updating status also rewrites two indexes. Keep unchanged rows off that path.
_PROGRESS = """
    UPDATE signal_outcomes SET tp1_hit=:tp1_hit, tp1_hit_at_ms=:tp1_hit_at_ms,
        result_r=:result_r, oms_result_r=:oms_result_r, oms_be_hit=:oms_be_hit,
        mfe_r=:mfe_r, mae_r=:mae_r,
        excursion_formula=:excursion_formula,
        grid_state_json=:grid_state_json,
        resolution_tf=:resolution_tf, last_checked_ts=:last_checked_ts, updated_at_ms=:updated_at_ms
    WHERE plan_id=:plan_id
"""
_OPEN = """
    SELECT plan_id, symbol, tf, direction, status, created_at_ms, cancel_reason,
        entry_price, sl_price, tp_price, tp1_price, tp1_hit, tp1_hit_at_ms, filled_at_ms,
        filled_bar_ts, result_r, oms_result_r, oms_be_hit, mfe_r, mae_r,
        last_checked_ts, same_bar_conflict, resolved_at_ms, resolved_price,
        resolution_tf, excursion_formula, grid_state_json,
        (SELECT json_extract(meta_json,'$.zone_id') FROM trade_plans p
          WHERE p.plan_id=signal_outcomes.plan_id) AS zone_id,
        (SELECT meta_json FROM trade_plans p
          WHERE p.plan_id=signal_outcomes.plan_id) AS meta_json
    FROM signal_outcomes WHERE status IN ('PENDING','ACTIVE') AND created_at_ms <= ?
"""
_BARS = """SELECT open_ts,close_ts,low,high,close,open FROM candles
           WHERE symbol=? AND tf=? AND open_ts>=? AND open_ts<? AND close_ts<=?
           ORDER BY open_ts"""


def _closed_bars(
    writer: DBWriter,
    plan: sqlite3.Row | dict[str, Any],
    now_ms: int,
    catch_up: bool,
) -> Iterator[sqlite3.Row]:
    """Use native bars only for the pruned prefix. Stop strictly before any candle gap."""
    symbol = plan["symbol"]
    last_checked = plan["last_checked_ts"]
    start = int(plan["created_at_ms"]) if last_checked is None else int(last_checked) + 1
    first_5m_expected = ((start + _STEP - 1) // _STEP) * _STEP
    first_5m: int | None = None
    if catch_up:
        row = writer.fetchone(
            "SELECT min(open_ts) FROM candles WHERE symbol=? AND tf='5m'",
            (symbol,),
        )
        first_5m = int(row[0]) if row is not None and row[0] is not None else None
    if last_checked is not None:
        expected_open: int | None = start
    elif not catch_up or (first_5m is not None and first_5m <= first_5m_expected):
        expected_open = first_5m_expected
    else:
        expected_open = None
    if catch_up and plan["tf"] != "5m":
        boundary = first_5m if first_5m is not None else now_ms
        if boundary > first_5m_expected:
            # A native bar straddling the boundary would mask the retained 5m tail.
            until = min(boundary - 1, now_ms) if first_5m is not None else now_ms
            tf_step = TF_MS[plan["tf"]]
            first_native_expected = ((start + tf_step - 1) // tf_step) * tf_step
            native_row = writer.fetchone(
                "SELECT min(open_ts) FROM candles WHERE symbol=? AND tf=?",
                (symbol, plan["tf"]),
            )
            first_native = (
                int(native_row[0])
                if native_row is not None and native_row[0] is not None
                else None
            )
            native_expected: int | None = (
                first_native_expected
                if first_native is not None and first_native <= first_native_expected
                else None
            )
            for bar in writer.fetchall(_BARS, (symbol, plan["tf"], start, boundary, until)):
                open_ts, close_ts, *_ = bar
                if native_expected is not None and open_ts != native_expected:
                    return
                yield bar
                native_expected = close_ts + 1
                expected_open = close_ts + 1
                start = close_ts + 1
    for bar in writer.fetchall(_BARS, (symbol, "5m", start, now_ms, now_ms)):
        open_ts, close_ts, *_ = bar
        if expected_open is not None and open_ts != expected_open:
            return
        yield bar
        expected_open = close_ts + 1


def _load_or_init_grid(
    state: dict[str, Any],
    policy: StrategyPolicy,
    *,
    filling: bool = True,
) -> tuple[list[dict[str, Any]], float | None]:
    """Return active grid legs + locked TP1 proceeds, or ([], None) for single-entry plans."""
    if not policy.enable_multi_order_grid:
        return [], None
    saved = state.get("grid_state_json")
    if isinstance(saved, str) and saved:
        try:
            parsed = loads(saved)
            if isinstance(parsed, dict):
                raw_saved = parsed.get("legs")
                raw_tp1 = parsed.get("tp1_r")
                tp1_r = (
                    float(raw_tp1)
                    if isinstance(raw_tp1, (int, float))
                    and not isinstance(raw_tp1, bool)
                    and math.isfinite(float(raw_tp1))
                    else None
                )
                if isinstance(raw_saved, list) and len(raw_saved) >= 2:
                    return [dict(item) for item in raw_saved if isinstance(item, dict)], tp1_r
                return [], None
            if isinstance(parsed, list) and len(parsed) >= 2:
                return [dict(item) for item in parsed if isinstance(item, dict)], None
        except (JSONDecodeError, ValueError, TypeError):
            return [], None
    # Pre-upgrade ACTIVE outcomes have NULL grid_state_json; keep single-entry accounting.
    if not filling:
        return [], None
    raw_meta = state.get("meta_json")
    if not isinstance(raw_meta, str) or not raw_meta:
        return [], None
    try:
        meta = loads(raw_meta)
    except (JSONDecodeError, ValueError, TypeError):
        return [], None
    if not isinstance(meta, dict):
        return [], None
    raw_legs = meta.get("grid_legs")
    if not isinstance(raw_legs, list) or len(raw_legs) < 2:
        return [], None
    direction = "LONG" if state["direction"] == "LONG" else "SHORT"
    try:
        allocs = compute_grid_allocations(
            legs=raw_legs,
            sl_price=float(state["sl_price"]),
            direction=direction,
            total_risk_usdt=1.0,
            round_trip_cost_rate=policy.round_trip_cost_rate,
            stop_slippage_rate=0.0,
            weighting_mode=policy.grid_weighting_mode,
        )
    except (KeyError, ValueError, TypeError):
        return [], None
    if len(allocs) < 2:
        return [], None
    return [
        {
            "price": float(a.price),
            "qty": float(a.qty),
            "risk": float(a.risk_usdt),
            "filled": False,
            "cancelled": False,
            "tp1_halved": False,
        }
        for a in allocs
    ], None


def _advance(
    state: dict[str, Any],
    bar: sqlite3.Row,
    policy: StrategyPolicy,
    *,
    recovery_ts: int | None = None,
    tick_size: float = 0.0,
) -> bool:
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
        long = state["direction"] == "LONG"
        if (opening >= tp if long else opening <= tp) or (
            not low <= entry <= high and (high >= tp if long else low <= tp)
        ):
            state.update(
                status="CANCELLED_BEFORE_FILL", resolved_at_ms=end, cancel_reason="TP_BEFORE_FILL"
            )
            return True
        if not low <= entry <= high:
            return False
        state.update(status="ACTIVE", filled_at_ms=end, filled_bar_ts=ts)

    sign = 1 if state["direction"] == "LONG" else -1
    grid, tp1_r = _load_or_init_grid(state, policy, filling=filling)
    if grid:
        if not state.get("oms_be_hit"):
            for leg in grid:
                if not leg["filled"] and not leg["cancelled"]:
                    lp = float(leg["price"])
                    touched = (low <= lp) if sign == 1 else (high >= lp)
                    if touched:
                        leg["filled"] = True
        filled_legs = [g for g in grid if g["filled"]]
        if not filled_legs:
            grid[0]["filled"] = True
            filled_legs = [grid[0]]
        total_qty = sum(float(g["qty"]) for g in filled_legs)
        entry_avg = (
            sum(float(g["qty"]) * float(g["price"]) for g in filled_legs) / total_qty
            if total_qty > 0.0
            else float(entry)
        )
    else:
        filled_legs = []
        entry_avg = float(entry)
    be_stop = entry_avg * (1.0 + sign * (policy.fee_floor + 0.0012))
    favorable, adverse = (high, low) if sign == 1 else (low, high)
    cost = entry * (policy.maker_fee_rate + policy.spread_cost_rate)
    risk = abs(entry - sl) + cost + sl * policy.taker_fee_rate
    confirmed = close if filling else favorable
    # Incomplete historical active histories cannot be mixed with new gross excursions.
    # Preserve their last recorded values and finish tracking the outcome normally.
    if state["excursion_formula"] == PRICE_RISK_FORMULA:
        excursion = price_excursions(entry, sl, state["direction"], confirmed, adverse)
        if excursion is None:
            state["excursion_formula"] = FEE_DENOM_FORMULA
        else:
            state["mfe_r"] = max(state["mfe_r"] or 0, excursion[0])
            state["mae_r"] = max(state["mae_r"] or 0, excursion[1])

    def _net_r(exit_price: float) -> float:
        return (sign * (exit_price - entry) - cost - exit_price * policy.taker_fee_rate) / risk

    def _oms_net_r(exit_price: float, *, remaining: bool = False) -> float:
        if not filled_legs:
            return _net_r(exit_price)
        entry_fee_rate = policy.maker_fee_rate + policy.spread_cost_rate
        return sum(
            float(g["qty"])
            * (0.5 if remaining and g.get("tp1_halved") else 1.0)
            * (
                sign * (exit_price - float(g["price"]))
                - float(g["price"]) * entry_fee_rate
                - exit_price * policy.taker_fee_rate
            )
            for g in filled_legs
        )

    def _dump_grid() -> str:
        return dumps_str({"legs": grid, "tp1_r": tp1_r})

    stop = sign * (adverse - sl) <= 0
    # On the fill bar a favorable wick may precede the entry. Require a confirming close.
    tp1 = state["tp1_price"]
    had_tp1 = bool(state["tp1_hit"])
    if not stop and tp1 is not None and not had_tp1 and sign * (confirmed - tp1) >= 0:
        state.update(tp1_hit=1, tp1_hit_at_ms=end)
        if grid:
            tp1_r = 0.5 * _oms_net_r(tp1)
            for leg in filled_legs:
                leg["tp1_halved"] = True
            if policy.cancel_unfilled_grid_on_be and sign * (tp1 - be_stop) > 0:
                for leg in grid:
                    if not leg["filled"]:
                        leg["cancelled"] = True
    if grid:
        state["grid_state_json"] = _dump_grid()
    price = close
    if stop:
        price = sl
        state.update(
            status="HIT_SL",
            same_bar_conflict=int(sign * (favorable - tp) >= 0),
        )
    elif sign * (confirmed - tp) >= 0:
        price = tp
        state["status"] = "HIT_TP"

    static_r = _net_r(price)
    oms_exit_r = _oms_net_r(price, remaining=(had_tp1 and tp1_r is not None))
    state["result_r"] = static_r
    tp_hit = sign * (confirmed - tp) >= 0
    if state.get("oms_be_hit") and state.get("oms_result_r") is not None:
        state["oms_result_r"] = float(state["oms_result_r"])
    elif (
        recovery_ts is not None
        and end >= recovery_ts
        and not had_tp1
        and not state["tp1_hit"]
        and not stop
    ):
        rec_be_raw = entry_avg * (1.0 + sign * policy.round_trip_cost_rate)
        rec_be = (
            round_tick(rec_be_raw, tick_size, mode="ceil" if sign == 1 else "floor")
            if tick_size > 0.0
            else rec_be_raw
        )
        past_be = sign * (close - rec_be) > 0
        if end == recovery_ts and past_be:
            state["_recovery_be_mode"] = "STOP"
            state["oms_result_r"] = oms_exit_r
        elif end == recovery_ts:
            state["_recovery_be_mode"] = "TP"
            state["oms_result_r"] = oms_exit_r
        else:
            mode = state.get("_recovery_be_mode") or ("STOP" if past_be else "TP")
            be_hit = (
                sign * (adverse - rec_be) <= 0
                if mode == "STOP"
                else sign * (favorable - rec_be) >= 0
            )
            if be_hit:
                state["oms_be_hit"] = 1
                state["oms_result_r"] = _oms_net_r(rec_be)
                if grid:
                    for leg in grid:
                        if not leg["filled"]:
                            leg["cancelled"] = True
                    state["grid_state_json"] = _dump_grid()
            else:
                state["oms_result_r"] = oms_exit_r
    elif tp1 is not None and had_tp1 and sign * (tp1 - be_stop) > 0:
        if not state.get("oms_be_hit") and sign * (adverse - be_stop) <= 0:
            state["oms_be_hit"] = 1
            if grid:
                for leg in grid:
                    if not leg["filled"]:
                        leg["cancelled"] = True
                state["grid_state_json"] = _dump_grid()
        second_price = be_stop if state.get("oms_be_hit") else (tp if tp_hit else close)
        if grid and tp1_r is not None:
            state["oms_result_r"] = tp1_r + _oms_net_r(second_price, remaining=True)
        else:
            state["oms_result_r"] = 0.5 * _oms_net_r(tp1) + 0.5 * _oms_net_r(second_price)
    elif not stop and tp1 is not None and not had_tp1 and state["tp1_hit"]:
        second_price = tp if tp_hit else close
        if grid and tp1_r is not None:
            state["oms_result_r"] = tp1_r + _oms_net_r(second_price, remaining=True)
        else:
            state["oms_result_r"] = 0.5 * _oms_net_r(tp1) + 0.5 * _oms_net_r(second_price)
    elif had_tp1 and tp1 is not None:
        if grid and tp1_r is not None:
            state["oms_result_r"] = tp1_r + oms_exit_r
        else:
            state["oms_result_r"] = 0.5 * _oms_net_r(tp1) + 0.5 * oms_exit_r
    else:
        state["oms_result_r"] = oms_exit_r
    if state["status"] == "ACTIVE":
        return False
    state.update(resolved_at_ms=end, resolved_price=price)
    return True


def _finite_opt(val: object) -> float | None:
    if isinstance(val, (int, float)) and not isinstance(val, bool) and math.isfinite(val):
        return float(val)
    return None


_ZONE_RETIRED_REASONS = frozenset({"MITIGATED", "CHOPPED", "INVALIDATED"})


def zone_remains_fresh(cancel_reason: str | None) -> bool:
    """Return True when a cancelled plan did not consume or invalidate its structural zone."""
    return cancel_reason not in _ZONE_RETIRED_REASONS


def _zone_from_meta(state: dict[str, Any]) -> LiquidityZone | None:
    raw = state.get("meta_json")
    if not isinstance(raw, str) or not raw:
        return None
    try:
        meta = loads(raw)
    except (JSONDecodeError, ValueError, TypeError):
        return None
    if not isinstance(meta, dict):
        return None
    bottom = _finite_opt(meta.get("zone_bottom"))
    top = _finite_opt(meta.get("zone_top"))
    if bottom is None or top is None:
        return None
    raw_kind = meta.get("zone_kind") or meta.get("kind") or "BASE"
    kind: ZoneKind = (
        raw_kind
        if raw_kind in ("BASE", "MICRO_BASE", "RANGE", "PP", "WICK_REJECTION")
        else "BASE"
    )
    poc = _finite_opt(meta.get("zone_poc"))
    if poc is None:
        poc = 0.5 * (bottom + top)
    val = _finite_opt(meta.get("zone_val"))
    vah = _finite_opt(meta.get("zone_vah"))
    s_low = _finite_opt(meta.get("zone_structure_low"))
    if s_low is None:
        s_low = _finite_opt(meta.get("outer_low"))
    s_high = _finite_opt(meta.get("zone_structure_high"))
    if s_high is None:
        s_high = _finite_opt(meta.get("outer_high"))
    direction = "BULL" if state["direction"] == "LONG" else "BEAR"
    return LiquidityZone(
        zone_id=str(state.get("zone_id") or ""),
        kind=kind,
        construct="PP_TRUE" if kind == "PP" else ("RANGE_BOX" if kind == "RANGE" else "PURE_BASE"),
        direction=direction,
        state="ACTIVE",
        start_idx=0,
        end_idx=0,
        confirmed_idx=0,
        start_ts=0,
        end_ts=0,
        confirmed_ts=int(state["created_at_ms"]),
        top=top,
        bottom=bottom,
        poc=poc,
        touches=3,
        structure_low=s_low,
        structure_high=s_high,
        val=val,
        vah=vah,
        original_direction=direction,
    )


def _zone_retired(
    writer: DBWriter, state: dict[str, Any], end: int, cache: ZoneCache,
) -> bool | None:
    """None leaves an unavailable snapshot eligible for retry."""
    key = (state["symbol"], state["tf"], end)
    if key not in cache:
        symbol, tf, _ = key
        snap = load_market_snapshot(
            writer, symbol, tf, as_of_open_ts=end + 1 - TF_MS[tf],
            include_oi=False, include_force_orders=False,
        )
        if snap is None or int(snap.close_ts[-1]) != end:
            return None
        bars = OHLCVArrays.from_snapshot(snap, include_oi=False)
        inst_row = writer.fetchone("SELECT tick_size FROM instruments WHERE symbol=?", (symbol,))
        tick_size = (
            float(inst_row[0])
            if inst_row is not None and inst_row[0] is not None and float(inst_row[0]) > 0.0
            else 0.0
        )
        vol_bars: OHLCVArrays | None = None
        vol_tf = ""
        if tf in ("15m", "1h", "4h", "1d") and len(bars) > 0 and bars.close_ts is not None:
            vol_bars, vol_tf = load_frvp_source_bars(
                writer,
                symbol,
                tf,
                min_open_ts=int(bars.open_ts[0]),
                max_close_ts=int(bars.close_ts[-1]),
            )
        result = compute_liquidity_detector(
            bars,
            symbol=symbol,
            tf=tf,
            tick_size=tick_size,
            volume_bars=vol_bars,
            volume_source_tf=vol_tf,
        )
        cache[key] = int(snap.open_ts[0]), {z.zone_id: z for z in result.zones}, bars
    first, zones, snap_bars = cache[key]
    zone = zones.get(state["zone_id"])
    if (
        zone
        and zone.state in ("ACTIVE", "TRAP", "DOUBLE_TRAP")
        and ((zone.direction == "BULL") == (state["direction"] == "LONG"))
    ):
        return False
    if zone is None:
        saved = _zone_from_meta(state)
        if saved is not None:
            advanced = advance_zone_across_bars(
                saved, snap_bars, after_ts_ms=int(state["created_at_ms"])
            )
            if (
                advanced.state in ("ACTIVE", "TRAP", "DOUBLE_TRAP")
                and ((advanced.direction == "BULL") == (state["direction"] == "LONG"))
            ):
                return False
            reason = (
                "TRAP_FLIPPED"
                if advanced.state in ("TRAP", "DOUBLE_TRAP")
                else (
                    advanced.state if advanced.state in ("CHOPPED", "MITIGATED") else "INVALIDATED"
                )
            )
            state.update(status="CANCELLED_BEFORE_FILL", resolved_at_ms=end, cancel_reason=reason)
            return True
    origin = state["zone_id"].rsplit(":", 2)
    outside = len(origin) == 3 and origin[-2].isdigit() and int(origin[-2]) < first
    if outside:
        reason = "WINDOW_EXPIRED"
    elif zone and zone.state in ("TRAP", "DOUBLE_TRAP"):
        reason = "TRAP_FLIPPED"
    else:
        reason = zone.state if zone and zone.state in ("CHOPPED", "MITIGATED") else "INVALIDATED"
    state.update(status="CANCELLED_BEFORE_FILL", resolved_at_ms=end, cancel_reason=reason)
    return True


def _missing_prefix_detected(
    writer: DBWriter,
    plan: sqlite3.Row | dict[str, Any],
    now_ms: int,
    catch_up: bool,
) -> bool:
    """Return True when a PENDING plan has never been checked and its earliest bar is missing."""
    if not catch_up or plan["last_checked_ts"] is not None or plan["status"] != "PENDING":
        return False
    symbol = plan["symbol"]
    start = int(plan["created_at_ms"])
    first_5m_expected = ((start + _STEP - 1) // _STEP) * _STEP
    r5 = writer.fetchone(
        "SELECT min(open_ts) FROM candles WHERE symbol=? AND tf='5m'", (symbol,)
    )
    first_5m = int(r5[0]) if r5 is not None and r5[0] is not None else None
    if first_5m is not None and first_5m <= first_5m_expected:
        return False
    has_any_5m_after = first_5m is not None and first_5m <= now_ms
    plan_vals = dict(plan) if isinstance(plan, sqlite3.Row) else plan
    plan_tf = str(plan_vals["tf"])
    if plan_tf != "5m" and is_timeframe(plan_tf):
        tf_step = TF_MS[plan_tf]
        first_native_expected = ((start + tf_step - 1) // tf_step) * tf_step
        rn = writer.fetchone(
            "SELECT min(open_ts) FROM candles WHERE symbol=? AND tf=?", (symbol, plan_tf)
        )
        first_native = int(rn[0]) if rn is not None and rn[0] is not None else None
        if first_native is None or first_native > first_native_expected:
            if first_native is not None and first_native <= now_ms:
                return True
            return has_any_5m_after
        # Verify closed native bars (including a straddling bar covering first_5m)
        # continuously cover [start, first_5m) without an unhealed hole.
        if first_5m is not None:
            native_rows = writer.fetchall(
                """SELECT open_ts, close_ts FROM candles
                   WHERE symbol=? AND tf=? AND close_ts>=? AND open_ts<? AND close_ts<=?
                   ORDER BY open_ts""",
                (symbol, plan_tf, start, first_5m, now_ms),
            )
            if not native_rows:
                return True
            if int(native_rows[0][0]) > first_native_expected:
                return True
            prev_close = int(native_rows[0][1])
            for nrow in native_rows[1:]:
                n_open, n_close = int(nrow[0]), int(nrow[1])
                if n_open != prev_close + 1:
                    return True
                prev_close = n_close
            return prev_close + 1 < first_5m
        return False
    return has_any_5m_after


def _advance_closed(
    writer: DBWriter,
    checked: dict[str, int],
    cache: ZoneCache,
    plan: sqlite3.Row,
    state: dict[str, Any],
    policy: StrategyPolicy,
    now_ms: int,
    catch_up: bool,
) -> None:
    """Merge native invalidations with fills. A coincident 5m touch takes precedence."""
    if _missing_prefix_detected(writer, plan, now_ms, catch_up):
        state.update(
            status="INCOMPLETE",
            cancel_reason="MISSING_PREFIX_BARS",
            resolved_at_ms=now_ms,
        )
        return
    bars = _closed_bars(writer, plan, now_ms, catch_up)
    if state["status"] != "PENDING" or not state["zone_id"]:
        rec_ts: int | None = None
        tick_size = 0.0
        if (
            state["status"] == "ACTIVE"
            and not state.get("tp1_hit")
            and state.get("filled_at_ms")
            and state.get("meta_json")
        ):
            inst_row = writer.fetchone(
                "SELECT tick_size FROM instruments WHERE symbol=?", (str(state["symbol"]),)
            )
            if inst_row is not None and inst_row[0] is not None and float(inst_row[0]) > 0.0:
                tick_size = float(inst_row[0])
            trig = recovery_trigger(
                writer,
                symbol=str(state["symbol"]),
                tf=str(state["tf"]),
                meta_json=str(state["meta_json"]),
                filled_at_ms=int(state["filled_at_ms"]),
                as_of_ms=now_ms,
                is_long=(state["direction"] == "LONG"),
                stop=float(state["sl_price"]),
            )
            if trig is not None:
                rec_ts = trig.close_ts
                sign = 1 if state["direction"] == "LONG" else -1
                rec_be_raw = float(state["entry_price"]) * (
                    1.0 + sign * policy.round_trip_cost_rate
                )
                rec_be = (
                    round_tick(rec_be_raw, tick_size, mode="ceil" if sign == 1 else "floor")
                    if tick_size > 0.0
                    else rec_be_raw
                )
                state["_recovery_be_mode"] = "STOP" if sign * (trig.close - rec_be) > 0 else "TP"
        for bar in bars:
            if _advance(state, bar, policy, recovery_ts=rec_ts, tick_size=tick_size):
                break
        return
    step = TF_MS[state["tf"]]
    since = state["last_checked_ts"] or state["created_at_ms"]
    # Include the last boundary again when the native shard arrived after 5m.
    native = writer.fetchall(
        _BARS,
        (
            state["symbol"],
            state["tf"],
            since + 1 - step,
            now_ms,
            now_ms,
        ),
    )
    bar = next(bars, None)
    for boundary in native:
        end = boundary["close_ts"]
        # The publication candle can contain Entry, but predates the order.
        if end <= state["created_at_ms"]:
            continue
        while bar is not None and bar["close_ts"] <= end:
            if _advance(state, bar, policy):
                return
            bar = next(bars, None)
        if state["status"] != "PENDING":
            break
        # Do not cancel across a possible fill while its 5m close is still in flight.
        if (state["last_checked_ts"] or 0) < end:
            if boundary["low"] <= state["entry_price"] <= boundary["high"] and bar is None:
                later_5m = writer.fetchone(
                    "SELECT 1 FROM candles WHERE symbol=? AND tf='5m' "
                    "AND open_ts > ? AND close_ts <= ? LIMIT 1",
                    (state["symbol"], end, now_ms),
                )
                if later_5m is None:
                    return
            if boundary["open_ts"] >= state["created_at_ms"]:
                if _advance(state, boundary, policy):
                    return
                if state["status"] != "PENDING":
                    bars = _closed_bars(writer, state, now_ms, catch_up)
                    bar = next(bars, None)
                    break
        if checked.get(state["plan_id"], -1) >= end:
            continue
        retired = _zone_retired(writer, state, end, cache)
        if retired is None:
            return
        checked[state["plan_id"]] = end
        if retired:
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
    """Serialize tracker calls without blocking unrelated market writes during computation."""
    if symbols is not None and not symbols:
        return 0
    with _tracking:
        seeded = 0
        if catch_up:
            with writer.transaction() as conn:
                seeded = seed_signal_outcomes(conn, now_ms)
        updates = []
        progress = []
        cache: ZoneCache = {}
        checked = _checked.get(writer, {}).copy()
        for plan in writer.fetchall(_OPEN, (now_ms,)):
            state = dict(plan)
            if symbols is not None and state["symbol"] not in symbols:
                continue
            orig_checked = state["last_checked_ts"]
            orig_status = state["status"]
            orig_grid = state["grid_state_json"]
            _advance_closed(writer, checked, cache, plan, state, policy, now_ms, catch_up)
            if state["status"] != "PENDING":
                checked.pop(state["plan_id"], None)
            if (
                state["last_checked_ts"] != orig_checked
                or state["status"] != orig_status
                or state["grid_state_json"] != orig_grid
            ):
                state["updated_at_ms"] = state["resolved_at_ms"] or state["last_checked_ts"]
                if state["status"] == orig_status:
                    progress.append(state)
                else:
                    updates.append(state)
        if progress or updates:
            stale_releases = [
                (state.get("resolved_at_ms") or 1, state["plan_id"])
                for state in updates
                if state["status"] == "CANCELLED_BEFORE_FILL"
                and state.get("cancel_reason") in ("STALE_ORDER", "CONTEXT_CHANGED")
            ]
            with writer.transaction(defer_checkpoint=not catch_up) as conn:
                conn.executemany(_PROGRESS, progress)
                conn.executemany(_UPDATE, updates)
                if stale_releases:
                    conn.executemany(
                        "UPDATE trade_plans SET expires_at_ms=? "
                        "WHERE plan_id=? AND expires_at_ms=0",
                        stale_releases,
                    )
        _checked[writer] = checked
        return seeded
