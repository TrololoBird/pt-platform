"""Persistent structural zone registry lifting the 500-bar rolling-window horizon."""

from __future__ import annotations

import logging
import sqlite3
from collections.abc import Sequence, Set
from dataclasses import replace
from typing import Any

from pt_platform.core.types import TF_MS, Timeframe, is_timeframe
from pt_platform.indicators.common import OHLCVArrays
from pt_platform.indicators.liquidity_detector import (
    LiquidityDetectorResult,
    LiquidityZone,
    ZoneConstruct,
    ZoneDirection,
    ZoneKind,
    ZoneState,
    advance_zone_across_bars,
)
from pt_platform.storage.db import DBWriter, ReadOnlyPool
from pt_platform.storage.market_store import CANONICAL_CALC_WINDOW

LOGGER = logging.getLogger(__name__)

_VALID_KINDS: dict[str, ZoneKind] = {
    "BASE": "BASE",
    "MICRO_BASE": "MICRO_BASE",
    "RANGE": "RANGE",
    "PP": "PP",
    "WICK_REJECTION": "WICK_REJECTION",
}
_VALID_CONSTRUCTS: dict[str, ZoneConstruct] = {
    "PURE_BASE": "PURE_BASE",
    "BASE_IN_BASE": "BASE_IN_BASE",
    "BASE_PLUS_BASE": "BASE_PLUS_BASE",
    "BASE_ON_BASE": "BASE_ON_BASE",
    "RANGE_BOX": "RANGE_BOX",
    "PP_TRUE": "PP_TRUE",
    "PP_EARLY": "PP_EARLY",
    "WICK_REJECTION": "WICK_REJECTION",
}
_VALID_STATES: dict[str, ZoneState] = {
    "ACTIVE": "ACTIVE",
    "MITIGATED": "MITIGATED",
    "TRAP": "TRAP",
    "DOUBLE_TRAP": "DOUBLE_TRAP",
    "CHOPPED": "CHOPPED",
    "INVALIDATED": "INVALIDATED",
}

_UPSERT_SQL = """
INSERT INTO structural_zones (
    symbol, tf, zone_id, kind, construct, direction, state,
    bottom, top, poc, val, vah, structure_low, structure_high,
    start_ts, end_ts, confirmed_ts, swept_ts,
    trap_ts, double_trap_ts, first_touch_ts, touches,
    original_direction, flipped_direction,
    original_structure_low, original_structure_high,
    impulsive_break, deepest_contact, volume_source_tf, updated_at_ms
) VALUES (
    ?, ?, ?, ?, ?, ?, ?,
    ?, ?, ?, ?, ?, ?, ?,
    ?, ?, ?, ?,
    ?, ?, ?, ?,
    ?, ?,
    ?, ?,
    ?, ?, ?, ?
)
ON CONFLICT(symbol, tf, zone_id) DO UPDATE SET
    kind = excluded.kind,
    construct = excluded.construct,
    direction = excluded.direction,
    state = excluded.state,
    bottom = excluded.bottom,
    top = excluded.top,
    poc = excluded.poc,
    val = excluded.val,
    vah = excluded.vah,
    structure_low = excluded.structure_low,
    structure_high = excluded.structure_high,
    end_ts = excluded.end_ts,
    swept_ts = excluded.swept_ts,
    trap_ts = COALESCE(excluded.trap_ts, structural_zones.trap_ts),
    double_trap_ts = COALESCE(excluded.double_trap_ts, structural_zones.double_trap_ts),
    first_touch_ts = COALESCE(excluded.first_touch_ts, structural_zones.first_touch_ts),
    touches = excluded.touches,
    original_direction = COALESCE(
        structural_zones.original_direction, excluded.original_direction
    ),
    flipped_direction = excluded.flipped_direction,
    original_structure_low = COALESCE(
        structural_zones.original_structure_low, excluded.original_structure_low
    ),
    original_structure_high = COALESCE(
        structural_zones.original_structure_high, excluded.original_structure_high
    ),
    impulsive_break = excluded.impulsive_break,
    deepest_contact = excluded.deepest_contact,
    volume_source_tf = excluded.volume_source_tf,
    updated_at_ms = excluded.updated_at_ms
WHERE excluded.updated_at_ms >= structural_zones.updated_at_ms;
"""


_HISTORY_FIELDS = (
    "state", "direction", "bottom", "top", "poc", "val", "vah",
    "structure_low", "structure_high", "first_touch_ts", "flipped_direction", "impulsive_break",
)
_HISTORY_SQL = """
INSERT OR REPLACE INTO structural_zone_history (
    symbol, tf, zone_id, effective_ts, state, direction, bottom, top, poc, val, vah,
    structure_low, structure_high, first_touch_ts, flipped_direction, impulsive_break
)
SELECT z.symbol, z.tf, z.zone_id, z.updated_at_ms, z.state, z.direction, z.bottom, z.top, z.poc,
       z.val, z.vah, z.structure_low, z.structure_high, z.first_touch_ts, z.flipped_direction,
       z.impulsive_break
FROM structural_zones z
LEFT JOIN structural_zone_history h
  ON h.symbol=z.symbol AND h.tf=z.tf AND h.zone_id=z.zone_id
 AND h.effective_ts = (
     SELECT MAX(effective_ts) FROM structural_zone_history
     WHERE symbol=z.symbol AND tf=z.tf AND zone_id=z.zone_id
 )
WHERE z.symbol=? AND z.tf=? AND z.zone_id=? AND z.updated_at_ms=?
  AND (z.state, z.direction, z.bottom, z.top, z.poc, z.val, z.vah, z.structure_low,
       z.structure_high, z.first_touch_ts, z.flipped_direction, z.impulsive_break)
      IS NOT (h.state, h.direction, h.bottom, h.top, h.poc, h.val, h.vah, h.structure_low,
              h.structure_high, h.first_touch_ts, h.flipped_direction, h.impulsive_break)
"""


def _persist_rows(conn: sqlite3.Connection, rows: Sequence[tuple[object, ...]]) -> None:
    conn.executemany(_UPSERT_SQL, rows)
    conn.executemany(_HISTORY_SQL, ((r[0], r[1], r[2], r[-1]) for r in rows))


def _idx_to_ts(idx: int | None, open_ts_list: list[int]) -> int | None:
    if idx is None or idx < 0 or idx >= len(open_ts_list):
        return None
    return open_ts_list[idx]


def _opt_float(value: object) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    return None


def _opt_int(value: object) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value)
    return None


def _opt_dir(value: object) -> ZoneDirection | None:
    if value == "BULL":
        return "BULL"
    if value == "BEAR":
        return "BEAR"
    return None


def _row_to_zone(vals: dict[str, Any]) -> tuple[LiquidityZone, int]:
    kind = _VALID_KINDS.get(str(vals["kind"]), "BASE")
    construct = _VALID_CONSTRUCTS.get(str(vals["construct"]), "PURE_BASE")
    state = _VALID_STATES.get(str(vals["state"]), "ACTIVE")
    direction: ZoneDirection = "BULL" if str(vals["direction"]) == "BULL" else "BEAR"
    ft_ts = _opt_int(vals["first_touch_ts"])
    tr_ts = _opt_int(vals["trap_ts"])
    dt_ts = _opt_int(vals["double_trap_ts"])
    epoch_ts = dt_ts if state == "DOUBLE_TRAP" else (tr_ts if state == "TRAP" else None)
    first_touch_idx = (
        -10 if (ft_ts is not None and (epoch_ts is None or ft_ts >= epoch_ts)) else None
    )
    zone = LiquidityZone(
        zone_id=str(vals["zone_id"]),
        kind=kind,
        construct=construct,
        direction=direction,
        state=state,
        start_idx=0,
        end_idx=0,
        confirmed_idx=0,
        start_ts=int(vals["start_ts"]),
        end_ts=int(vals["end_ts"]),
        confirmed_ts=int(vals["confirmed_ts"]),
        top=float(vals["top"]),
        bottom=float(vals["bottom"]),
        poc=float(vals["poc"]),
        touches=int(vals["touches"]),
        swept_idx=None,
        swept_ts=_opt_int(vals["swept_ts"]),
        trap_idx=None,
        original_direction=_opt_dir(vals["original_direction"]),
        flipped_direction=_opt_dir(vals["flipped_direction"]),
        structure_low=_opt_float(vals["structure_low"]),
        structure_high=_opt_float(vals["structure_high"]),
        first_touch_idx=first_touch_idx,
        impulsive_break=bool(vals["impulsive_break"]),
        val=_opt_float(vals["val"]),
        vah=_opt_float(vals["vah"]),
        wick_poke_idx=None,
        deepest_contact=_opt_float(vals["deepest_contact"]),
        double_trap_idx=None,
        original_structure_low=_opt_float(vals["original_structure_low"]),
        original_structure_high=_opt_float(vals["original_structure_high"]),
        volume_source_tf=str(vals["volume_source_tf"] or ""),
    )
    return zone, int(vals["updated_at_ms"])


def _zone_row(
    symbol: str,
    tf: Timeframe,
    zone: LiquidityZone,
    open_ts_list: list[int],
    updated_at_ms: int,
    *,
    preserved_trap_ts: int | None = None,
    preserved_double_trap_ts: int | None = None,
    preserved_first_touch_ts: int | None = None,
) -> tuple[object, ...]:
    trap_ts = _idx_to_ts(zone.trap_idx, open_ts_list)
    if trap_ts is None:
        trap_ts = preserved_trap_ts
    double_trap_ts = _idx_to_ts(zone.double_trap_idx, open_ts_list)
    if double_trap_ts is None:
        double_trap_ts = preserved_double_trap_ts
    first_touch_ts = _idx_to_ts(zone.first_touch_idx, open_ts_list)
    if first_touch_ts is None:
        first_touch_ts = preserved_first_touch_ts
    orig_dir = zone.original_direction or (zone.direction if zone.state == "ACTIVE" else None)
    orig_sl = (
        zone.original_structure_low
        if zone.original_structure_low is not None
        else (zone.structure_low if zone.state == "ACTIVE" else None)
    )
    orig_sh = (
        zone.original_structure_high
        if zone.original_structure_high is not None
        else (zone.structure_high if zone.state == "ACTIVE" else None)
    )
    return (
        symbol,
        tf,
        zone.zone_id,
        zone.kind,
        zone.construct,
        zone.direction,
        zone.state,
        zone.bottom,
        zone.top,
        zone.poc,
        zone.val,
        zone.vah,
        zone.structure_low,
        zone.structure_high,
        zone.start_ts,
        zone.end_ts,
        zone.confirmed_ts,
        zone.swept_ts,
        trap_ts,
        double_trap_ts,
        first_touch_ts,
        zone.touches,
        orig_dir,
        zone.flipped_direction,
        orig_sl,
        orig_sh,
        1 if zone.impulsive_break else 0,
        zone.deepest_contact,
        zone.volume_source_tf,
        updated_at_ms,
    )


def upsert_structural_zones(
    writer: DBWriter,
    symbol: str,
    tf: Timeframe,
    zones: Sequence[LiquidityZone],
    open_ts_arr: Sequence[int],
    *,
    as_of_close_ms: int,
) -> None:
    """Persist current-window detected zones idempotently."""
    if not zones:
        return
    ts_list = [int(x) for x in open_ts_arr]
    rows = [_zone_row(symbol, tf, z, ts_list, as_of_close_ms) for z in zones]
    with writer.transaction(defer_checkpoint=True) as conn:
        _persist_rows(conn, rows)


def _reconstruct_zone_at(
    zone: LiquidityZone,
    *,
    updated: int,
    as_of_ms: int,
    ft_ts: int | None,
    tr_ts: int | None,
    dt_ts: int | None,
    sw_ts: int | None,
) -> tuple[LiquidityZone, int, int | None, int | None, int | None] | None:
    """Deterministically reconstruct a structural zone strictly as of `as_of_ms`."""
    if sw_ts is not None and sw_ts <= as_of_ms:
        return None
    if (
        sw_ts is None and updated <= as_of_ms
        and zone.state not in ("ACTIVE", "TRAP", "DOUBLE_TRAP")
    ):
        return None
    original = zone.original_direction or zone.direction
    if dt_ts is not None and dt_ts > as_of_ms:
        dt_ts = None
    if tr_ts is not None and tr_ts > as_of_ms:
        tr_ts = None
    # The registry retains the previous double trap even after a new flip.
    if dt_ts is not None and tr_ts is not None and tr_ts > dt_ts:
        dt_ts = None
    epoch = dt_ts if dt_ts is not None else tr_ts
    if ft_ts is not None and (ft_ts > as_of_ms or (epoch is not None and ft_ts < epoch)):
        ft_ts = None
    state: ZoneState = "DOUBLE_TRAP" if dt_ts is not None else (
        "TRAP" if tr_ts is not None else "ACTIVE"
    )
    # Repeated flips can return to the initial direction. Use the recorded
    # polarity only for the transition that is already visible at this cutoff.
    flipped: ZoneDirection = "BEAR" if original == "BULL" else "BULL"
    if state == "TRAP" and zone.state == "TRAP":
        flipped = zone.flipped_direction or zone.direction
    low = zone.original_structure_low
    high = zone.original_structure_high
    zone = replace(
        zone,
        state=state,
        direction=flipped if state == "TRAP" else original,
        flipped_direction=flipped if state == "TRAP" else None,
        impulsive_break=state == "TRAP",
        structure_low=None if state == "TRAP" else (low if low is not None else zone.structure_low),
        structure_high=None if state == "TRAP" else (
            high if high is not None else zone.structure_high
        ),
        swept_ts=None,
        first_touch_idx=-10 if ft_ts is not None else None,
        deepest_contact=zone.deepest_contact if updated <= as_of_ms else None,
    )
    return zone, min(updated, as_of_ms), tr_ts, dt_ts, ft_ts


def _historical_rows(
    db: DBWriter | ReadOnlyPool,
    symbol: str,
    tf: Timeframe,
    before: int | None,
    confirmed: int,
    cutoff: int,
) -> list[sqlite3.Row]:
    params = (symbol, tf, before, before, confirmed)
    if db.fetchone("SELECT 1 FROM sqlite_master WHERE name='structural_zone_history'") is None:
        return db.fetchall(
            """SELECT * FROM structural_zones WHERE symbol=? AND tf=?
               AND (? IS NULL OR start_ts < ?) AND confirmed_ts <= ? ORDER BY confirmed_ts""",
            params,
        )
    return db.fetchall(
        """SELECT z.*, h.effective_ts, h.state AS hist_state, h.direction AS hist_direction,
                  h.bottom AS hist_bottom, h.top AS hist_top, h.poc AS hist_poc, h.val AS hist_val,
                  h.vah AS hist_vah, h.structure_low AS hist_structure_low,
                  h.structure_high AS hist_structure_high, h.first_touch_ts AS hist_first_touch_ts,
                  h.flipped_direction AS hist_flipped_direction,
                  h.impulsive_break AS hist_impulsive_break
            FROM structural_zones z
            LEFT JOIN structural_zone_history h
              ON h.symbol=z.symbol AND h.tf=z.tf AND h.zone_id=z.zone_id
             AND h.effective_ts=(
                 SELECT MAX(effective_ts) FROM structural_zone_history
                 WHERE symbol=z.symbol AND tf=z.tf AND zone_id=z.zone_id AND effective_ts<=?
             )
            WHERE z.symbol=? AND z.tf=? AND (? IS NULL OR z.start_ts < ?) AND z.confirmed_ts <= ?
              AND (h.state IN ('ACTIVE','TRAP','DOUBLE_TRAP') OR NOT EXISTS (
                  SELECT 1 FROM structural_zone_history
                  WHERE symbol=z.symbol AND tf=z.tf AND zone_id=z.zone_id
              ))
            ORDER BY z.confirmed_ts""",
        (cutoff, *params),
    )


def _apply_snapshot(vals: dict[str, Any], effective: int, cutoff: int) -> None:
    vals.update((name, vals["hist_" + name]) for name in _HISTORY_FIELDS)
    # A change timestamp can predate hundreds of observed, unchanged bars.
    vals["swept_ts"] = None
    if vals["updated_at_ms"] > cutoff:
        vals["updated_at_ms"] = cutoff
        vals["deepest_contact"] = None
    for key in ("trap_ts", "double_trap_ts"):
        if vals[key] is not None and vals[key] > effective:
            vals[key] = None


def merge_structural_memory(
    liq: LiquidityDetectorResult, memory: Sequence[LiquidityZone], tf: str
) -> LiquidityDetectorResult:
    """Prefer detected events, then the longest stored base for each confirmation."""
    if not memory:
        return liq
    if not is_timeframe(tf):
        raise ValueError(f"Invalid structural timeframe: {tf}")
    step = TF_MS[tf]

    def event(zone: LiquidityZone) -> tuple[int, str]:
        # A single close can confirm both a macro box (23+ bars) and a compact box.
        # Left trimming can change BASE to MICRO_BASE or RANGE for the same exit.
        if zone.kind in ("PP", "WICK_REJECTION"):
            return zone.confirmed_ts, zone.kind
        return zone.confirmed_ts, "macro" if zone.end_ts - zone.start_ts >= 22 * step else "box"

    seen = {event(z) for z in liq.zones}
    extra: list[LiquidityZone] = []
    for zone in sorted(memory, key=lambda z: (z.confirmed_ts, z.start_ts)):
        key = event(zone)
        if key not in seen:
            extra.append(zone)
            seen.add(key)
    if not extra:
        return liq
    bull = liq.active_bull_count.copy()
    bear = liq.active_bear_count.copy()
    mit = liq.mitigated_signal.copy()
    for zone in extra:
        if zone.state in ("ACTIVE", "TRAP", "DOUBLE_TRAP"):
            counts = bull if zone.direction == "BULL" else bear
            counts[-1] += 1
        elif zone.state == "MITIGATED":
            mit[-1] = True
    return replace(
        liq,
        zones=tuple(extra) + liq.zones,
        active_bull_count=bull,
        active_bear_count=bear,
        mitigated_signal=mit,
    )


def _window_indices(zone: LiquidityZone, bars: OHLCVArrays) -> LiquidityZone:
    """A missing detector prefix need not mean that the base has left the window."""
    if zone.start_ts < bars.open_ts[0]:
        return replace(zone, confirmed_idx=-1)
    return replace(
        zone,
        start_idx=int(bars.open_ts.searchsorted(zone.start_ts)),
        end_idx=int(bars.open_ts.searchsorted(zone.end_ts)),
        confirmed_idx=int(bars.open_ts.searchsorted(zone.confirmed_ts, side="right")) - 1,
    )


def load_active_structural_zones(
    db: DBWriter | ReadOnlyPool,
    symbol: str,
    tf: Timeframe,
    *,
    window: OHLCVArrays | None = None,
    max_confirmed_ts: int | None = None,
    max_updated_ts: int | None = None,
) -> list[tuple[LiquidityZone, int, int | None, int | None, int | None]]:
    """Load persisted active/trap zones with causal historical reconstruction at `as_of_ms`."""
    # A rolling window may have dropped the detector's pre-base context. For a shorter
    # backfill, recompute visible structures from the healed candles instead.
    before_open_ts = (
        int(window.open_ts[0]) if window is not None and 0 < len(window) < CANONICAL_CALC_WINDOW
        else None
    )
    if max_updated_ts is None:
        raw_rows = db.fetchall(
            """SELECT * FROM structural_zones
               WHERE symbol=? AND tf=? AND state IN ('ACTIVE', 'TRAP', 'DOUBLE_TRAP')
                 AND (? IS NULL OR start_ts < ?)
                 AND (? IS NULL OR confirmed_ts <= ?)
               ORDER BY confirmed_ts ASC""",
            (symbol, tf, before_open_ts, before_open_ts, max_confirmed_ts, max_confirmed_ts),
        )
    else:
        eff_max_confirmed = (
            min(max_confirmed_ts, max_updated_ts)
            if max_confirmed_ts is not None
            else max_updated_ts
        )
        raw_rows = _historical_rows(
            db, symbol, tf, before_open_ts, eff_max_confirmed, max_updated_ts
        )
    out: list[tuple[LiquidityZone, int, int | None, int | None, int | None]] = []
    for row in raw_rows:
        vals: dict[str, Any] = dict(row)
        effective = _opt_int(vals.get("effective_ts"))
        if effective is not None and max_updated_ts is not None:
            _apply_snapshot(vals, effective, max_updated_ts)
        zone, updated = _row_to_zone(vals)
        if window is not None and len(window):
            zone = _window_indices(zone, window)
        ft_ts = _opt_int(vals["first_touch_ts"])
        tr_ts = _opt_int(vals["trap_ts"])
        dt_ts = _opt_int(vals["double_trap_ts"])
        sw_ts = _opt_int(vals["swept_ts"])
        if max_updated_ts is not None and effective is None:
            rebuilt = _reconstruct_zone_at(
                zone,
                updated=updated,
                as_of_ms=max_updated_ts,
                ft_ts=ft_ts,
                tr_ts=tr_ts,
                dt_ts=dt_ts,
                sw_ts=sw_ts,
            )
            if rebuilt is None:
                continue
            out.append(rebuilt)
        else:
            out.append((zone, updated, tr_ts, dt_ts, ft_ts))
    return out


_EMPTY_ZONES: frozenset[str] = frozenset()


def prune_terminal_structural_zones(
    writer: DBWriter,
    *,
    cutoff_ms: int,
    keep_zone_ids: Set[str] = _EMPTY_ZONES,
) -> int:
    """Delete old terminal structural zones while keeping active/trap & pinned zones."""
    keep_set = {z for z in keep_zone_ids if z}
    with writer.transaction(defer_checkpoint=True) as conn:
        if not keep_set:
            cur = conn.execute(
                """DELETE FROM structural_zones
                   WHERE state IN ('MITIGATED', 'INVALIDATED', 'CHOPPED', 'UNKNOWN')
                     AND updated_at_ms < ?""",
                (cutoff_ms,),
            )
            return int(cur.rowcount or 0)
        cand_rows = conn.execute(
            """SELECT symbol, tf, zone_id FROM structural_zones
               WHERE state IN ('MITIGATED', 'INVALIDATED', 'CHOPPED', 'UNKNOWN')
                 AND updated_at_ms < ?""",
            (cutoff_ms,),
        ).fetchall()
        to_delete = [
            (str(r[0]), str(r[1]), str(r[2]))
            for r in cand_rows
            if str(r[2]) not in keep_set
        ]
        if not to_delete:
            return 0
        conn.executemany(
            "DELETE FROM structural_zones WHERE symbol=? AND tf=? AND zone_id=?",
            to_delete,
        )
        return len(to_delete)


def sync_structural_zones(
    writer: DBWriter,
    symbol: str,
    tf: Timeframe,
    liq: LiquidityDetectorResult,
    ohlcv: OHLCVArrays,
    *,
    now_ms: int,
) -> tuple[LiquidityZone, ...]:
    """Persist new zones and incrementally advance aged zones beyond the 500-bar window."""
    if len(ohlcv) == 0:
        return ()
    ts_list = [int(x) for x in ohlcv.open_ts.tolist()]
    last_close_ts = (
        int(ohlcv.close_ts[-1])
        if ohlcv.close_ts is not None
        else ts_list[-1] + TF_MS[tf] - 1
    )
    as_of_ms = max(last_close_ts, 0)
    del now_ms
    # Never mutate DB or leak future states when evaluating an older historical bar.
    latest_row = writer.fetchone(
        "SELECT MAX(updated_at_ms) FROM structural_zones WHERE symbol=? AND tf=?",
        (symbol, tf),
    )
    latest_updated = (
        int(latest_row[0]) if latest_row is not None and latest_row[0] is not None else 0
    )
    is_historical = latest_updated > as_of_ms
    current_ids = {z.zone_id for z in liq.zones}
    if not is_historical:
        upsert_structural_zones(writer, symbol, tf, liq.zones, ts_list, as_of_close_ms=as_of_ms)

    aged_entries = load_active_structural_zones(
        writer,
        symbol,
        tf,
        window=ohlcv,
        max_confirmed_ts=as_of_ms,
        max_updated_ts=as_of_ms if is_historical else None,
    )
    if not aged_entries:
        return ()

    restored: list[LiquidityZone] = []
    unknown: list[str] = []
    updated_rows: list[tuple[object, ...]] = []
    for zone, updated_ms, trap_ts, dt_ts, ft_ts in aged_entries:
        if zone.zone_id in current_ids:
            continue
        advance_after = max(zone.confirmed_ts, updated_ms)
        if ts_list[0] > advance_after + TF_MS[tf]:
            LOGGER.debug(
                "Missing %s %s bars after %d for %s", symbol, tf, advance_after, zone.zone_id
            )
            if not is_historical:
                unknown.append(zone.zone_id)
            continue
        current = zone
        prev_state = zone.state
        if last_close_ts > advance_after:
            advanced = advance_zone_across_bars(
                zone, ohlcv, after_ts_ms=advance_after, stop_on_flip=False
            )
            if not is_historical:
                updated_rows.append(
                    _zone_row(
                        symbol,
                        tf,
                        advanced,
                        ts_list,
                        as_of_ms,
                        preserved_trap_ts=trap_ts,
                        preserved_double_trap_ts=dt_ts,
                        preserved_first_touch_ts=ft_ts,
                    )
                )
            current = advanced
        if current.state in ("ACTIVE", "TRAP", "DOUBLE_TRAP") or (
            prev_state in ("ACTIVE", "TRAP", "DOUBLE_TRAP") and current.state == "MITIGATED"
        ):
            restored.append(replace(current, confirmed_idx=zone.confirmed_idx))

    if updated_rows or unknown:
        with writer.transaction(defer_checkpoint=True) as conn:
            _persist_rows(conn, updated_rows)
            conn.executemany(
                """UPDATE structural_zones SET state='UNKNOWN', updated_at_ms=?
                   WHERE symbol=? AND tf=? AND zone_id=? AND updated_at_ms<=?""",
                ((as_of_ms, symbol, tf, zid, as_of_ms) for zid in unknown),
            )
            conn.executemany(_HISTORY_SQL, ((symbol, tf, zid, as_of_ms) for zid in unknown))
    return tuple(restored)
