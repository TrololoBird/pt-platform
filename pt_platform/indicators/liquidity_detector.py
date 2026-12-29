"""Causal liquidity levels and retests from closed bars of one timeframe."""

from __future__ import annotations

from dataclasses import dataclass, replace
from typing import Literal

import numpy as np

from pt_platform.core.types import TF_MS, is_timeframe
from pt_platform.indicators.accumulation import (
    MAX_RANGE_WIDTH,
    Accumulation,
    compact_body_range,
    find_accumulation,
    fixed_range_profile,
)
from pt_platform.indicators.common import (
    BoolArr,
    IntArr,
    OHLCVArrays,
    atr_wilder,
)
from pt_platform.indicators.structure_evidence import LevelEvidence, LevelHistory
from pt_platform.indicators.swing_breaks import BreakOrigin, confirmed_breaks

ZoneKind = Literal["BASE", "MICRO_BASE", "RANGE", "PP", "WICK_REJECTION"]
ZoneConstruct = Literal[
    "PURE_BASE",
    "BASE_PLUS_BASE",
    "BASE_ON_BASE",
    "BASE_IN_BASE",
    "RANGE_BOX",
    "PP_TRUE",
    "PP_EARLY",
    "WICK_REJECTION",
]
ZoneState = Literal["ACTIVE", "MITIGATED", "TRAP", "DOUBLE_TRAP", "CHOPPED", "INVALIDATED"]
ZoneDirection = Literal["BULL", "BEAR"]


@dataclass(frozen=True, slots=True)
class BaseOrigin:
    """Native geometry before enclosing stops and later changes of polarity."""

    tf: str
    native_low: float
    native_high: float
    relation: str = "STANDALONE"
    parent_id: str | None = None
    parent_state: str | None = None
    parent_touch_ms: int | None = None
    parent_reaction_ms: int | None = None
    parent_start_ts: int | None = None
    parent_end_ts: int | None = None
    parent_confirmed_ts: int | None = None
    parent_poc: float | None = None
    parent_source_tf: str | None = None
    separate_windows: bool | None = None
    volume_independence: str = "UNKNOWN"
    pp_context_id: str | None = None


@dataclass(frozen=True, slots=True)
class LiquidityZone:
    """Single causally detected liquidity zone and its bar-t lifecycle state."""

    zone_id: str
    kind: ZoneKind
    construct: ZoneConstruct
    direction: ZoneDirection
    state: ZoneState
    start_idx: int
    end_idx: int
    confirmed_idx: int
    start_ts: int
    end_ts: int
    confirmed_ts: int
    top: float
    bottom: float
    poc: float
    touches: int
    swept_idx: int | None = None
    swept_ts: int | None = None
    trap_idx: int | None = None
    original_direction: ZoneDirection | None = None
    flipped_direction: ZoneDirection | None = None
    structure_low: float | None = None
    structure_high: float | None = None
    first_touch_idx: int | None = None
    impulsive_break: bool = False
    val: float | None = None
    vah: float | None = None
    wick_poke_idx: int | None = None
    deepest_contact: float | None = None
    double_trap_idx: int | None = None
    original_structure_low: float | None = None
    original_structure_high: float | None = None
    volume_source_tf: str = ""
    base_origin: BaseOrigin | None = None
    enclosing_id: str | None = None
    enclosing_tf: str | None = None
    break_origin: BreakOrigin | None = None
    history: LevelHistory | None = None

    @property
    def life_facts(self) -> dict[str, str | int | None] | None:
        if self.history is None:
            return None
        return self.history.snapshot()


@dataclass(frozen=True, slots=True)
class FirstTouchEvent:
    """First-touch event of a previously confirmed zone (`confirmed_idx < bar_idx`)."""

    zone: LiquidityZone
    bar_idx: int
    bar_ts: int
    reaction_ok: bool


@dataclass(frozen=True, slots=True)
class LiquidityDetectorResult:
    """Complete causal output of PT Liquidity Detector."""

    zones: tuple[LiquidityZone, ...]
    active_bull_count: IntArr
    active_bear_count: IntArr
    pp_signal: IntArr
    trap_signal: IntArr
    double_trap_signal: IntArr
    mitigated_signal: BoolArr
    wick_poke_signal: IntArr
    first_touch_events: tuple[FirstTouchEvent, ...] = ()


def current_accumulation(ohlcv: OHLCVArrays) -> Accumulation | None:
    """Unbroken boundary structure, without an entry POC or breakout direction."""
    if len(ohlcv) < 4:
        return None
    atr = atr_wilder(ohlcv.high, ohlcv.low, ohlcv.close)
    highs, lows = ohlcv.high.tolist(), ohlcv.low.tolist()
    end = len(ohlcv)
    floor = 0
    while end - floor >= 4:
        box = find_accumulation(highs, lows, end, float(atr[-1]), floor=floor, allow_wide=True)
        if box is None:
            return None
        # An expanded candidate can absorb the external candle as its first visit.
        # Check the preceding window too, using only closed prefixes for the old box.
        start = max(floor, box.start_idx - MAX_RANGE_WIDTH)
        top, bottom = highs[start], lows[start]
        for i in range(start + 1, end):
            if i == box.start_idx + 1:
                start = box.start_idx
                top, bottom = highs[start], lows[start]
            if i - start >= 4 and not bottom <= ohlcv.close[i] <= top:
                prior = find_accumulation(
                    highs, lows, i, float(atr[i - 1]), floor=floor, allow_wide=True,
                )
                if prior and not prior.bottom <= ohlcv.close[i] <= prior.top:
                    above = ohlcv.close[i] > prior.top
                    for j in range(i + 1, end):
                        if (lows[j] > prior.top if above else highs[j] < prior.bottom):
                            floor = j + 1
                            break
                        if prior.bottom <= ohlcv.close[j] <= prior.top:
                            break
                    else:
                        return None
                    if floor > i:
                        break
            top, bottom = max(top, highs[i]), min(bottom, lows[i])
        else:
            return box
    return None


def _forming_bounds(
    forming: Accumulation,
    highs: list[float],
    lows: list[float],
    t: int,
    atr: float,
) -> tuple[float, float]:
    lower, upper = forming.bottom, forming.top
    # Only use repeated edges before both confirming bodies when enough
    # history exists. A short window cannot define repeated boundaries.
    if upper - lower > 3.2 * atr and t - 1 - forming.start_idx >= 3:
        repeated_low = sorted(lows[forming.start_idx : t - 1])[1]
        repeated_high = sorted(highs[forming.start_idx : t - 1])[-2]
        if repeated_low <= repeated_high:
            return repeated_low, repeated_high
    return lower, upper


def _base_origin(
    zone: LiquidityZone, old: LiquidityZone, shape: ZoneConstruct,
) -> BaseOrigin | None:
    origin = zone.base_origin
    if origin is None:
        return None
    separate = old.confirmed_idx < zone.start_idx and old.end_idx < zone.start_idx
    relation = "UNKNOWN"
    touch = old.history.va_ms if old.history else None
    reaction = old.history.reaction_ms if old.history else None
    if separate and old.original_direction == zone.direction and old.state != "TRAP":
        if shape == "BASE_PLUS_BASE" and old.state == "ACTIVE" and old.first_touch_idx is None:
            relation = "TWO_FRESH"
        elif shape == "BASE_ON_BASE" and touch is not None and touch <= zone.end_ts:
            if reaction is not None and zone.start_ts <= reaction <= zone.end_ts:
                relation = "PARENT_REACTED"
            elif zone.start_ts <= touch and (reaction is None or reaction > zone.end_ts):
                relation = "PARENT_TOUCHED"
        elif shape == "BASE_IN_BASE":
            relation = "NESTED_PROFILE"
    return replace(
        origin, relation=relation, parent_id=old.zone_id, parent_state=old.state,
        parent_touch_ms=touch, parent_reaction_ms=reaction,
        parent_start_ts=old.start_ts, parent_end_ts=old.end_ts,
        parent_confirmed_ts=old.confirmed_ts, parent_poc=old.poc,
        parent_source_tf=old.volume_source_tf, separate_windows=separate,
    )


def _combine(zone: LiquidityZone, zones: list[LiquidityZone], atr: float) -> LiquidityZone:
    """Classify adjacent structures and keep the enclosing stop bounds."""
    for old in reversed(zones):
        if old.kind == "PP" and old.construct == "PP_TRUE":
            if (
                zone.base_origin and zone.base_origin.pp_context_id is None
                and old.confirmed_idx < zone.start_idx and old.state == "ACTIVE"
                and old.direction == zone.direction and zone.bottom <= old.top
                and zone.top >= old.bottom
            ):
                zone = replace(
                    zone, base_origin=replace(zone.base_origin, pp_context_id=old.zone_id)
                )
            continue
        if old.kind in ("PP", "WICK_REJECTION") or old.state == "INVALIDATED":
            continue
        if old.confirmed_idx > zone.confirmed_idx or old.start_idx >= zone.start_idx:
            continue
        if old.direction != zone.direction:
            continue
        bull = zone.direction == "BULL"
        near = zone.bottom if bull else zone.top
        far = zone.top if bull else zone.bottom
        inner = zone.bottom >= old.bottom and zone.top <= old.top
        construct: ZoneConstruct
        inner_base = inner and zone.top - zone.bottom < 0.8 * (old.top - old.bottom)
        spent_before_start = old.swept_idx is not None and old.swept_idx < zone.start_idx
        if spent_before_start and not (inner_base and old.state == "CHOPPED"):
            continue
        if not inner_base and old.confirmed_idx >= zone.start_idx:
            continue
        if inner_base:
            construct = "BASE_IN_BASE"
        elif old.state == "CHOPPED" or not (far > old.top if bull else far < old.bottom):
            continue
        elif (
            old.first_touch_idx is not None and old.first_touch_idx < zone.start_idx
            and not (old.state == "MITIGATED" and old.swept_idx is not None
                     and zone.start_idx <= old.swept_idx <= zone.end_idx)
        ):
            # A test during construction can consume the parent as an entry,
            # but it remains a structural boundary of the new accumulation.
            continue
        elif 0 <= (near - old.top if bull else old.bottom - near) <= 0.6 * atr:
            construct = "BASE_PLUS_BASE"
        elif old.bottom <= near <= old.top and (
            near >= (old.val if old.val is not None else old.poc) - 0.2 * atr
            if bull
            else near <= (old.vah if old.vah is not None else old.poc) + 0.2 * atr
        ):
            construct = "BASE_ON_BASE"
        else:
            continue
        return replace(
            zone,
            construct=construct,
            base_origin=_base_origin(zone, old, construct),
            structure_low=min(
                old.structure_low if old.structure_low is not None else old.bottom,
                zone.structure_low if zone.structure_low is not None else zone.bottom,
            ),
            structure_high=max(
                old.structure_high if old.structure_high is not None else old.top,
                zone.structure_high if zone.structure_high is not None else zone.top,
            ),
        )
    return zone


def _find_squeeze_in_direction(
    zone: LiquidityZone,
    levels: list[LiquidityZone],
    h: float,
    low: float,
    direction: ZoneDirection,
    start: int,
) -> int | None:
    bull = direction == "BULL"
    candidates: list[int] = []
    for idx, deep in enumerate(levels):
        crossed_during_squeeze = (
            deep.state == "TRAP" and deep.trap_idx is not None and deep.trap_idx >= start
        )
        deep_direction = deep.original_direction if crossed_during_squeeze else deep.direction
        if deep_direction != direction or deep.kind == "PP" or deep.confirmed_idx >= start:
            continue
        if not (deep.top < zone.bottom if bull else deep.bottom > zone.top):
            continue
        if deep.first_touch_idx is not None and deep.first_touch_idx < start:
            continue
        reacted = (
            deep.state == "MITIGATED" and deep.swept_idx is not None and deep.swept_idx >= start
        )
        deep_lo = (
            deep.val if deep.val is not None and deep.vah is not None else deep.bottom
        )
        deep_hi = (
            deep.vah if deep.val is not None and deep.vah is not None else deep.top
        )
        contacted = deep.state in ("ACTIVE", "TRAP", "DOUBLE_TRAP") and (
            crossed_during_squeeze
            or deep.first_touch_idx is not None
            or (low <= deep_hi and h >= deep_lo)
        )
        if reacted or contacted:
            candidates.append(idx)
    return min(candidates, key=lambda i: levels[i].top if bull else -levels[i].bottom, default=None)


def _squeeze_target(
    zone: LiquidityZone,
    levels: list[LiquidityZone],
    t: int,
    o: float,
    h: float,
    low: float,
    c: float,
) -> tuple[int, bool] | None:
    """R-15 requires an actual deeper level on the same excursion."""
    returning = (
        zone.state == "TRAP"
        and zone.impulsive_break
        and zone.trap_idx is not None
        and t - zone.trap_idx <= 2
    )
    if zone.kind == "PP" or (zone.first_touch_idx is not None and not returning):
        return None
    if returning and zone.original_direction is not None:
        orig_bull = zone.original_direction == "BULL"
        if c > zone.top if orig_bull else c < zone.bottom:
            start = zone.trap_idx if zone.trap_idx is not None else t
            deep_idx = _find_squeeze_in_direction(
                zone, levels, h, low, zone.original_direction, start
            )
            if deep_idx is not None:
                return deep_idx, True
    if zone.first_touch_idx is not None:
        return None
    bull = zone.direction == "BULL"
    crossed = (
        min(o, c) >= zone.top and low < zone.bottom
        if bull
        else max(o, c) <= zone.bottom and h > zone.top
    )
    if not crossed:
        return None
    deep_idx = _find_squeeze_in_direction(zone, levels, h, low, zone.direction, t)
    return (deep_idx, False) if deep_idx is not None else None


def _record_bar(
    old: LiquidityZone, updated: LiquidityZone, ts: int,
    o: float, h: float, low: float, c: float, previous: float,
) -> LiquidityZone:
    history = old.history
    if history is None or old.kind in ("PP", "WICK_REJECTION"):
        return updated
    level = LevelEvidence(old.zone_id, ts, old.bottom, old.top, (), None)
    contact = level.contact(
        low, h, old.val if old.val is not None else old.bottom,
        old.poc, old.vah if old.vah is not None else old.top,
    )
    facts = history.observe(
        level, contact, o, h, low, c, previous,
        reaction=updated.state == "MITIGATED" and old.state != "MITIGATED",
        outer_low=old.structure_low if old.structure_low is not None else old.bottom,
        outer_high=old.structure_high if old.structure_high is not None else old.top,
    )
    return replace(updated, history=facts) if facts != history else updated


def _advance(
    zone: LiquidityZone,
    t: int,
    ts: int,
    o: float,
    h: float,
    low: float,
    c: float,
    closes: list[float],
    atr: float,
) -> tuple[LiquidityZone, FirstTouchEvent | None]:
    updated, event = _transition(zone, t, ts, o, h, low, c, closes, atr)
    previous = closes[t - 1] if t > 0 else o
    return _record_bar(zone, updated, ts, o, h, low, c, previous), event


def _transition(
    zone: LiquidityZone,
    t: int,
    ts: int,
    o: float,
    h: float,
    low: float,
    c: float,
    closes: list[float],
    atr: float,
) -> tuple[LiquidityZone, FirstTouchEvent | None]:
    bull = zone.direction == "BULL"
    top, bottom = zone.top, zone.bottom
    # R-13: a close back through the protected wick cancels the break.
    # Only a traded FRVP level can reverse polarity as a trap.
    if zone.kind == "PP" and (c < bottom if bull else c > top):
        return replace(zone, state="INVALIDATED", swept_idx=t, swept_ts=ts), None
    crossed = o >= top and c < bottom if bull else o <= bottom and c > top
    impulsive = crossed and abs(o - c) >= 0.5 * atr
    # A full body beyond the far value edge flips polarity as a trap after
    # traded traversal, whereas an untraded gap invalidates the old polarity.
    far = (
        (zone.val if zone.val is not None else bottom)
        if bull
        else (zone.vah if zone.vah is not None else top)
    )
    held = max(o, c) < far if bull else min(o, c) > far
    prev_c = closes[t - 1] if t > 0 else o
    traded_cross = (
        (h >= top and low < far if bull else low <= bottom and h > far)
        or (
            zone.deepest_contact is not None
            and (zone.deepest_contact <= far if bull else zone.deepest_contact >= far)
            and ((prev_c <= far or h >= bottom) if bull else (prev_c >= far or low <= top))
        )
    )
    if held and not impulsive and not traded_cross:
        return replace(zone, state="INVALIDATED", swept_idx=t, swept_ts=ts), None
    if impulsive or (held and traded_cross):
        flipped: ZoneDirection = "BEAR" if bull else "BULL"
        return replace(
            zone,
            state="TRAP",
            direction=flipped,
            trap_idx=t,
            double_trap_idx=None,
            flipped_direction=flipped,
            first_touch_idx=None,
            deepest_contact=None,
            original_direction=zone.direction,
            impulsive_break=True,
            structure_low=None,
            structure_high=None,
            original_structure_low=(
                zone.original_structure_low
                if zone.original_structure_low is not None
                else zone.structure_low
            ),
            original_structure_high=(
                zone.original_structure_high
                if zone.original_structure_high is not None
                else zone.structure_high
            ),
        ), None

    if t >= max(zone.confirmed_idx, zone.trap_idx or 0, zone.double_trap_idx or 0) + 3:
        a, b = closes[t - 2], closes[t - 1]
        inside = bottom < a < top and bottom < b < top and bottom < c < top
        alternating = (a < bottom and b > top and c < bottom) or (
            a > top and b < bottom and c > top
        )
        if inside or (alternating and max(abs(a - b), abs(b - c)) < atr):
            return replace(zone, state="CHOPPED", swept_idx=t, swept_ts=ts), None

    contact_bottom = zone.val if zone.val is not None and zone.vah is not None else bottom
    contact_top = zone.vah if zone.val is not None and zone.vah is not None else top
    evidence = LevelEvidence(zone.zone_id, ts, bottom, top, (), None)
    contact = evidence.contact(low, h, contact_bottom, zone.poc, contact_top)
    contacted = contact in ("POC", "VALUE_AREA")
    # A rejection must close clear of the tested value area (or full box for PP).
    poke = low < bottom <= min(o, c) if bull else h > top >= max(o, c)
    depth = zone.deepest_contact
    if contacted:
        price = max(low, contact_bottom) if bull else min(h, contact_top)
        if depth is None or (price < depth if bull else price > depth):
            depth = price
            zone = replace(zone, deepest_contact=depth)
        returned = (
            zone.first_touch_idx is not None
            and t <= zone.first_touch_idx + 2
            and (
                (closes[t - 1] < bottom and c > top)
                if bull
                else (closes[t - 1] > top and c < bottom)
            )
        )
        if poke or returned:
            zone = replace(zone, wick_poke_idx=t)
    # On a counter-directional first touch, the wick alone cannot establish
    # rejection. Count only the move clear of the edge until a later close.
    origin = depth
    if zone.first_touch_idx is None and (c <= o if bull else c >= o):
        origin = top if bull else bottom
    va_span = contact_top - contact_bottom
    reaction = (
        depth is not None
        and origin is not None
        and (c > contact_top if bull else c < contact_bottom)
        and (c - origin if bull else origin - c) >= (min(atr, va_span) if va_span > 0 else atr)
    )
    event = None
    if contacted and zone.first_touch_idx is None:
        event = FirstTouchEvent(zone, t, ts, reaction)
        zone = replace(zone, first_touch_idx=t)
    if reaction:
        zone = replace(zone, state="MITIGATED", swept_idx=t, swept_ts=ts)
    return zone, event


def advance_zone_across_bars(
    zone: LiquidityZone,
    ohlcv: OHLCVArrays,
    *,
    after_ts_ms: int,
    stop_on_flip: bool = True,
) -> LiquidityZone:
    """Advance an immutable zone across closed bars strictly after `after_ts_ms`."""
    n = len(ohlcv)
    if n == 0 or ohlcv.close_ts is None:
        return zone
    atr = atr_wilder(ohlcv.high, ohlcv.low, ohlcv.close).tolist()
    ts_l = ohlcv.open_ts.tolist()
    close_ts_l = ohlcv.close_ts.tolist()
    opens_l = ohlcv.open.tolist()
    highs_l = ohlcv.high.tolist()
    lows_l = ohlcv.low.tolist()
    closes_l = ohlcv.close.tolist()
    confirmed_idx = -1
    for i, cts in enumerate(close_ts_l):
        if cts <= after_ts_ms:
            confirmed_idx = i
        else:
            break
    orig_dir = zone.direction
    cur = replace(zone, confirmed_idx=confirmed_idx)
    for t in range(confirmed_idx + 1, n):
        if cur.first_touch_idx is None and (
            lows_l[t] > cur.top if cur.direction == "BULL" else highs_l[t] < cur.bottom
        ):
            if (
                cur.history and cur.history.pass_ms is not None and cur.history.return_ms is None
            ):
                cur = _record_bar(
                    cur, cur, ts_l[t], opens_l[t], highs_l[t], lows_l[t], closes_l[t],
                    closes_l[t - 1],
                )
            continue
        cur, _ = _advance(
            cur, t, ts_l[t], opens_l[t], highs_l[t], lows_l[t], closes_l[t], closes_l, atr[t]
        )
        if cur.state in ("MITIGATED", "CHOPPED", "INVALIDATED"):
            break
        if stop_on_flip and cur.direction != orig_dir:
            break
    return cur


@dataclass(frozen=True, slots=True)
class LiquidityPrefix:
    identity: tuple[str, str, str]
    inputs: tuple[bytes, ...]
    result: LiquidityDetectorResult


def _structural_inputs(data: OHLCVArrays, end: int) -> tuple[bytes, ...]:
    return tuple(
        a[:end].tobytes()
        for a in (
            data.open_ts,
            data.open,
            data.high,
            data.low,
            data.close,
            data.volume,
        )
    )


def prepare_liquidity_prefix(
    bars: OHLCVArrays, *, symbol: str, tf: str, market: str = "futures"
) -> LiquidityPrefix:
    """Calculate only the already closed part of the next fixed-size window."""
    return LiquidityPrefix(
        (market, symbol, tf),
        _structural_inputs(bars, len(bars)),
        compute_liquidity_detector(bars, market=market, symbol=symbol, tf=tf),
    )


def compute_liquidity_detector(
    ohlcv: OHLCVArrays,
    *,
    market: str = "futures",
    symbol: str = "",
    tf: str = "",
    prefix: LiquidityPrefix | None = None,
    tick_size: float = 0.0,
    volume_bars: OHLCVArrays | None = None,
    volume_source_tf: str = "",
) -> LiquidityDetectorResult:
    """Confirm zones at close and advance only previously established levels."""
    n = len(ohlcv)
    active_bull = np.zeros(n, dtype=np.int64)
    active_bear = np.zeros(n, dtype=np.int64)
    pp_sig = np.zeros(n, dtype=np.int64)
    poke_sig = np.zeros(n, dtype=np.int64)
    trap_sig = np.zeros(n, dtype=np.int64)
    double_trap_sig = np.zeros(n, dtype=np.int64)
    mitigated_sig = np.zeros(n, dtype=np.bool_)
    atr = atr_wilder(ohlcv.high, ohlcv.low, ohlcv.close).tolist()
    ts, opens, closes = ohlcv.open_ts.tolist(), ohlcv.open.tolist(), ohlcv.close.tolist()
    highs, lows = ohlcv.high.tolist(), ohlcv.low.tolist()
    zones: list[LiquidityZone] = []
    active: list[int] = []
    events: list[FirstTouchEvent] = []
    floor = 0
    breaks = confirmed_breaks(ohlcv)
    start_at = 0
    if (
        prefix is not None
        and tick_size <= 0.0
        and volume_bars is None
        and n > 1
        and prefix.identity == (market, symbol, tf)
        and prefix.inputs == _structural_inputs(ohlcv, n - 1)
    ):
        # The exact window (including any corrected OHLCV) must match byte for byte.
        prior = prefix.result
        start_at = n - 1
        zones.extend(prior.zones)
        events.extend(prior.first_touch_events)
        active = [i for i, z in enumerate(zones) if z.state in ("ACTIVE", "TRAP", "DOUBLE_TRAP")]
        floor = max((z.confirmed_idx + 1 for z in zones if z.kind != "PP"), default=0)
        active_bull[:-1] = prior.active_bull_count
        active_bear[:-1] = prior.active_bear_count
        pp_sig[:-1] = prior.pp_signal
        poke_sig[:-1] = prior.wick_poke_signal
        trap_sig[:-1] = prior.trap_signal
        double_trap_sig[:-1] = prior.double_trap_signal
        mitigated_sig[:-1] = prior.mitigated_signal
    macro_floor = max(
        (
            z.confirmed_idx + 1
            for z in zones
            if z.kind != "PP" and z.confirmed_idx - z.start_idx > 22
        ),
        default=0,
    )
    # Rebuild the protected leg from causal pivot confirmations.
    pending = next((item for item in breaks if item[0] >= start_at), None)

    def add(zone: LiquidityZone) -> None:
        key = f"{market}:{symbol}:{tf}:{zone.kind}:{zone.start_ts}:{zone.confirmed_ts}"
        active.append(len(zones))
        history = None
        if zone.kind in ("BASE", "MICRO_BASE", "RANGE"):
            history = LevelHistory(zone.direction, TF_MS[tf] if is_timeframe(tf) else None)
            if zone.val is not None and zone.vah is not None:
                native_closes = closes[zone.start_idx : zone.end_idx + 1]
                min_close, max_close = min(native_closes), max(native_closes)
                for i, parent in enumerate(zones):
                    if parent.history is None or parent.confirmed_ts >= zone.start_ts:
                        continue
                    linked = parent.history.formation(
                        parent.bottom, parent.top, key, zone.start_ts, zone.confirmed_ts,
                        zone.bottom, zone.top, zone.val, zone.vah, zone.direction,
                        min_close, max_close,
                    )
                    if linked is not parent.history:
                        zones[i] = replace(parent, history=linked)
        zones.append(replace(zone, zone_id=key, history=history))

    for t in range(start_at, n):
        o, h, low, c = opens[t], highs[t], lows[t], closes[t]
        remaining: list[int] = []
        consumed: dict[int, ZoneDirection] = {}
        # Resolve R-15 before an L2 can independently react or flip on this bar.
        squeezes: dict[int, bool] = {}
        for idx in active:
            match = _squeeze_target(zones[idx], zones, t, o, h, low, c)
            if match is not None:
                deep, is_returning = match
                squeezes[idx] = is_returning
                z_src = zones[idx]
                squeeze_dir = (
                    z_src.original_direction
                    if is_returning and z_src.original_direction is not None
                    else z_src.direction
                )
                consumed[deep] = squeeze_dir
        # An intermediate level can itself be squeezed on the way to a
        # deeper level; only terminal targets are consumed.
        for idx in squeezes:
            consumed.pop(idx, None)
        for idx in active:
            if idx in consumed:
                continue
            z = zones[idx]
            if idx in squeezes:
                restored_direction = z.original_direction if squeezes[idx] else z.direction
                updated = replace(
                    z,
                    state="DOUBLE_TRAP",
                    direction=restored_direction or z.direction,
                    flipped_direction=None,
                    impulsive_break=False,
                    trap_idx=None,
                    double_trap_idx=t,
                    first_touch_idx=None,
                    deepest_contact=None,
                    structure_low=z.original_structure_low if squeezes[idx] else z.structure_low,
                    structure_high=z.original_structure_high if squeezes[idx] else z.structure_high,
                    original_structure_low=None,
                    original_structure_high=None,
                )
                updated = _record_bar(z, updated, ts[t], o, h, low, c, closes[t - 1])
                event = None
            elif z.first_touch_idx is None and (
                low > z.top if z.direction == "BULL" else h < z.bottom
            ):
                if z.history and z.history.pass_ms is not None and z.history.return_ms is None:
                    zones[idx] = _record_bar(z, z, ts[t], o, h, low, c, closes[t - 1])
                remaining.append(idx)
                continue
            else:
                updated, event = _advance(z, t, ts[t], o, h, low, c, closes, atr[t])
            zones[idx] = updated
            if updated.wick_poke_idx == t:
                poke_sig[t] = 1 if z.direction == "BULL" else -1
            if event is not None:
                events.append(event)
            if updated.state == "MITIGATED":
                mitigated_sig[t] = True
                continue
            if updated.state in ("CHOPPED", "INVALIDATED"):
                continue
            if updated.trap_idx == t:
                trap_sig[t] = 1 if updated.direction == "BULL" else -1
            if updated.double_trap_idx == t:
                double_trap_sig[t] = 1 if updated.direction == "BULL" else -1
            remaining.append(idx)
        for idx, squeeze_dir in consumed.items():
            if zones[idx].state != "MITIGATED":
                target_zone = zones[idx]
                restored = (
                    target_zone.original_direction
                    if target_zone.state == "TRAP"
                    and target_zone.original_direction is not None
                    and target_zone.direction != squeeze_dir
                    else target_zone.direction
                )
                observed = _record_bar(
                    target_zone, target_zone, ts[t], o, h, low, c, closes[t - 1],
                )
                zones[idx] = replace(
                    observed,
                    state="MITIGATED",
                    direction=restored,
                    swept_idx=t,
                    swept_ts=ts[t],
                )
                mitigated_sig[t] = True
        active = remaining

        if abs(c - o) >= 0.45 * atr[t]:
            macro = (
                find_accumulation(
                    highs,
                    lows,
                    t,
                    atr[t],
                    floor=macro_floor,
                    min_width=23,
                    exit_close=c,
                    min_touches=4,
                )
                if tf in ("4h", "1d", "1w")
                else None
            )
            box = find_accumulation(
                highs,
                lows,
                t,
                atr[t],
                floor=floor,
                exit_close=c,
                max_width=MAX_RANGE_WIDTH if not tf else 22,
                exit_margin=0.15 if tf == "1h" else 0.5,
                min_touches=4,
            )
            # Compact hourly ranges can have isolated, long shadows on both sides.
            # Confirm a close outside every body. Keep all wicks for FRVP and risk.
            body_box = None
            if box is None and tf == "1h" and t >= 7 and t - floor >= 6:
                body_box = compact_body_range(
                    opens, closes, t, max(0, floor - 1), atr[t], min_touches=4
                )
                if body_box:
                    start = body_box.start_idx
                    box = replace(body_box, bottom=min(lows[start:t]), top=max(highs[start:t]))
            for confirmed in (macro, box):
                if (
                    confirmed is None
                    or (
                        profile := fixed_range_profile(
                            ohlcv,
                            confirmed,
                            tick_size=tick_size,
                            volume_bars=volume_bars,
                            volume_source_tf=volume_source_tf,
                            native_tf=tf,
                        )
                    )
                    is None
                ):
                    continue
                is_body_box = confirmed is box and body_box is not None
                boundary = body_box if is_body_box and body_box is not None else confirmed
                start = confirmed.start_idx
                zone_bottom, zone_top = confirmed.bottom, confirmed.top
                stop_low: float | None = None
                stop_high: float | None = None
                if is_body_box:
                    body_min = min(*opens[start:t], *closes[start:t])
                    body_max = max(*opens[start:t], *closes[start:t])
                    zone_bottom = min(body_min, profile.val)
                    zone_top = max(body_max, profile.vah)
                    if zone_bottom <= c <= zone_top:
                        continue
                    stop_low = confirmed.bottom
                    stop_high = confirmed.top
                kind: ZoneKind = (
                    "RANGE"
                    if confirmed.top - confirmed.bottom > 2.5 * atr[t]
                    else "MICRO_BASE"
                    if t - start < 7
                    else "BASE"
                )
                direction: ZoneDirection = "BULL" if c > boundary.top else "BEAR"
                zone = LiquidityZone(
                    "",
                    kind,
                    "RANGE_BOX" if kind == "RANGE" else "PURE_BASE",
                    direction,
                    "ACTIVE",
                    start,
                    t - 1,
                    t,
                    ts[start],
                    ts[t - 1],
                    ts[t],
                    zone_top,
                    zone_bottom,
                    profile.poc,
                    confirmed.touches,
                    structure_low=stop_low,
                    structure_high=stop_high,
                    val=profile.val,
                    vah=profile.vah,
                    original_direction=direction,
                    volume_source_tf=profile.volume_source_tf,
                    base_origin=BaseOrigin(tf, confirmed.bottom, confirmed.top),
                )
                zone = _combine(zone, zones, atr[t])
                add(zone)
                floor = t + 1
                if t - start > 22:
                    macro_floor = floor
        while pending is not None and pending[0] == t:
            turn = pending[1]
            p = turn.pivot
            body = turn.first_body_idx
            # A local break inside an unbroken range is not a reversal.
            pending = next(breaks, None)
            if body is None or not p < turn.leg_idx <= turn.armed_idx <= t:
                continue
            forming = find_accumulation(highs, lows, t + 1, atr[t], floor=floor, allow_wide=True)
            if forming is not None and forming.bottom <= turn.bottom <= turn.top <= forming.top:
                lower, upper = _forming_bounds(forming, highs, lows, t, atr[t])
                if lower <= c <= upper:
                    continue
            direction = "BULL" if turn.bull else "BEAR"
            base = next(
                (
                    z
                    for z in reversed(zones)
                    if z.kind != "PP"
                    and z.direction == direction
                    and z.confirmed_idx >= p
                    and z.bottom <= (turn.top + turn.bottom) / 2 <= z.top
                    and z.state == "ACTIVE"
                ),
                None,
            )
            stop_low = (
                min(
                    base.structure_low if base.structure_low is not None else base.bottom,
                    turn.bottom,
                )
                if base
                else (
                    min(turn.extreme, float(np.min(ohlcv.low[p : t + 1])))
                    if turn.bull
                    else turn.bottom
                )
            )
            stop_high = (
                max(base.structure_high if base.structure_high is not None else base.top, turn.top)
                if base
                else (
                    turn.top
                    if turn.bull
                    else max(turn.extreme, float(np.max(ohlcv.high[p : t + 1])))
                )
            )
            add(
                LiquidityZone(
                    "",
                    "PP",
                    "PP_EARLY" if turn.early else "PP_TRUE",
                    direction,
                    "ACTIVE",
                    p,
                    p,
                    t,
                    ts[p],
                    ts[p],
                    ts[t],
                    turn.top,
                    turn.bottom,
                    (turn.top + turn.bottom) / 2,
                    1,
                    structure_low=stop_low,
                    structure_high=stop_high,
                    original_direction=direction,
                    break_origin=BreakOrigin(
                        tf, ts[turn.previous_idx], ts[p], ts[turn.leg_idx],
                        ts[turn.armed_idx], ts[body], ts[t], base.zone_id if base else None,
                    ),
                )
            )
            pp_sig[t] = 1 if turn.bull else -1

        bulls = sum(zones[i].direction == "BULL" for i in active)
        active_bull[t], active_bear[t] = bulls, len(active) - bulls
    return LiquidityDetectorResult(
        tuple(zones),
        active_bull,
        active_bear,
        pp_sig,
        trap_sig,
        double_trap_sig,
        mitigated_sig,
        poke_sig,
        tuple(events),
    )
