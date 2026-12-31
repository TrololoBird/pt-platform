from dataclasses import replace

import numpy as np
import pytest

from pt_platform.core.json_codec import loads
from pt_platform.core.types import TF_MS
from pt_platform.indicators.accumulation import Accumulation, find_accumulation, fixed_range_profile
from pt_platform.indicators.liquidity_detector import _combine, compute_liquidity_detector
from pt_platform.strategies.higher_timeframes import Context, Frame
from pt_platform.strategies.profile_strategy import (
    _protected_zone,
    evaluate_profile_strategy_detailed,
    structural_stop,
    structural_target,
)
from tests.test_strategies import _context, _make_base_breakout_and_retest
from tests.test_structures import BASE, BREAK, Bar, bars


def test_unfinished_large_swing_is_not_a_range() -> None:
    highs = [110.0, 90.5] * 45
    lows = [109.5, 90.0] * 45
    assert find_accumulation(highs, lows, 90, 1.0, allow_wide=True) is None
    assert find_accumulation(highs, lows, 90, 1.0, exit_close=112) is None
    assert find_accumulation(highs, lows, 90, 4.0, exit_close=113) is not None
    assert find_accumulation(highs, lows, 90, float("nan"), allow_wide=True) is None


def test_value_area_equidistant_tie_selects_above_poc() -> None:
    data = bars([(1.5, 1.5, 1.5, 1.5), (2.5, 2.5, 2.5, 2.5), (3.5, 3.5, 3.5, 3.5)])
    data.volume[:] = [3, 5, 3]
    profile = fixed_range_profile(data, Accumulation(0, 2, 0, 5, 4), rows=5)
    assert profile is not None
    assert (profile.poc, profile.val, profile.vah) == (2.5, 2, 4)


def test_chopped_parent_keeps_stop_of_nested_new_base() -> None:
    zone = _context().frames[0].zones[0]
    parent = replace(zone, state="CHOPPED", swept_idx=10, bottom=90, top=110)
    child = replace(zone, start_idx=20, bottom=99, top=101)
    combined = _combine(child, [parent], 1.0)
    assert combined.construct == "BASE_IN_BASE"
    assert (combined.structure_low, combined.structure_high) == (90, 110)


@pytest.mark.parametrize("bull", [True, False])
def test_pp_stop_always_outside_its_wick(bull: bool) -> None:
    pp = replace(
        _context().frames[0].zones[0],
        kind="PP",
        construct="PP_TRUE",
        direction="BULL" if bull else "BEAR",
        bottom=90,
        top=110,
        structure_low=99,
        structure_high=101,
    )
    assert structural_stop(pp) == (87 if bull else 113)


def test_all_enclosing_htf_parents_protect_stop() -> None:
    zone = _context().frames[0].zones[0]
    smallest = replace(zone, bottom=100, top=110)
    big = replace(zone, bottom=90, top=130)
    context = Context((Frame("1h", 0, (smallest,)), Frame("4h", 0, (big,))))
    child, label = _protected_zone(zone, context, 5)
    assert label and label.startswith("1h")
    assert (child.structure_low, child.structure_high) == (90, 130)


@pytest.mark.parametrize("single", [True, False])
def test_squeeze_cannot_rearm_a_consumed_structure(single: bool) -> None:
    upper = [(o + 4, h + 4, low + 4, c + 4) for o, h, low, c in BASE]
    squeeze: list[Bar] = (
        [(107, 108, 100, 107)]
        if single
        else [(107, 108, 100, 102), (102, 108, 102, 107), (107, 116, 107, 115)]
    )
    data = bars([*BASE, BREAK, *upper, (104, 108, 104, 107), *squeeze])
    step = TF_MS["15m"]
    data.open_ts[:] = 1_700_000_000_000 + np.arange(len(data)) * step
    liq = compute_liquidity_detector(data, tf="15m")
    near = liq.zones[1]
    # Two-bar return can still be inside a current range; wait for a real
    # breakout, without waiving the independent RANGE_MIDDLE guard.
    assert near.double_trap_idx == (None if single else len(data) - 2)
    assert not near.entry_fresh and near.first_touch_idx is not None
    target = replace(
        _context().frames[0].zones[0],
        bottom=119,
        top=121,
        poc=120,
        confirmed_ts=int(data.open_ts[-1]) - TF_MS["1h"],
    )
    result = evaluate_profile_strategy_detailed(
        symbol="X",
        tf="15m",
        ohlcv=data,
        volume_24h_usdt=1e8,
        now_ms=int(data.open_ts[-1]) + step,
        context=Context((Frame("1h", int(data.open_ts[-1]), (target,)),)),
        precomputed_liq=replace(liq, zones=(near,)),
    )
    assert result.plan is None and result.reason_code != "PLAN_FORMED"


def test_target_age_distance_and_metadata() -> None:
    ts = 1_800_000_000_000
    step = TF_MS["1h"]
    old = replace(_context().frames[0].zones[0], confirmed_ts=ts - 20 * 24 * step)
    ctx = Context((Frame("1h", ts, (old,)),))
    assert structural_target("LONG", 100, "15m", (), ctx, close=101, bar_close_ts=ts, atr=1) is None
    recent = replace(old, confirmed_ts=ts - 10 * step, start_ts=ts - 20 * step)
    ctx = Context((Frame("1h", ts, (recent,)),))
    target = structural_target("LONG", 100, "15m", (), ctx, close=101, bar_close_ts=ts, atr=1)
    assert target and (target.bottom, target.top, target.poc, target.start_ts) == (
        recent.bottom,
        recent.top,
        recent.poc,
        recent.start_ts,
    )
    distant = replace(recent, bottom=120, top=122, poc=121)
    ctx = Context((Frame("1h", ts, (distant,)),))
    assert structural_target("LONG", 100, "15m", (), ctx, close=101, bar_close_ts=ts, atr=1) is None


def test_local_unbroken_swing_blocks_farther_target() -> None:
    data = _make_base_breakout_and_retest().slice_prefix(31)
    data.high[20] = 103.0
    liq = compute_liquidity_detector(data)
    entry = replace(liq.zones[0], bottom=98.8, top=100.5, poc=100.0, confirmed_idx=30)
    assert data.close_ts is not None
    ts = int(data.close_ts[-1])
    target = replace(
        _context().frames[0].zones[0],
        bottom=108,
        top=110,
        poc=109,
        confirmed_ts=ts - TF_MS["1h"],
    )
    ctx = Context((Frame("1h", ts, (target,)),))
    result = evaluate_profile_strategy_detailed(
        symbol="X",
        tf="15m",
        ohlcv=data,
        volume_24h_usdt=1e8,
        now_ms=ts,
        context=ctx,
        precomputed_liq=replace(liq, zones=(entry,)),
    )
    assert result.reason_code == "NEAR_OBSTACLE"
    assert result.nearest_obstacle_price == 103.0
    assert result.plan is None
    data.close[25], data.high[25] = 103.1, 103.2
    data.close[26], data.high[26] = 103.3, 103.3
    data.close[27], data.high[27] = 103.4, 103.4
    data.close[28], data.high[28] = 103.5, 103.5
    data.close[29], data.high[29] = 103.6, 103.6
    data.close[30], data.high[30] = 103.7, 103.7
    result = evaluate_profile_strategy_detailed(
        symbol="X",
        tf="15m",
        ohlcv=data,
        volume_24h_usdt=1e8,
        now_ms=ts,
        context=ctx,
        precomputed_liq=replace(liq, zones=(entry,)),
    )
    assert result.plan
    meta = loads(result.plan.meta_json)
    assert meta["target_bottom"] == 108 and meta["target_top"] == 110
    assert meta["target_confirmed_ts"] == target.confirmed_ts


@pytest.mark.parametrize("single", [True, False])
def test_three_level_squeeze_consumes_only_deepest(single: bool) -> None:
    upper = [(o + 4, h + 4, low + 4, c + 4) for o, h, low, c in BASE]
    highest = [(o + 8, h + 8, low + 8, c + 8) for o, h, low, c in BASE]
    squeeze: list[Bar] = (
        [(111, 112, 100, 111)] if single else [(111, 112, 100, 102), (102, 112, 102, 111)]
    )
    series = bars(
        [*BASE, BREAK, *upper, (104, 108, 104, 107), *highest, (108, 112, 108, 111), *squeeze]
    )
    series.open_ts[:] *= TF_MS["15m"]
    result = compute_liquidity_detector(series, tf="15m")
    deep, middle, near = result.zones
    assert deep.state == "MITIGATED"
    assert middle.state == near.state == ("MITIGATED" if single else "DOUBLE_TRAP")
    assert middle.double_trap_idx == near.double_trap_idx == (None if single else len(series) - 1)
    assert not middle.entry_fresh and not near.entry_fresh


def test_future_confirmed_target_rejected_even_native_and_weekly() -> None:
    close = 1_800_000_000_000
    zone = replace(_context().frames[0].zones[0], confirmed_ts=close - 1)
    assert (
        structural_target("LONG", 100, "15m", (zone,), Context(), bar_close_ts=close, atr=1) is None
    )
    assert (
        structural_target(
            "LONG",
            100,
            "1d",
            (),
            Context((Frame("1w", close, (zone,)),)),
            bar_close_ts=close,
        )
        is None
    )


def test_valid_trap_flip_wick_is_not_stop_invalidation() -> None:
    data = bars([*BASE, BREAK, *[(103, 104, 102, 103)] * 10, (103, 107, 95, 96)])
    step = TF_MS["15m"]
    data.open_ts[:] = 1_700_000_000_000 + np.arange(len(data)) * step
    liq = compute_liquidity_detector(data, tf="15m")
    zone = next(z for z in liq.zones if z.state == "TRAP")
    target = replace(
        _context().frames[0].zones[0],
        direction="BULL",
        bottom=89,
        top=91,
        poc=90,
        confirmed_ts=int(data.open_ts[-1]) - TF_MS["1h"],
    )
    result = evaluate_profile_strategy_detailed(
        symbol="X",
        tf="15m",
        ohlcv=data,
        volume_24h_usdt=1e8,
        now_ms=int(data.open_ts[-1]) + step,
        context=Context((Frame("1h", int(data.open_ts[-1]), (target,)),)),
        precomputed_liq=replace(liq, zones=(zone,)),
    )
    assert result.plan and result.reason_code == "PLAN_FORMED"
    assert result.plan.sl_price < data.high[-1]  # The flip-bar wick is excluded.


def test_forming_four_bar_bounds_do_not_invert_when_two_bodies_removed() -> None:
    from pt_platform.indicators.liquidity_detector import _forming_bounds

    forming = Accumulation(0, 3, 90, 110, 3)
    highs: list[float] = [100, 110, 100, 102]
    lows: list[float] = [90, 109, 90, 99]
    lower, upper = _forming_bounds(forming, highs, lows, 3, 1.0)
    assert (lower, upper) == (90, 110)


def test_tp1_shallow_touch_and_minimum_final_separation() -> None:
    from pt_platform.strategies.profile_strategy import Target, intermediate_target

    target = Target(110, 109.5, "HTF_POC", "1h", "tp", 109.5, 112, 110, 0, 1)
    level = replace(_context().frames[0].zones[0], first_touch_idx=8, deepest_contact=105.2)
    assert intermediate_target(target, 100, 102, 1, 1, ()) == (None, None)
    assert intermediate_target(target, 100, 102, 1, 1, (level,)) == (105.5, level.zone_id)
    consumed = replace(level, deepest_contact=106)
    assert intermediate_target(target, 100, 102, 1, 1, (consumed,)) == (None, None)


@pytest.mark.parametrize(
    ("bottom", "top", "relation"),
    [(101.25, 102.5, "TWO_FRESH"), (100, 102, "PARENT_TOUCHED"), (99.5, 100.5, "NESTED_PROFILE")],
)
def test_base_profile_lineage_through_protection(bottom: float, top: float, relation: str) -> None:
    mid = (bottom + top) / 2
    second: list[Bar] = [(mid, top, mid, mid), (mid, mid, bottom, mid)] * 4
    seq = [*BASE, BREAK, *second, (mid, 105, mid, 104)]
    original = compute_liquidity_detector(bars(seq[:21]), tf="15m").zones[0]
    parent, child = compute_liquidity_detector(bars(seq), tf="15m").zones[:2]
    origin = child.base_origin
    assert origin and origin.relation == relation and origin.separate_windows
    assert origin.parent_id == original.zone_id != child.zone_id
    assert origin.parent_poc == parent.poc == original.poc
    assert origin.parent_state == parent.state
    assert origin.parent_confirmed_ts is not None and origin.parent_confirmed_ts < child.start_ts
    assert (origin.native_low, origin.native_high) == (bottom, top)
    assert origin.volume_independence == "UNKNOWN"
    assert structural_stop(child) < parent.bottom
    enclosed, _ = _protected_zone(child, Context((Frame("4h", 0, (original,)),)), 4)
    assert enclosed.poc == child.poc and enclosed.base_origin == origin
    if relation == "NESTED_PROFILE":
        assert enclosed.enclosing_id == original.zone_id and enclosed.enclosing_tf == "4h"
    overlapping = replace(child, start_idx=parent.start_idx, start_ts=parent.start_ts)
    assert _combine(overlapping, [parent], 1.0) == overlapping


def test_same_exit_is_not_independent_volume() -> None:
    broad = [(x, x + 0.5, x - 0.5, x) for x in [*range(94, 107), *range(105, 94, -1)] * 2]
    seq = [*broad, *BASE[:6], (100, 111, 100, 110)]
    parent, child = compute_liquidity_detector(bars(seq), tf="4h").zones
    assert parent.confirmed_ts == child.confirmed_ts
    assert child.base_origin and child.base_origin.relation == "UNKNOWN"
    assert child.base_origin.separate_windows is False
    assert structural_stop(child) < parent.bottom


@pytest.mark.parametrize("inside", [False, True])
def test_parent_contact_and_reaction_use_distinct_native_bars(inside: bool) -> None:
    child: list[Bar] = [(101, 102, 101, 101), (101, 101, 100, 101.4 if inside else 101)] * 4
    seq = [*BASE, BREAK, *child, (101, 105, 101, 104)]
    parent, level = compute_liquidity_detector(bars(seq), tf="15m").zones[:2]
    origin = level.base_origin
    assert origin and origin.parent_touch_ms == 22
    assert origin.parent_reaction_ms == (22 if inside else 29)
    assert origin.relation == ("PARENT_REACTED" if inside else "PARENT_TOUCHED")
    assert (level.start_idx, level.end_idx, level.confirmed_idx) == (21, 28, 29)
    assert parent.state == "MITIGATED" and structural_stop(level) < parent.bottom
    assert (level.structure_low, level.structure_high) == (99, 102)


def test_frvp_nan_volume_and_flat_out_of_range_bar_safe() -> None:
    data = bars(
        [(100.0, 105.0, 100.0, 104.0), (105.0, 110.0, 105.0, 108.0), (95.0, 95.0, 95.0, 95.0)]
    )
    data.volume[:] = [float("nan"), 10.0, 50.0]
    profile = fixed_range_profile(data, Accumulation(0, 2, 100.0, 110.0, 4), rows=16)
    assert profile is not None
    assert 105.0 <= profile.poc <= 110.0

    only_out = bars([(90.0, 90.0, 90.0, 90.0)])
    only_out.volume[:] = [50.0]
    assert fixed_range_profile(only_out, Accumulation(0, 0, 100.0, 110.0, 4), rows=16) is None


@pytest.mark.parametrize("bull", [True, False])
def test_main_path_filters_obstacles_from_entry_not_close(bull: bool) -> None:
    data = _make_base_breakout_and_retest().slice_prefix(31)
    assert data.close_ts is not None
    ts = int(data.close_ts[-1])
    liq = compute_liquidity_detector(data)
    if bull:
        data.close[-1] = 112.0
        entry_zone = replace(
            liq.zones[0], bottom=99.0, top=101.0, poc=100.1, val=99.5, vah=100.5,
            state="ACTIVE", direction="BULL", first_touch_idx=None, confirmed_idx=30,
            structure_low=98.0, structure_high=101.0, history=None,
        )
        obs = replace(
            entry_zone, zone_id="obs_1d", direction="BEAR",
            bottom=103.5, top=104.5, poc=104.0, confirmed_ts=ts - TF_MS["1d"],
        )
        tgt = replace(
            entry_zone, zone_id="tgt_4h", direction="BEAR",
            bottom=119.5, top=120.5, poc=120.0, confirmed_ts=ts - TF_MS["4h"],
        )
        ctx = Context((Frame("4h", ts, (tgt,)), Frame("1d", ts, (obs,))))
    else:
        data.close[-1] = 88.0
        entry_zone = replace(
            liq.zones[0], bottom=99.0, top=101.0, poc=99.9, val=99.5, vah=100.5,
            state="ACTIVE", direction="BEAR", first_touch_idx=None, confirmed_idx=30,
            structure_low=99.0, structure_high=102.0, history=None,
        )
        obs = replace(
            entry_zone, zone_id="obs_1d", direction="BULL",
            bottom=95.5, top=96.5, poc=96.0, confirmed_ts=ts - TF_MS["1d"],
        )
        tgt = replace(
            entry_zone, zone_id="tgt_4h", direction="BULL",
            bottom=79.5, top=80.5, poc=80.0, confirmed_ts=ts - TF_MS["4h"],
        )
        ctx = Context((Frame("4h", ts, (tgt,)), Frame("1d", ts, (obs,))))
    res = evaluate_profile_strategy_detailed(
        symbol="X", tf="1h", ohlcv=data, volume_24h_usdt=1e8, now_ms=ts,
        context=ctx, precomputed_liq=replace(liq, zones=(entry_zone,)),
    )
    assert res.reason_code == "NEAR_OBSTACLE"
    assert res.nearest_obstacle_price == (104.0 if bull else 96.0)


def test_double_trap_parent_never_marked_parent_reacted() -> None:
    from pt_platform.indicators.liquidity_detector import BaseOrigin, _base_origin
    from pt_platform.indicators.structure_evidence import LevelHistory

    base_z = _context().frames[0].zones[0]
    hist = LevelHistory("BULL", 1, va_ms=15, reaction_ms=22)
    parent = replace(
        base_z, zone_id="p", state="DOUBLE_TRAP", original_direction="BULL",
        direction="BULL", end_idx=10, confirmed_idx=11, start_ts=1, end_ts=10,
        history=hist,
    )
    child = replace(
        base_z, zone_id="c", start_idx=20, end_idx=28, start_ts=20, end_ts=28,
        direction="BULL",
        base_origin=BaseOrigin(tf="15m", native_low=99.0, native_high=101.0, relation="UNKNOWN"),
    )
    origin = _base_origin(child, parent, "BASE_ON_BASE")
    assert origin is not None and origin.relation == "UNKNOWN"
