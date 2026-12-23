"""Closed-bar regression cases for Profile levels and pool upgrades."""

from dataclasses import replace

import pytest

from pt_platform.core.json_codec import loads
from pt_platform.indicators.liq_heatmap import compute_liq_heatmap
from pt_platform.indicators.liquidity_detector import (
    compute_liquidity_detector,
    current_accumulation,
)
from pt_platform.strategies.common import StrategyPolicy
from pt_platform.strategies.higher_timeframes import Context, Frame
from pt_platform.strategies.profile_strategy import evaluate_profile_strategy_detailed
from tests.test_indicators_v2 import _make_rich_ohlcv
from tests.test_profile_execution import _plan, _risk
from tests.test_strategies_v2 import _context, _make_base_breakout_and_retest
from tests.test_structures import BASE, BREAK, bars


@pytest.mark.parametrize(
    ("last_close", "expected"), [(100.5, "PLAN_FORMED"), (100.4, "NEAR_OBSTACLE")]
)
def test_hourly_range_edge_has_to_clear_actual_reward(last_close: float, expected: str) -> None:
    data = _make_base_breakout_and_retest().slice_prefix(30)
    data.close[-1] = data.high[-1] = last_close
    box = current_accumulation(data)
    assert box and data.close[-1] > box.top - 0.2 * (box.top - box.bottom)
    liq = compute_liquidity_detector(data)
    zone = replace(
        _context().frames[0].zones[0],
        direction="BULL",
        bottom=98,
        top=100,
        poc=99,
        zone_id="hourly",
    )
    evaluation = evaluate_profile_strategy_detailed(
        symbol="X",
        tf="1h",
        ohlcv=data,
        volume_24h_usdt=1e8,
        now_ms=1,
        context=_context(),
        precomputed_liq=replace(liq, zones=(zone,)),
    )
    assert evaluation.reason_code == expected
    assert evaluation.trigger_type == "BREAKOUT_LIMIT"
    if expected == "PLAN_FORMED":
        assert evaluation.plan
    else:
        assert evaluation.plan is None and evaluation.nearest_obstacle_price == 100.5


def test_range_middle_exposes_closed_bar_box() -> None:
    data = _make_base_breakout_and_retest().slice_prefix(30)
    box = current_accumulation(data)
    assert box
    result = evaluate_profile_strategy_detailed(
        symbol="X", tf="4h", ohlcv=data, volume_24h_usdt=1e8, now_ms=1, context=_context()
    )
    assert result.reason_code == "RANGE_MIDDLE"
    assert result.observed["range_start_ts"] == data.open_ts[box.start_idx]
    assert result.observed["range_bottom"] == box.bottom
    assert result.observed["range_top"] == box.top


@pytest.mark.parametrize("nested", [True, False])
@pytest.mark.parametrize("micro", [True, False])
def test_outer_stop_and_wide_daily_target(nested: bool, micro: bool) -> None:
    data = _make_base_breakout_and_retest().slice_prefix(31)
    liq = compute_liquidity_detector(data)
    zone = liq.zones[0]
    guard = replace(zone, zone_id="guard", bottom=98.9, top=100.7 if nested else 99.4, poc=99.3)
    if micro:
        guard = replace(guard, kind="MICRO_BASE")
    target = replace(_context().frames[0].zones[0], top=150)
    ctx = Context((Frame("1h", 1, (target,)), Frame("1h", 1, (guard,) if nested else ())))
    zones = (
        (zone,)
        if nested
        else (guard, replace(zone, construct="BASE_PLUS_BASE", structure_low=guard.bottom))
    )
    result = evaluate_profile_strategy_detailed(
        symbol="X",
        tf="15m",
        ohlcv=data,
        volume_24h_usdt=1e8,
        now_ms=1,
        context=ctx,
        precomputed_liq=replace(liq, zones=zones),
    )
    assert result.plan
    assert result.plan.sl_price == pytest.approx(98.9 - (max(zone.top, guard.top) - 98.9) * 0.15)
    assert loads(result.plan.meta_json)["target_tf"] == "1h"
    if nested:
        assert loads(result.plan.meta_json)["parent_structure"].startswith("1h POC 99.3")


def test_tick_floor_and_daily_policy_in_strategy_and_execution() -> None:
    data = _make_base_breakout_and_retest().slice_prefix(31)
    data.low[9] = 99.15
    result = evaluate_profile_strategy_detailed(
        symbol="X",
        tf="15m",
        ohlcv=data,
        volume_24h_usdt=1e8,
        now_ms=1,
        context=_context(),
        tick_size=0.5,
    )
    assert result.reason_code == "STOP_TOO_FEW_TICKS"
    assert _risk(replace(_plan("15m"), sl_price=99.8)).reason == "STOP_TOO_FEW_TICKS"
    assert StrategyPolicy().max_stop_pct == 0.1
    assert _risk(replace(_plan("1d"), sl_price=90, tp_price=130)).approved


def test_promotion_does_not_leave_two_active_pools() -> None:
    # Keep the volume series from the longer fixture.
    data = _make_rich_ohlcv(260, seed=2).slice_prefix(24)
    before = compute_liq_heatmap(data.slice_prefix(23))
    after = compute_liq_heatmap(data)
    upgraded = [b for b in after.bands if b.start_idx == 23 and b.tier == "HIGH"]
    pairs = [
        (a, b) for a in before.bands for b in upgraded if a.price == b.price and a.tier == "MEDIUM"
    ]
    assert pairs
    for old, new in pairs:
        assert new.intensity > old.decayed_intensity
        assert [b for b in after.bands if b.state == "ACTIVE" and b.price == new.price] == [new]


def test_first_touch_without_reaction_remains_visible() -> None:
    data = bars([*BASE, BREAK, (103, 104, 100.5, 100.6)])
    result = compute_liquidity_detector(data)
    assert result.zones[0].first_touch_idx == 21
    assert result.zones[0].state == "ACTIVE" and result.active_bull_count[-1] == 1
    assert not result.mitigated_signal[-1]


@pytest.mark.parametrize("mirror", [False, True])
def test_counter_candle_wick_alone_cannot_consume_first_touch(mirror: bool) -> None:
    sequence = [*BASE, BREAK, (103, 103.1, 99.1, 101.1), (101.1, 104, 101, 103.5)]
    if mirror:
        sequence = [(200 - o, 200 - low, 200 - h, 200 - c) for o, h, low, c in sequence]
    data = bars(sequence)
    touch = compute_liquidity_detector(data.slice_prefix(22))
    assert touch.zones[0].state == "ACTIVE"
    assert not touch.first_touch_events[0].reaction_ok
    full = compute_liquidity_detector(data)
    assert full.zones[0].swept_idx == 22
    assert full.zones[0].state == "MITIGATED"
    assert not full.mitigated_signal[21]


@pytest.mark.parametrize(("low", "code"), [(92, "PLAN_FORMED"), (91, "STOP_TOO_WIDE")])
def test_daily_stop_contract_reaches_execution(low: float, code: str) -> None:
    data = _make_base_breakout_and_retest().slice_prefix(31)
    liq = compute_liquidity_detector(data)
    zone = replace(liq.zones[0], structure_low=low)
    target = replace(
        _context().frames[0].zones[0],
        bottom=128,
        poc=129,
        top=137,
        confirmed_ts=int(data.open_ts[-1]) - 7 * 86_400_000,
    )
    result = evaluate_profile_strategy_detailed(
        symbol="X",
        tf="1d",
        ohlcv=data,
        volume_24h_usdt=1e8,
        now_ms=1,
        context=Context((Frame("1w", 1, (target,)),)),
        precomputed_liq=replace(liq, zones=(zone,)),
        tick_size=0.1,
    )
    assert result.reason_code == code
    if code == "PLAN_FORMED":
        assert result.plan and result.plan.risk_scale == 1
        assert 9 < result.observed["stop_pct"] < 10
        assert _risk(result.plan).approved
    else:
        assert result.plan is None and result.observed["stop_pct"] > 10


def test_rejected_nested_poc_explains_the_parent_stop() -> None:
    data = _make_base_breakout_and_retest().slice_prefix(31)
    liq = compute_liquidity_detector(data)
    parent = replace(liq.zones[0], zone_id="hourly", bottom=89, top=101, poc=97)
    result = evaluate_profile_strategy_detailed(
        symbol="X",
        tf="15m",
        ohlcv=data,
        volume_24h_usdt=1e8,
        now_ms=1,
        context=Context((Frame("1h", 1, (parent,)),)),
        precomputed_liq=liq,
    )
    assert result.reason_code == "STOP_TOO_WIDE"
    assert result.observed["sl"] < 95
    assert "1h POC 97" in result.detail


def test_stop_buffer_capped_at_five_percent_of_extreme() -> None:
    from pt_platform.strategies.profile_strategy import structural_stop

    z = replace(_context().frames[0].zones[0], bottom=50, top=100, poc=75)
    assert structural_stop(z) == 105
    assert structural_stop(replace(z, direction="BULL")) == 47.5


def test_breakout_wick_invalidates_on_subsequent_bars() -> None:
    data = _make_base_breakout_and_retest()
    data.low[30] = 99
    for end in (31, 32):
        result = evaluate_profile_strategy_detailed(
            symbol="X",
            tf="15m",
            ohlcv=data.slice_prefix(end),
            volume_24h_usdt=1e8,
            now_ms=1,
            context=_context(),
        )
        assert result.reason_code == "INVALIDATED_WICK"
