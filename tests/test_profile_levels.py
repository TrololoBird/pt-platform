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


def test_tp1_clearance_enforced_for_tf_minus_1_and_entry_floor() -> None:
    from pt_platform.strategies.profile_strategy import Target, intermediate_target

    target = Target(110.0, 109.9, "HTF_POC", "1h", "final", 109.9, 111.0, 110.0, 0, 1)
    base = _context().frames[0].zones[0]
    # TF-1 level within 15% of entry->TP (110 - 1.5 = 108.5) must be skipped, even 1 tick away
    too_close = replace(base, zone_id="too-close", poc=109.99)
    too_close_pp = replace(base, zone_id="close-pp", kind="PP", bottom=109.0, top=111.0, poc=110.0)
    below_risk = replace(base, zone_id="below-risk", poc=100.8)
    valid_lower = replace(base, zone_id="valid-lower", poc=108.5)
    assert intermediate_target(
        target, 100.0, 101.0, 1.0, 1, (too_close, too_close_pp, below_risk), tick_size=0.01
    ) == (None, None)
    assert intermediate_target(
        target, 100.0, 101.0, 1.0, 1, (too_close, valid_lower), tick_size=0.01
    ) == (108.5, "valid-lower")

    # Symmetric SHORT check
    short_target = Target(90.0, 90.1, "HTF_POC", "4h", "sfinal", 89.0, 90.1, 90.0, 0, 1)
    short_close = replace(base, zone_id="sclose", direction="BULL", poc=91.0)
    short_valid = replace(base, zone_id="svalid", direction="BULL", poc=91.5)
    assert intermediate_target(
        short_target, 100.0, 99.0, 1.0, -1, (short_close,), tick_size=0.01
    ) == (None, None)
    assert intermediate_target(
        short_target, 100.0, 99.0, 1.0, -1, (short_close, short_valid), tick_size=0.01
    ) == (91.5, "svalid")


def test_protected_zone_blocks_1w_wrapping_on_intraday_and_4h() -> None:
    from pt_platform.strategies.profile_strategy import _protected_zone

    bars = _make_base_breakout_and_retest().slice_prefix(31)
    bars.low[9] = 99.15
    liq = compute_liquidity_detector(bars)
    zone = liq.zones[0]
    weekly_parent = replace(zone, zone_id="1w-macro", bottom=40.0, top=160.0, poc=80.0)
    daily_parent = replace(zone, zone_id="1d-parent", bottom=98.5, top=101.0, poc=99.5)
    target = replace(_context().frames[0].zones[0], bottom=105.5, top=107.5, poc=106.5)
    for tf in ("15m", "1h", "4h"):
        ctx = Context(
            (
                Frame("1w", 1, (weekly_parent,)),
                Frame("1d", 1, (daily_parent,)),
                Frame({"15m": "1h", "1h": "4h", "4h": "1d"}[tf], 1, (target,)),
            )
        )
        protected, label = _protected_zone(zone, ctx, 4, tf=tf)
        assert label and label.startswith("1d")
        assert protected.structure_low == 98.5 and protected.structure_high == 101.0
        result = evaluate_profile_strategy_detailed(
            symbol="X",
            tf=tf,
            ohlcv=bars,
            volume_24h_usdt=1e8,
            now_ms=1,
            context=ctx,
            precomputed_liq=liq,
        )
        assert result.plan is not None
        assert loads(result.plan.meta_json)["parent_structure"].startswith("1d POC")

    # 1d entries still wrap in TF+1 (1w) when enclosed
    protected_1d, label_1d = _protected_zone(
        zone, Context((Frame("1w", 1, (weekly_parent,)),)), 4, tf="1d"
    )
    assert label_1d and label_1d.startswith("1w")
    assert protected_1d.structure_low == 40.0


def test_min_stop_pct_enforced_at_strategy_publication() -> None:
    bars = _make_base_breakout_and_retest().slice_prefix(31)
    liq = compute_liquidity_detector(bars)
    tight = replace(liq.zones[0], bottom=99.8, top=100.2, poc=100.0)
    result = evaluate_profile_strategy_detailed(
        symbol="X",
        tf="1h",
        ohlcv=bars,
        volume_24h_usdt=1e8,
        now_ms=1,
        context=_context(),
        precomputed_liq=replace(liq, zones=(tight,)),
        tick_size=0.001,
    )
    assert result.plan is None
    assert result.reason_code == "STOP_TOO_TIGHT"
    assert result.observed["stop_pct"] < 0.5
    # Opting into smaller min_stop_pct via policy allows it cleanly
    relaxed = evaluate_profile_strategy_detailed(
        symbol="X",
        tf="1h",
        ohlcv=bars,
        volume_24h_usdt=1e8,
        now_ms=1,
        policy=StrategyPolicy(min_stop_pct=0.001),
        context=_context(),
        precomputed_liq=replace(liq, zones=(tight,)),
        tick_size=0.001,
    )
    assert relaxed.plan is not None


def test_htf_opposition_and_swing_noise_and_pp_anchor() -> None:
    from pt_platform.strategies.profile_strategy import _entry, _local_obstacles

    bars = _make_base_breakout_and_retest().slice_prefix(31)
    bars.low[9] = 99.15
    # Unbroken 3+3 swing high before the base while preventing current_accumulation (> 6 ATR)
    bars.low[5] = 93.0
    bars.high[4] = 102.5
    assert current_accumulation(bars) is None
    liq = compute_liquidity_detector(bars)
    assert _local_obstacles(bars, liq.zones, None, 1) == ()
    target_1h = replace(_context().frames[0].zones[0], bottom=105.0, top=107.0, poc=106.0)
    ok_res = evaluate_profile_strategy_detailed(
        symbol="X",
        tf="15m",
        ohlcv=bars,
        volume_24h_usdt=1e8,
        now_ms=1,
        context=Context((Frame("1h", 1, (target_1h,)),)),
        precomputed_liq=liq,
    )
    assert ok_res.plan is not None

    # Adding an opposing TF+2 (4h) wall at ~1.9R rejects via NEAR_OBSTACLE
    wall_4h = replace(target_1h, zone_id="4h-wall", bottom=102.0, top=103.0, poc=102.2)
    blocked = evaluate_profile_strategy_detailed(
        symbol="X",
        tf="15m",
        ohlcv=bars,
        volume_24h_usdt=1e8,
        now_ms=1,
        context=Context((Frame("1h", 1, (target_1h,)), Frame("4h", 1, (wall_4h,)))),
        precomputed_liq=liq,
    )
    assert blocked.plan is None
    assert blocked.reason_code == "NEAR_OBSTACLE"
    assert blocked.nearest_obstacle_price == 102.2
    assert "HTF_POC 4h" in blocked.detail

    # PP entry aligns with near edge (top for BULL, bottom for BEAR)
    pp_bull = replace(
        liq.zones[0],
        kind="PP",
        construct="PP_TRUE",
        direction="BULL",
        bottom=98.0,
        top=100.0,
        poc=99.0,
    )
    pp_bear = replace(pp_bull, direction="BEAR")
    assert _entry(pp_bull) == 100.0
    assert _entry(pp_bear) == 98.0


def test_range_middle_allows_cleanly_exited_prior_poc_inside_wide_accumulation() -> None:
    import numpy as np

    from pt_platform.core.types import TF_MS
    from pt_platform.indicators.common import OHLCVArrays

    # Wide 40-bar accumulation [96, 108] where a prior BULL base [100, 101] already exited to 103.8
    n = 40
    tf_ms = TF_MS["1h"]
    open_ts = 1_700_000_000_000 + np.arange(n, dtype=np.int64) * tf_ms
    o = np.full(n, 102.0)
    c = np.full(n, 102.0)
    h = np.full(n, 106.0)
    lo = np.full(n, 100.5)
    # Alternating touches early (bars 1..4), then stay above sl (99.85) after confirmed_idx=9
    h[1], lo[1] = 108.0, 101.0
    h[2], lo[2] = 102.0, 96.0
    h[3], lo[3] = 108.0, 101.0
    h[4], lo[4] = 102.0, 96.0
    h[-1], lo[-1], o[-1], c[-1] = 104.2, 102.5, 103.0, 103.8
    vol = np.full(n, 100.0)
    bars = OHLCVArrays(
        open_ts=open_ts,
        close_ts=open_ts + tf_ms - 1,
        open=o,
        high=h,
        low=lo,
        close=c,
        volume=vol,
        quote_volume=vol * c,
        taker_buy_quote_volume=vol * c * 0.55,
    )
    box = current_accumulation(bars)
    assert box is not None and box.bottom == 96.0 and box.top == 108.0
    liq = compute_liquidity_detector(bars)
    exited_sub_base = replace(
        _context().frames[0].zones[0],
        zone_id="sub-bull",
        kind="BASE",
        construct="PURE_BASE",
        direction="BULL",
        state="ACTIVE",
        start_idx=5,
        end_idx=8,
        confirmed_idx=9,
        bottom=100.0,
        top=101.0,
        poc=100.5,
        first_touch_idx=None,
    )
    # entry=100.525 sits at 37.7% of [96, 108], yet exited_sub_base exited cleanly (103.8 > 101.0)
    # and FORMING_RANGE top=108.0 gives > 5R vs sl=99.85
    target = replace(_context().frames[0].zones[0], bottom=107.5, top=109.5, poc=108.5)
    assert bars.close_ts is not None
    result = evaluate_profile_strategy_detailed(
        symbol="X",
        tf="15m",
        ohlcv=bars,
        volume_24h_usdt=1e8,
        now_ms=int(bars.close_ts[-1]) + 1,
        context=Context((Frame("1h", int(bars.close_ts[-1]), (target,)),)),
        precomputed_liq=replace(liq, zones=(exited_sub_base,)),
    )
    assert result.plan is not None
    assert result.reason_code == "PLAN_FORMED"
