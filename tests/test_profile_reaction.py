from dataclasses import replace

import pytest

from pt_platform.core.json_codec import loads
from pt_platform.indicators.liquidity_detector import compute_liquidity_detector
from pt_platform.strategies.common import tf_ttl_ms
from pt_platform.strategies.profile_strategy import (
    evaluate_profile_strategy_detailed,
    structural_target,
)
from tests.test_strategies_v2 import _context, _make_base_breakout_and_retest


def test_ttl_and_nearest_price() -> None:
    assert [tf_ttl_ms(t) // 3600000 for t in ("15m", "1h", "4h", "1d")] == [4, 12, 48, 96]
    ctx = _context()
    wide = replace(ctx.frames[0].zones[0], bottom=104, top=110, poc=109)
    target = structural_target("LONG", 100, "15m", (wide,), ctx)
    assert target and target.price == 105.5


@pytest.mark.parametrize("breakdown", [True, False])
def test_first_touch_market_reaction(breakdown: bool) -> None:
    bars = _make_base_breakout_and_retest().slice_prefix(34)
    if breakdown:
        bars.low[-1], bars.close[-1] = 98, 98.5
    ctx = _context()
    frame = ctx.frames[0]
    target = replace(frame.zones[0], bottom=110, top=111, poc=110.5)
    result = evaluate_profile_strategy_detailed(
        symbol="X",
        tf="1h",
        ohlcv=bars,
        volume_24h_usdt=1e8,
        now_ms=1,
        context=replace(ctx, frames=(replace(frame, zones=(target,)),)),
    )
    if breakdown:
        assert result.plan is None
        return
    plan = result.plan
    assert plan and plan.entry_price == 101.8 and plan.entry_mode == "MARKET"
    meta = loads(plan.meta_json)
    assert meta["entry_mode"] == result.setup_class == "MARKET_REACTION"
    risk = plan.entry_price - plan.sl_price + 101.8 * 0.0012
    assert meta["net_rr"] == round((8.7 - 101.8 * 0.0007 - 110.5 * 0.0005) / risk, 3)


def test_limit_too_far_and_parent_precision() -> None:
    bars = _make_base_breakout_and_retest().slice_prefix(31)
    bars.close[-1] = bars.high[-1] = 105
    liq = compute_liquidity_detector(bars)
    parent = replace(liq.zones[0], zone_id="parent", poc=100.1234567)
    ctx = _context()
    frame = ctx.frames[0]
    result = evaluate_profile_strategy_detailed(
        symbol="X",
        tf="15m",
        ohlcv=bars,
        volume_24h_usdt=1e8,
        now_ms=1,
        price_precision=3,
        context=replace(ctx, frames=(replace(frame, zones=(parent,)),)),
    )
    assert result.reason_code == "ZONE_TOO_FAR" and "POC 100.123" in result.detail
    assert "1234" not in result.detail


def test_untested_poc_survives_shallow_contact_until_reaction() -> None:
    ctx = _context()
    level = replace(ctx.frames[0].zones[0], first_touch_idx=8, deepest_contact=105.2)
    assert structural_target("LONG", 100, "1h", (level,), replace(ctx, frames=()))
    for used in (replace(level, deepest_contact=105.6), replace(level, state="MITIGATED")):
        assert structural_target("LONG", 100, "1h", (used,), replace(ctx, frames=())) is None


def test_short_volume_and_market_symmetry() -> None:
    bars = _make_base_breakout_and_retest().slice_prefix(34)
    mirrored = replace(
        bars, open=200 - bars.open, close=200 - bars.close, low=200 - bars.high, high=200 - bars.low
    )
    ctx = _context()
    frame = ctx.frames[0]
    target = replace(frame.zones[0], direction="BULL", bottom=89, top=90, poc=89.5)
    for volume in (0, 1e8):
        result = evaluate_profile_strategy_detailed(
            symbol="X",
            tf="1h",
            ohlcv=mirrored,
            volume_24h_usdt=volume,
            now_ms=1,
            context=replace(ctx, frames=(replace(frame, trend=0, zones=(target,)),)),
        )
        if not volume:
            assert result.reason_code == "SHORT_LOW_VOLUME"
        else:
            assert result.plan and result.plan.entry_mode == "MARKET"
            assert result.plan.entry_price == 98.2 and result.direction == "SHORT"


def test_market_rejects_daily_counter_impulse_on_four_hours() -> None:
    bars = _make_base_breakout_and_retest().slice_prefix(34)
    ctx = _context()
    frame = ctx.frames[0]
    target = replace(frame.zones[0], bottom=110, top=111, poc=110.5)
    result = evaluate_profile_strategy_detailed(
        symbol="X",
        tf="4h",
        ohlcv=bars,
        volume_24h_usdt=1e8,
        now_ms=1,
        context=replace(ctx, frames=(replace(frame, tf="1d", trend=-1, zones=(target,)),)),
    )
    assert result.reason_code == "HTF_COUNTER_IMPULSE"


def test_nearest_viable_poc_beats_far_pp_and_rejects_too_small_rr() -> None:
    bars = _make_base_breakout_and_retest().slice_prefix(31)
    bars.low[9] = 99.15
    ctx = _context()
    frame = ctx.frames[0]
    base = frame.zones[0]
    small = replace(base, zone_id="small", bottom=102, top=102.4, poc=102.2)
    near = replace(base, zone_id="near", bottom=102.5, top=105, poc=104)
    far = replace(
        base, zone_id="far", kind="PP", construct="PP_TRUE", bottom=106, top=107, poc=106.5
    )
    result = evaluate_profile_strategy_detailed(
        symbol="X",
        tf="1h",
        ohlcv=bars,
        volume_24h_usdt=1e8,
        now_ms=1,
        context=replace(ctx, frames=(replace(frame, zones=(far, small, near)),)),
    )
    assert result.plan and result.plan.tp_price == 104


def test_cooldown_skips_only_the_blocked_zone() -> None:
    from pt_platform.strategies.common import StrategyCooldownTracker

    bars = _make_base_breakout_and_retest().slice_prefix(31)
    bars.low[9] = 99.15
    liq = compute_liquidity_detector(bars)
    z = liq.zones[0]
    other = replace(z, zone_id="other", poc=z.poc - 0.1, bottom=98.95)
    tracker = StrategyCooldownTracker()
    tracker.record(
        symbol="X",
        tf="1h",
        strategy="profile_strategy",
        direction="LONG",
        ts_ms=1,
        zone_id=z.zone_id,
        trigger_type="BREAKOUT_LIMIT",
        expires_at_ms=tf_ttl_ms("1h"),
    )
    result = evaluate_profile_strategy_detailed(
        symbol="X",
        tf="1h",
        ohlcv=bars,
        volume_24h_usdt=1e8,
        now_ms=10 * 3600000,
        context=_context(),
        cooldown=tracker,
        precomputed_liq=replace(liq, zones=(z, other)),
    )
    assert result.plan and result.best_candidate_zone_id == "other"
