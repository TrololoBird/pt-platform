from dataclasses import replace
from pathlib import Path

import pytest

from pt_platform.core.json_codec import loads
from pt_platform.indicators.liquidity_detector import compute_liquidity_detector
from pt_platform.strategies.profile_strategy import (
    evaluate_profile_strategy_detailed,
    structural_target,
)
from tests.test_strategies import _context, _make_base_breakout_and_retest


def test_nearest_price() -> None:
    ctx = _context()
    wide = replace(ctx.frames[0].zones[0], bottom=104, top=110, poc=109)
    target = structural_target("LONG", 100, "15m", (wide,), ctx)
    assert target and target.price == 109


@pytest.mark.parametrize("breakdown", [True, False])
def test_first_touch_never_enters(breakdown: bool) -> None:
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
    assert result.plan is None
    assert result.setup_class != "MARKET_REACTION"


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
    assert result.reason_code == "NO_TARGET" and "POC 100.123" in result.detail
    assert "1234" not in result.detail


def test_untested_poc_survives_shallow_contact_until_reaction() -> None:
    ctx = _context()
    level = replace(ctx.frames[0].zones[0], first_touch_idx=8, deepest_contact=105.2)
    assert structural_target("LONG", 100, "1h", (level,), replace(ctx, frames=()))
    for used in (replace(level, deepest_contact=105.6), replace(level, state="MITIGATED")):
        assert structural_target("LONG", 100, "1h", (used,), replace(ctx, frames=())) is None


def test_short_volume_age_distance_and_long_independence() -> None:
    bars = _make_base_breakout_and_retest().slice_prefix(31)
    bars.low[9] = 99.15
    liq = compute_liquidity_detector(bars)
    long = liq.zones[0]
    short = replace(long, direction="BEAR", zone_id="short", bottom=102, top=104, poc=103.45)
    for age in (600000, 600001, None):
        for zones in [(short,), (replace(short, bottom=110, top=112, poc=111),), (short, long)]:
            result = evaluate_profile_strategy_detailed(
                symbol="X",
                tf="15m",
                ohlcv=bars,
                volume_24h_usdt=4.2e6,
                now_ms=1,
                context=_context(),
                ticker_age_ms=age,
                precomputed_liq=replace(liq, zones=zones),
            )
            if len(zones) == 2:
                assert result.plan and result.direction == "SHORT"
            elif zones[0].bottom == 110:
                assert result.reason_code == "NO_TARGET"
            else:
                assert result.reason_code == "NO_TARGET"


def test_htf_reaction_survives_mitigation_for_two_closes() -> None:
    from pt_platform.strategies.higher_timeframes import Context, frame

    native = _make_base_breakout_and_retest().slice_prefix(31)
    native.low[9] = 99.15
    bars = _make_base_breakout_and_retest()
    mirrored = replace(
        bars, open=200 - bars.open, close=200 - bars.close, high=200 - bars.low, low=200 - bars.high
    )
    for end in (33, 34, 35):
        higher = frame("X", "4h", mirrored.slice_prefix(end))
        result = evaluate_profile_strategy_detailed(
            symbol="X",
            tf="15m",
            ohlcv=native,
            volume_24h_usdt=1e8,
            now_ms=1,
            context=Context((higher,)),
        )
        assert result.reason_code == "NO_TARGET"


def test_nearest_poc_cannot_be_skipped_for_higher_rr() -> None:
    bars = _make_base_breakout_and_retest().slice_prefix(31)
    bars.close[-1] = 101.5
    liq = compute_liquidity_detector(bars)
    entry = replace(liq.zones[0], poc=100, top=100.5, bottom=98.5)
    price = 100.025
    risk = price - 98.2
    frame = _context().frames[0]
    near = replace(frame.zones[0], zone_id="near", bottom=102, top=104, poc=price + 1.6 * risk)
    far = replace(near, zone_id="far", bottom=107, top=109, poc=price + 4.2 * risk)
    for levels in [(far, near), (far,)]:
        result = evaluate_profile_strategy_detailed(
            symbol="X",
            tf="1h",
            ohlcv=bars,
            volume_24h_usdt=1e8,
            now_ms=1,
            context=replace(_context(), frames=(replace(frame, zones=levels),)),
            precomputed_liq=replace(liq, zones=(entry,)),
        )
        if len(levels) == 2:
            assert result.plan is None and result.reason_code == "NEAR_OBSTACLE"
            assert result.nearest_obstacle_price == near.poc
            assert result.observed["net_rr"] < 1.6
        else:
            assert result.plan and result.plan.tp_price == far.poc
            assert result.plan.entry_mode == "POST_ONLY"
            assert loads(result.plan.meta_json)["entry_mode"] == "AUTO_LIMIT"


def test_registry_skips_only_the_used_zone() -> None:
    bars = _make_base_breakout_and_retest().slice_prefix(31)
    bars.low[9] = 99.15
    liq = compute_liquidity_detector(bars)
    z = liq.zones[0]
    other = replace(z, zone_id="other", poc=z.poc - 0.1, bottom=98.95)
    result = evaluate_profile_strategy_detailed(
        symbol="X",
        tf="1h",
        ohlcv=bars,
        volume_24h_usdt=1e8,
        now_ms=10 * 3600000,
        context=_context(),
        registered={(z.zone_id, "LONG"): ("pid", "HIT_SL", 100.0)},
        precomputed_liq=replace(liq, zones=(z, other)),
    )
    assert result.plan and result.best_candidate_zone_id == "other"


@pytest.mark.parametrize("higher_tf", ["4h", "1d"])
def test_reaction_is_information_only(higher_tf: str) -> None:
    from pt_platform.strategies.higher_timeframes import frame

    bars = _make_base_breakout_and_retest()
    touched = bars.slice_prefix(33)
    touched.low[-1] = 100.25
    higher = frame("X", higher_tf, touched)
    assert higher.reactions == ("BULL",)
    assert frame("X", higher_tf, bars.slice_prefix(34)).reactions == ("BULL",)
    assert not frame("X", higher_tf, bars).reactions
    native = bars.slice_prefix(31)
    native.low[9] = 99.15
    ctx = _context()
    for tf in ("15m", "1h", "4h"):
        result = evaluate_profile_strategy_detailed(
            symbol="X",
            tf=tf,
            ohlcv=native,
            volume_24h_usdt=1e8,
            now_ms=1,
            context=replace(
                ctx,
                frames=(
                    replace(ctx.frames[0], tf={"15m": "1h", "1h": "4h", "4h": "1d"}[tf]),
                    higher,
                ),
            ),
        )
        assert result.plan and result.direction == "LONG"


def test_short_uses_nearest_true_pp_edge_beyond_close() -> None:
    ctx = _context()
    level = replace(
        ctx.frames[0].zones[0],
        kind="PP",
        direction="BULL",
        construct="PP_TRUE",
        bottom=92,
        top=94,
        poc=93,
    )
    behind = replace(level, zone_id="past", bottom=96, top=98, poc=97)
    early = replace(level, zone_id="early", top=95, construct="PP_EARLY")
    target = structural_target("SHORT", 100, "1h", (behind, early, level), ctx, close=96)
    assert target and target.price == 94 and target.source == "PP"


def test_home_weekly_only_available_to_daily() -> None:
    ctx = _context()
    week = replace(ctx.frames[0], tf="1w")
    ctx = replace(ctx, frames=(week,))
    assert structural_target("LONG", 100, "4h", (), ctx) is None
    assert structural_target("LONG", 100, "1d", (), ctx) is not None


def test_open_direction_blocks_only_same_side() -> None:
    bars = _make_base_breakout_and_retest().slice_prefix(31)
    bars.low[9] = 99.15
    liq = compute_liquidity_detector(bars)
    long = liq.zones[0]
    short = replace(long, direction="BEAR", zone_id="short", bottom=102, top=104, poc=103.45)
    far = replace(short, zone_id="far", bottom=104, top=106, poc=104.8)
    registered = {("short", "SHORT"): ("near", "PENDING", 103.45)}

    def evaluate():
        return evaluate_profile_strategy_detailed(
            symbol="X", tf="15m", ohlcv=bars, volume_24h_usdt=1e8, now_ms=1,
            context=_context(), registered=registered,
            precomputed_liq=replace(liq, zones=(short, far, long)),
        )

    assert evaluate().direction == "LONG"
    registered[(long.zone_id, "LONG")] = ("other", "PENDING", 90.0)
    assert evaluate().linked_plan_id == "near"
    assert evaluate().direction == "SHORT"
    registered[(long.zone_id, "LONG")] = ("other", "ACTIVE", 90.0)
    assert evaluate().linked_plan_id == "other"
    assert evaluate().direction == "LONG"
    for status in ("HIT_SL", "CANCELLED_BEFORE_FILL"):
        registered[("short", "SHORT")] = ("near", status, 103.45)
        result = evaluate()
        assert result.plan and result.direction == "SHORT"
        assert result.best_candidate_zone_id == "far"


def test_double_trap_epoch_allows_reentry_and_db_uniqueness(tmp_path: Path) -> None:
    from pt_platform.core.json_codec import dumps_str, loads
    from pt_platform.core.types import DecisionTraceRecord
    from pt_platform.storage.db import DBWriter
    from pt_platform.storage.market_store import registered_zones, write_trade_plan_and_alert
    from pt_platform.storage.schemas import MARKET_SCHEMA_SQL, migrate_market_schema

    bars = _make_base_breakout_and_retest().slice_prefix(31)
    bars.low[9] = 99.15
    liq = compute_liquidity_detector(bars)
    z = liq.zones[0]
    t = len(bars) - 1
    dt_ts = int(bars.open_ts[t])
    dt_zone = replace(z, state="DOUBLE_TRAP", double_trap_idx=t, first_touch_idx=None)

    db_path = tmp_path / "mkt.db"
    with DBWriter(db_path) as writer:
        # Simulate historical idx_profile_zone without zone_epoch then migrate
        writer.init_schema(
            MARKET_SCHEMA_SQL.replace(
                "COALESCE(json_extract(meta_json,'$.zone_epoch'), ''),\n", ""
            )
        )
        writer.init_schema(MARKET_SCHEMA_SQL, migrate_fn=migrate_market_schema)

        target = replace(z, zone_id="tgt", direction="BEAR", bottom=110, top=111, poc=110.5)
        old_eval = evaluate_profile_strategy_detailed(
            symbol="X", tf="15m", ohlcv=bars, volume_24h_usdt=1e8, now_ms=1,
            context=_context(), registered={}, precomputed_liq=replace(liq, zones=(z, target)),
        )
        assert old_eval.plan is not None
        old_plan = old_eval.plan
        old_trace = DecisionTraceRecord(
            trace_id=DecisionTraceRecord.make_trace_id(
                symbol="X", market="futures", tf="15m", bar_open_ts=old_plan.strategy_bar_ts
            ),
            symbol="X", market="futures", tf="15m",
            bar_open_ts=old_plan.strategy_bar_ts, bar_close_ts=old_plan.strategy_bar_ts + 1,
            evaluated_at_ms=1, verdict="PLAN_FORMED", plan_id=old_plan.plan_id,
            expires_at_ms=old_plan.expires_at_ms, observations_json="[]",
            reasons_json="[]", metrics_json="{}",
        )
        assert write_trade_plan_and_alert(
            writer, old_plan, alert_id="a_old", module="signals", severity="INFO",
            title="old", body="old", payload_json="{}", bar_ts=old_plan.strategy_bar_ts,
            created_at_ms=1, trace=old_trace,
        )[0]
        writer.execute(
            "UPDATE signal_outcomes SET status='HIT_SL' WHERE plan_id=?", (old_plan.plan_id,)
        )

        reg = registered_zones(writer, "X", "15m")
        assert (z.zone_id, "LONG") in reg

        # Next closed bar transitions same zone_id to DOUBLE_TRAP -> must NOT be blocked!
        next_bar = bars.slice_prefix(t)  # force distinct bar_ts by shifting plan bar
        _ = next_bar
        dt_eval = evaluate_profile_strategy_detailed(
            symbol="X", tf="15m", ohlcv=bars, volume_24h_usdt=1e8, now_ms=2,
            context=_context(), registered=reg,
            precomputed_liq=replace(liq, zones=(dt_zone, target)),
        )
        assert dt_eval.plan is not None
        assert dt_eval.direction == "LONG"
        assert dt_eval.best_candidate_zone_id == z.zone_id
        dt_plan = replace(
            dt_eval.plan,
            plan_id="plan_dt_epoch",
            strategy_bar_ts=old_plan.strategy_bar_ts + 900_000,
        )
        meta = loads(dt_plan.meta_json)
        assert meta.get("zone_epoch") == f"DOUBLE_TRAP:{dt_ts}"
        dt_trace = DecisionTraceRecord(
            trace_id=DecisionTraceRecord.make_trace_id(
                symbol="X", market="futures", tf="15m", bar_open_ts=dt_plan.strategy_bar_ts
            ),
            symbol="X", market="futures", tf="15m",
            bar_open_ts=dt_plan.strategy_bar_ts, bar_close_ts=dt_plan.strategy_bar_ts + 1,
            evaluated_at_ms=2, verdict="PLAN_FORMED", plan_id=dt_plan.plan_id,
            expires_at_ms=dt_plan.expires_at_ms, observations_json="[]",
            reasons_json="[]", metrics_json="{}",
        )
        assert write_trade_plan_and_alert(
            writer, dt_plan, alert_id="a_dt", module="signals", severity="INFO",
            title="dt", body="dt", payload_json=dumps_str({}), bar_ts=dt_plan.strategy_bar_ts,
            created_at_ms=2, trace=dt_trace,
        )[0]
        count_row = writer.fetchone("SELECT COUNT(*) FROM trade_plans")
        assert count_row is not None and count_row[0] == 2
