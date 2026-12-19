"""Profile must trade real geometry, never a synthetic risk multiple."""

from dataclasses import replace

from pt_platform.core.json_codec import loads
from pt_platform.indicators.liquidity_detector import compute_liquidity_detector
from pt_platform.strategies.profile_strategy import evaluate_profile_strategy_detailed
from tests.test_strategies_v2 import _context, _make_base_breakout_and_retest


def test_tight_stop_rejected_before_target_selection() -> None:
    bars = _make_base_breakout_and_retest().slice_prefix(31)
    result = evaluate_profile_strategy_detailed(
        symbol="X", tf="1h", ohlcv=bars, volume_24h_usdt=1e8, now_ms=1, context=_context()
    )
    assert result.reason_code == "STOP_TOO_TIGHT" and result.plan is None
    assert 0 < result.observed["stop_pct"] < 1


def test_no_synthetic_tp1_or_stop_floor() -> None:
    bars = _make_base_breakout_and_retest().slice_prefix(31)
    liq = compute_liquidity_detector(bars)
    zone = next(z for z in liq.zones if z.kind == "BASE")
    zone = replace(zone, structure_low=99.4)
    target = replace(_context().frames[0].zones[0], kind="PP", poc=105.5)
    ctx = replace(_context(), frames=(replace(_context().frames[0], zones=(target,)),))
    result = evaluate_profile_strategy_detailed(
        symbol="X",
        tf="15m",
        ohlcv=bars,
        volume_24h_usdt=1e8,
        now_ms=1,
        context=ctx,
        precomputed_liq=replace(liq, zones=(zone,)),
    )
    assert result.plan
    assert loads(result.plan.meta_json)["tp1_price"] is None
    assert abs(result.plan.sl_price - (99.4 - 1.1 * 0.15)) < 1e-9


def test_local_counter_impulse_watch_only() -> None:
    bars = _make_base_breakout_and_retest()
    for i in range(4):
        bars.open[i - 4] = 105 - i
        bars.close[i - 4] = 104 - i
        bars.high[i - 4] = 105.1 - i
        bars.low[i - 4] = 103.9 - i
    liq = compute_liquidity_detector(bars.slice_prefix(31))
    result = evaluate_profile_strategy_detailed(
        symbol="X",
        tf="15m",
        ohlcv=bars,
        volume_24h_usdt=1e8,
        now_ms=1,
        context=_context(),
        precomputed_liq=liq,
        disbalance=-66.3,
    )
    assert result.reason_code == "LOCAL_COUNTER_IMPULSE"
    assert result.setup_class == "WATCH_REACTION" and result.plan is None


def test_tp1_needs_a_level_beyond_price_and_one_r() -> None:
    from pt_platform.strategies.profile_strategy import Target, intermediate_target

    target = Target(110, 110, "PP", "1h", "final")
    zone = _context().frames[0].zones[0]
    for price in (100.9, 101.5, 102, 110, 111):
        assert intermediate_target(target, 100, 102, 1, 1, (replace(zone, poc=price),)) == (
            None,
            None,
        )
    assert intermediate_target(target, 100, 102, 1, 1, (zone,)) == (105.5, zone.zone_id)
    short = Target(90, 90, "PP", "4h", "short")
    level = replace(zone, direction="BULL", poc=96)
    assert intermediate_target(short, 100, 99, 2, -1, (level,)) == (96, level.zone_id)


def test_rsi_warning_is_directional_and_only_on_qualified_entries() -> None:
    from pt_platform.indicators.divergences import RSITrendline

    bars = _make_base_breakout_and_retest().slice_prefix(31)
    bars.low[9] = 99.15
    ctx = _context()
    for event in ("RSI_TRENDLINE_BREAK_DOWN", "RSI_TRENDLINE_BREAK_UP", "SIDEWAYS"):
        line = RSITrendline(44, event, 3, 47, "DOWN", event == "SIDEWAYS")
        frame = replace(ctx.frames[0], rsi=line)
        result = evaluate_profile_strategy_detailed(
            symbol="X",
            tf="15m",
            ohlcv=bars,
            volume_24h_usdt=1e8,
            now_ms=1,
            context=replace(ctx, frames=(frame,)),
        )
        if event.endswith("DOWN"):
            assert result.reason_code == "RSI_TRENDLINE_BREAK"
            assert result.setup_class == "WATCH_REACTION" and result.plan is None
        else:
            assert result.plan is not None


def test_tf_specific_stop_ceiling_never_moves_the_structure() -> None:
    from pt_platform.core.types import Timeframe

    bars = _make_base_breakout_and_retest().slice_prefix(31)
    liq = compute_liquidity_detector(bars)
    zone = next(z for z in liq.zones if z.kind == "BASE")
    tfs: tuple[Timeframe, ...] = ("15m", "1h", "4h")
    for tf in tfs:
        result = evaluate_profile_strategy_detailed(
            symbol="X",
            tf=tf,
            ohlcv=bars,
            volume_24h_usdt=1e8,
            now_ms=1,
            context=_context(),
            precomputed_liq=replace(liq, zones=(replace(zone, structure_low=93.5),)),
        )
        if tf == "4h":
            assert result.reason_code == "NEAR_OBSTACLE"
        else:
            assert result.reason_code == "STOP_TOO_WIDE"
            assert 7 < result.observed["stop_pct"] < 8


def test_last_closed_4h_bar_is_current_through_next_close_and_grace() -> None:
    from pt_platform.delivery.schemas import archive_after_ms

    deadline = archive_after_ms(12 * 3600, 16 * 3600 - 1)
    assert deadline > (18 * 3600 + 15 * 60) * 1000
    assert deadline == 20 * 3_600_000 + 59_999


def test_same_symbol_impulse_projection_has_four_distinct_native_frames() -> None:
    from pt_platform.strategies.higher_timeframes import Context, frame
    from tests.test_indicators_v2 import _make_rich_ohlcv

    bars = _make_rich_ohlcv(90)
    bars.open[-3:] = [115, 125, 135]
    bars.high[-3:] = [126, 136, 146]
    bars.low[-3:] = [114, 124, 134]
    bars.close[-3:] = [125, 135, 145]
    frames = tuple(frame("WLD", tf, bars) for tf in ("1w", "1d", "4h", "1h"))
    summary = Context(frames[:2], display=frames).summary()
    assert [f.tf for f in frames] == ["1w", "1d", "4h", "1h"]
    assert all(f.trend == 1 for f in frames)
    assert frames[0].rsi is None and all(f.rsi is not None for f in frames[1:])
    assert isinstance(summary["frames"], list) and len(summary["frames"]) == 4


def test_monotone_rally_never_generates_a_priority_change() -> None:
    from tests.test_structures import bars

    data = bars([(p, p + 2, p - 1, p + 1) for p in range(100, 180)])
    result = compute_liquidity_detector(data)
    assert not result.pp_signal.any()
    assert not any(z.kind == "PP" for z in result.zones)
