"""Profile risk geometry and reuse of closed native liquidity calculations."""

from dataclasses import replace
from pathlib import Path

import pytest

from pt_platform.config import ExecutionConfig
from pt_platform.core.types import TF_MS, Timeframe
from pt_platform.execution.risk import BingXQuote, evaluate_pre_trade_risk
from pt_platform.storage.db import DBWriter
from pt_platform.storage.schemas import MARKET_SCHEMA_SQL
from pt_platform.strategies.higher_timeframes import HigherTimeframes
from pt_platform.strategies.profile_strategy import evaluate_profile_strategy_detailed
from tests.test_profile_execution import _plan
from tests.test_strategies_v2 import _context, _make_base_breakout_and_retest


@pytest.mark.parametrize(
    ("tf", "stop", "reason"),
    [
        ("15m", 99.251, "OK"),
        ("15m", 99.351, "STOP_BELOW_FLOOR"),
        ("15m", 99.304, "OK"),
        ("15m", 94.99, "STOP_EXCEEDS_CEILING"),
        ("1h", 99.051, "STOP_BELOW_FLOOR"),
        ("1h", 92.99, "STOP_EXCEEDS_CEILING"),
        ("4h", 92.501, "OK"),
        ("4h", 91.99, "STOP_EXCEEDS_CEILING"),
        ("1d", 92.50, "OK"),
        ("1d", 89.99, "STOP_EXCEEDS_CEILING"),
    ],
)
def test_rounded_profile_stop(tf: Timeframe, stop: float, reason: str) -> None:
    result = evaluate_pre_trade_risk(
        plan=replace(_plan(tf), sl_price=stop, tp_price=125),
        quote=BingXQuote(100.2, 100.3, 100.25),
        free_balance_usdt=1000,
        open_positions_count=0,
        open_exposure_usdt=0,
        has_symbol_position=False,
        min_qty=0.01,
        min_notional=5,
        cfg=ExecutionConfig(),
        tradable_on_bingx=True,
        tick_size=0.01,
    )
    assert result.reason.split("(")[0] == reason
    assert result.approved == (reason == "OK")


@pytest.mark.parametrize(
    ("edge", "reason"), [(102.7, "NEAR_OBSTACLE"), (105.0, "TARGET_OUT_OF_RANGE")]
)
def test_near_edge_net_rr_precedes_distant_poc(edge: float, reason: str) -> None:
    bars = _make_base_breakout_and_retest().slice_prefix(31)
    bars.low[9] = 99.15
    ctx = _context()
    higher = ctx.frames[0]
    zone = replace(higher.zones[0], bottom=edge, top=121, poc=120)
    result = evaluate_profile_strategy_detailed(
        symbol="X",
        tf="1h",
        ohlcv=bars,
        volume_24h_usdt=1e8,
        now_ms=1,
        context=replace(ctx, frames=(replace(higher, zones=(zone,)),)),
    )
    assert result.reason_code == reason
    if reason == "NEAR_OBSTACLE":
        assert result.nearest_obstacle_r is not None and result.nearest_obstacle_r > 2.5
        assert result.observed["edge_net_rr"] < 2.5


def test_native_liquidity_shared_with_htf_until_next_closed_bar(tmp_path: Path) -> None:
    bars = _make_base_breakout_and_retest()
    bars.open_ts[:] -= bars.open_ts[0] % TF_MS["1h"]
    assert bars.close_ts is not None
    bars.close_ts[:] = bars.open_ts + TF_MS["1h"] - 1
    with DBWriter(tmp_path / "market.db") as writer:
        writer.init_schema(MARKET_SCHEMA_SQL)
        higher = HigherTimeframes(writer)
        first = higher.native_liquidity("X", "1h", bars.slice_prefix(34))
        end = int(bars.close_ts[-2])
        initial = higher.load("X", "15m", end).frames[-1]
        assert initial.tf == "1h" and initial.close_ms == end
        assert higher.load("X", "15m", end + TF_MS["15m"]).frames[-1] is initial
        assert higher.native_liquidity("X", "1h", bars.slice_prefix(34)) is first
        assert higher.native_liquidity("Y", "1h", bars.slice_prefix(34)) is not first
        incomplete = replace(bars, close_ts=bars.close_ts - 1)
        higher.native_liquidity("X", "1h", incomplete)
        assert higher.native_liquidity("X", "1h", bars.slice_prefix(34)) is first
        latest = higher.native_liquidity("X", "1h", bars)
        assert latest is not first
        assert higher.load("X", "15m", int(bars.close_ts[-1])).frames[-1] is not initial
        higher.native_liquidity("X", "1h", bars.slice_prefix(34))
        assert higher.native_liquidity("X", "1h", bars) is latest


def test_warm_uses_only_complete_frames_and_shares_native_result(tmp_path: Path) -> None:
    from pt_platform.core.types import Candle
    from pt_platform.indicators.common import OHLCVArrays
    from pt_platform.storage.market_store import load_market_snapshot, write_candles

    step = TF_MS["1h"]
    end = 40 * step - 1
    with DBWriter(tmp_path / "market.db") as writer:
        writer.init_schema(MARKET_SCHEMA_SQL)
        higher = HigherTimeframes(writer)
        assert higher.warm("X", end).missing == ("1d", "4h", "1h")
        write_candles(
            writer,
            [
                Candle("X", "1h", t, t + step - 1, 100, 101, 99, 100, 1, 100, 50, 5)
                for t in range(step, 41 * step, step)
            ],
        )
        warmed = higher.warm("X", end + step // 2)
        assert warmed.missing == ("1d", "4h")
        assert warmed.frames[-1].close_ms == end
        assert higher.load("X", "15m", end).frames[-1] is warmed.frames[-1]
        cached = higher.cache.get("X", "1h", end + 1 - step)
        assert cached is not None
        snap = load_market_snapshot(writer, "X", "1h", as_of_open_ts=end + 1 - step)
        assert snap is not None
        assert (
            higher.native_liquidity("X", "1h", OHLCVArrays.from_snapshot(snap)) is cached.liquidity
        )
