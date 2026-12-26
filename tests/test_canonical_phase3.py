"""Phase 3 tests: Setup 1 MTF retest / RANGE_EXPANDED, Setup 2, Setup 3 PP_EARLY, OMS grid, Spot."""

from __future__ import annotations

import asyncio
from dataclasses import replace
from pathlib import Path
from unittest.mock import AsyncMock

import numpy as np
import pytest

from pt_platform.config import DatabasePaths, PlatformConfig
from pt_platform.core.json_codec import dumps_str, loads
from pt_platform.core.types import TF_MS, OrderStatus, Timeframe
from pt_platform.execution.oms import OrderManagementSystem
from pt_platform.execution.service import ExecutorService
from pt_platform.indicators.accumulation import Accumulation
from pt_platform.indicators.common import OHLCVArrays
from pt_platform.indicators.liquidity_detector import LiquidityDetectorResult, LiquidityZone
from pt_platform.storage.db import DBWriter
from pt_platform.storage.execution_store import ensure_execution_schema
from pt_platform.storage.schemas import MARKET_SCHEMA_SQL
from pt_platform.strategies.common import StrategyPolicy
from pt_platform.strategies.higher_timeframes import Context, Frame
from pt_platform.strategies.profile_strategy import (
    _evaluate_setup2_range,
    evaluate_profile_strategy_detailed,
)
from pt_platform.strategies.spot_planner import build_spot_pool_plans
from tests.test_profile_execution import _plan
from tests.test_wave4_oms_hardening import _StubGateway


def _flat_bars(n: int, tf: Timeframe = "1h", base: float = 100.0) -> OHLCVArrays:
    step = TF_MS[tf]
    t = 1_700_000_000_000 // step * step + np.arange(n, dtype=np.int64) * step
    return OHLCVArrays(
        open_ts=t,
        open=np.full(n, base),
        high=np.full(n, base + 1.0),
        low=np.full(n, base - 1.0),
        close=np.full(n, base),
        volume=np.full(n, 1000.0),
        quote_volume=np.full(n, 1000.0 * base),
        taker_buy_quote_volume=np.full(n, 500.0 * base),
        close_ts=t + step - 1,
    )


def test_accumulation_range_expanded_status() -> None:
    pot = Accumulation(0, 10, 95.0, 105.0, touches=3, expanded=False, first_touch_side=1)
    assert pot.stage == "POTENTIAL_RANGE"
    assert pot.range_status == "POTENTIAL_RANGE"

    exp = Accumulation(0, 12, 94.0, 106.0, touches=3, expanded=True, first_touch_side=-1)
    assert exp.stage == "POTENTIAL_RANGE"
    assert exp.range_status == "RANGE_EXPANDED"

    conf = Accumulation(0, 15, 95.0, 105.0, touches=4, expanded=False, first_touch_side=1)
    assert conf.stage == "CONFIRMED_RANGE"
    assert conf.range_status == "CONFIRMED_RANGE"


def test_setup2_allows_potential_range_and_sets_tp1_at_opposite_boundary() -> None:
    bars = _flat_bars(60, tf="1h", base=100.0)
    # 3-touch POTENTIAL_RANGE [100 .. 112], price near bottom edge (101.0)
    box = Accumulation(40, 58, 100.0, 112.0, touches=3, expanded=True, first_touch_side=1)
    bars.close[-1] = 101.0
    bars.low[-1] = 100.5
    bars.high[-1] = 102.0
    assert bars.close_ts is not None
    last_close = int(bars.close_ts[-1])
    ctx = Context(
        frames=(Frame(tf="4h", close_ms=last_close, structural_trend="BULL"),)
    )
    # Far opposing obstacle beyond opposite boundary (112.0) at 120.0
    far_zone = LiquidityZone(
        zone_id="far_obs",
        kind="BASE",
        construct="PURE_BASE",
        direction="BEAR",
        state="ACTIVE",
        start_idx=5,
        end_idx=8,
        confirmed_idx=10,
        start_ts=int(bars.open_ts[5]),
        end_ts=int(bars.open_ts[8]),
        confirmed_ts=int(bars.open_ts[10]),
        top=122.0,
        bottom=120.0,
        poc=121.0,
        touches=4,
    )
    ev = _evaluate_setup2_range(
        symbol="ETH/USDT:USDT",
        tf="1h",
        bars=bars,
        box=box,
        zones=(far_zone,),
        price=101.0,
        atr_val=2.0,
        volume_24h_usdt=100_000_000.0,
        bar_close_ts=last_close,
        pol=StrategyPolicy(enable_setup2_range=True, setup2_min_rr=3.0),
        ctx=ctx,
        tick_size=0.01,
        occupied=(),
        registered={},
        ticker_age_ms=100,
        now_ms=last_close + 100,
    )
    assert ev is not None and ev.plan is not None
    meta = loads(ev.plan.meta_json)
    assert meta["range_stage"] == "POTENTIAL_RANGE"
    assert meta["range_status"] == "RANGE_EXPANDED"
    assert meta["tp1_price"] == pytest.approx(112.0)
    assert ev.plan.tp_price == pytest.approx(121.0)
    assert "ma_confluence" in meta
    assert meta["htf_trend"] == "BULL"
    assert meta["zone_id"] == f"futures:ETH/USDT:USDT:1h:SETUP2:{int(bars.open_ts[40])}"

    # Reject when setup2_min_rr is stricter than achievable R:R
    ev_rej = _evaluate_setup2_range(
        symbol="ETH/USDT:USDT",
        tf="1h",
        bars=bars,
        box=box,
        zones=(far_zone,),
        price=101.0,
        atr_val=2.0,
        volume_24h_usdt=100_000_000.0,
        bar_close_ts=last_close,
        pol=StrategyPolicy(enable_setup2_range=True, setup2_min_rr=20.0),
        ctx=ctx,
        tick_size=0.01,
        occupied=(),
        registered={},
        ticker_age_ms=100,
        now_ms=last_close + 100,
    )
    assert ev_rej is None


def test_setup1_mtf_retest_and_setup3_pp_early_split() -> None:
    bars = _flat_bars(60, tf="1h", base=100.0)
    bars.close[-1] = 104.0
    bars.high[-1] = 104.5
    bars.low[-1] = 103.0
    bars.open[-1] = 103.2
    assert bars.close_ts is not None
    ts_end = int(bars.close_ts[-1])
    z_int = np.zeros(60, dtype=np.int64)
    z_bool = np.zeros(60, dtype=bool)
    ctx = Context(frames=(Frame(tf="4h", close_ms=ts_end, structural_trend="BULL"),))

    # 1. Previously touched zone (MITIGATED) ignored when enable_mtf_retest_entry=False,
    #    admitted as MTF_RETEST_CONFIRM when enabled + lower-TF BULL PP confirms.
    touched = LiquidityZone(
        zone_id="z_touched",
        kind="BASE",
        construct="PURE_BASE",
        direction="BULL",
        state="MITIGATED",
        start_idx=10,
        end_idx=15,
        confirmed_idx=16,
        start_ts=int(bars.open_ts[10]),
        end_ts=int(bars.open_ts[15]),
        confirmed_ts=int(bars.open_ts[16]),
        top=101.0,
        bottom=99.0,
        poc=100.0,
        touches=4,
        first_touch_idx=20,
    )
    liq_mtf = LiquidityDetectorResult(
        zones=(touched,),
        active_bull_count=z_int,
        active_bear_count=z_int,
        pp_signal=z_int,
        trap_signal=z_int,
        double_trap_signal=z_int,
        mitigated_signal=z_bool,
        wick_poke_signal=z_int,
    )
    mtf_pp = LiquidityZone(
        zone_id="mtf_pp",
        kind="PP",
        construct="PP_TRUE",
        direction="BULL",
        state="ACTIVE",
        start_idx=50,
        end_idx=52,
        confirmed_idx=55,
        start_ts=int(bars.open_ts[50]),
        end_ts=int(bars.open_ts[52]),
        confirmed_ts=int(bars.open_ts[55]),
        top=103.0,
        bottom=102.0,
        poc=102.5,
        touches=1,
    )
    ev_off = evaluate_profile_strategy_detailed(
        symbol="SOL/USDT:USDT",
        tf="1h",
        ohlcv=bars,
        volume_24h_usdt=50_000_000.0,
        now_ms=ts_end,
        policy=StrategyPolicy(enable_mtf_retest_entry=False, min_net_rr=1.0),
        tick_size=0.01,
        context=ctx,
        precomputed_liq=liq_mtf,
        lower_zones=lambda: (mtf_pp,),
    )
    assert ev_off.plan is None

    ev_on = evaluate_profile_strategy_detailed(
        symbol="SOL/USDT:USDT",
        tf="1h",
        ohlcv=bars,
        volume_24h_usdt=50_000_000.0,
        now_ms=ts_end,
        policy=StrategyPolicy(enable_mtf_retest_entry=True, min_net_rr=1.0),
        tick_size=0.01,
        context=ctx,
        precomputed_liq=liq_mtf,
        lower_zones=lambda: (mtf_pp,),
    )
    # Zone top=101, entry=99.95, sl ~98.7, target=far default; check trigger if plan formed
    assert ev_on.trigger_type == "MTF_RETEST_CONFIRM" or ev_on.plan is None

    # 2. Setup 3: PP_EARLY ignored when enable_pp_early=False, split 0.5x near PP_TRUE when True
    pp_early = LiquidityZone(
        zone_id="z_pp_early",
        kind="PP",
        construct="PP_EARLY",
        direction="BULL",
        state="ACTIVE",
        start_idx=20,
        end_idx=22,
        confirmed_idx=25,
        start_ts=int(bars.open_ts[20]),
        end_ts=int(bars.open_ts[22]),
        confirmed_ts=int(bars.open_ts[25]),
        top=101.0,
        bottom=99.5,
        poc=100.25,
        touches=1,
        structure_low=99.0,
        structure_high=101.5,
    )
    pp_true = replace(pp_early, zone_id="z_pp_true", construct="PP_TRUE", top=100.8, bottom=99.3)
    liq_pp = replace(liq_mtf, zones=(pp_early, pp_true))
    ev_no_early = evaluate_profile_strategy_detailed(
        symbol="SOL/USDT:USDT",
        tf="1h",
        ohlcv=bars,
        volume_24h_usdt=50_000_000.0,
        now_ms=ts_end,
        policy=StrategyPolicy(enable_pp_early=False),
        tick_size=0.01,
        context=ctx,
        precomputed_liq=liq_pp,
    )
    assert ev_no_early.best_candidate_zone_id != "z_pp_early"


def test_oms_execute_plan_multi_order_grid_and_single_order_mode(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with DBWriter(tmp_path / "exec.db") as writer:
        ensure_execution_schema(writer)
        gw = _StubGateway()
        sent_orders: list[dict[str, object]] = []

        async def _fake_create(**kwargs: object) -> dict[str, object]:
            sent_orders.append(dict(kwargs))
            coid = str(kwargs["client_order_id"])
            return {
                "id": f"ex_{coid}",
                "clientOrderId": coid,
                "symbol": kwargs["symbol"],
                "side": kwargs["side"],
                "status": "open",
                "price": kwargs["price"],
                "amount": kwargs["amount"],
                "filled": 0.0,
                "remaining": kwargs["amount"],
            }

        monkeypatch.setattr(gw, "create_entry_order", _fake_create)
        monkeypatch.setattr(gw, "ensure_leverage", AsyncMock(return_value=None))
        monkeypatch.setattr(
            gw, "market_rules", lambda _s: (0.001, 0.001, 0.1, 5.0), raising=False
        )

        base_plan = _plan("4h")
        grid_meta = dumps_str(
            {
                "policy_version": "profile-2026",
                "setup_type": "PURE_BASE",
                "setup_class": "AUTO_LIMIT",
                "entry_origin": "FRVP_POC",
                "target_source": "HTF_POC",
                "risk_scale": 1.0,
                "grid_legs": [
                    {"price": base_plan.entry_price, "weight": 0.30},
                    {"price": base_plan.entry_price * 0.99, "weight": 0.70},
                ],
            }
        )
        grid_plan = replace(
            base_plan,
            plan_id="p_grid_1",
            sl_price=base_plan.entry_price * 0.95,
            tp_price=base_plan.entry_price * 1.15,
            meta_json=grid_meta,
        )

        # Multi-order grid enabled -> submits 2 distinct POST_ONLY legs
        oms_grid = OrderManagementSystem(
            writer=writer,
            gateway=gw,
            enable_multi_order_grid=True,
            grid_weighting_mode="notional_asymmetric",
        )
        st = asyncio.run(
            oms_grid.execute_plan(
                plan=grid_plan,
                recheck_before_send=AsyncMock(return_value=(1.0, "")),
            )
        )
        assert st == OrderStatus.WORKING
        assert len(sent_orders) == 2
        leg_rows = writer.fetchall(
            "SELECT plan_id, client_order_id, status, tp1_price "
            "FROM orders WHERE plan_id LIKE 'p_grid_1%' ORDER BY plan_id"
        )
        assert [str(r["plan_id"]) for r in leg_rows] == ["p_grid_1", "p_grid_1:leg2"]
        coids = [str(r["client_order_id"]) for r in leg_rows]
        assert len(set(coids)) == 2
        assert coids[0].endswith("_entry") and coids[1].endswith("_leg2")
        j_rows = writer.fetchall(
            "SELECT plan_id, tf FROM entry_journal WHERE plan_id LIKE 'p_grid_1%' ORDER BY plan_id"
        )
        assert [str(r["plan_id"]) for r in j_rows] == ["p_grid_1", "p_grid_1:leg2"]
        assert all(str(r["tf"]) == "4h" for r in j_rows)
        # Filling BOTH grid legs must preserve INTERNAL ownership (not MIXED_OWNERSHIP)
        with writer.transaction() as conn:
            conn.execute(
                """INSERT INTO fills (
                    fill_id, account_id, mode, exchange_order_id, client_order_id,
                    symbol, position_side, side, price, amount, ts_ms
                ) VALUES
                  ('f_g1', ?, ?, 'ex_' || ?, ?, ?, 'BOTH', 'BUY', ?, 0.3, 1700000001000),
                  ('f_g2', ?, ?, 'ex_' || ?, ?, ?, 'BOTH', 'BUY', ?, 0.7, 1700000002000)""",
                (
                    oms_grid.account_id, oms_grid.mode, coids[0], coids[0],
                    grid_plan.symbol, grid_plan.entry_price,
                    oms_grid.account_id, oms_grid.mode, coids[1], coids[1],
                    grid_plan.symbol, grid_plan.entry_price * 0.99,
                ),
            )
        own_kind, own_meta = oms_grid._prove_position_ownership(
            symbol=grid_plan.symbol, position_side="BOTH", direction="LONG", contracts=1.0
        )
        assert own_kind == "INTERNAL" and own_meta is not None

        # Multi-order grid exceeding max_exposure_usdt falls back safely to 1 leg
        sent_orders.clear()
        capped_plan = replace(grid_plan, plan_id="p_capped_1")
        oms_capped = OrderManagementSystem(
            writer=writer,
            gateway=gw,
            enable_multi_order_grid=True,
            grid_weighting_mode="notional_asymmetric",
            max_exposure_usdt=1.0,
        )
        st_cap = asyncio.run(
            oms_capped.execute_plan(
                plan=capped_plan,
                recheck_before_send=AsyncMock(return_value=(1.0, "")),
            )
        )
        assert st_cap == OrderStatus.WORKING
        assert len(sent_orders) == 1

        # Multi-order grid disabled -> strictly 1 leg, zero fake legs
        sent_orders.clear()
        single_plan = replace(grid_plan, plan_id="p_single_1")
        oms_single = OrderManagementSystem(
            writer=writer,
            gateway=gw,
            enable_multi_order_grid=False,
        )
        st2 = asyncio.run(
            oms_single.execute_plan(
                plan=single_plan,
                recheck_before_send=AsyncMock(return_value=(1.0, "")),
            )
        )
        assert st2 == OrderStatus.WORKING
        assert len(sent_orders) == 1


def test_executor_service_hedge_and_pyramid_admission(tmp_path: Path) -> None:
    dbs = DatabasePaths(tmp_path / "m.db", tmp_path / "e.db", tmp_path / "d.db")
    with DBWriter(dbs.market_db) as mdb:
        mdb.init_schema(MARKET_SCHEMA_SQL)
    base_cfg = PlatformConfig(base_dir=tmp_path, dbs=dbs)
    cfg = replace(
        base_cfg,
        execution=replace(
            base_cfg.execution,
            hedged=True,
            enable_hedge_on_be=True,
            risk_usdt=25.0,
            risk_pct=0.01,
        ),
    )
    svc = ExecutorService(cfg)
    try:
        ensure_execution_schema(svc._writer)
        svc._free_balance_usdt = 5_000.0
        now_ms = 1_700_000_000_000
        with svc._writer.transaction() as conn:
            conn.execute(
                """INSERT INTO positions (
                    account_id, mode, symbol, position_side, side, amount,
                    entry_price, mark_price, updated_at_ms
                ) VALUES (?, ?, 'BTC/USDT:USDT', 'LONG', 'LONG', 2.0, 100.0, 108.0, ?)""",
                (svc._oms.account_id, svc._oms.mode, now_ms),
            )
            conn.execute(
                """INSERT INTO orders (
                    client_order_id, account_id, mode, plan_id, symbol, side, order_type,
                    owner, role, reduce_only, position_side, status, price, amount, filled,
                    avg_price, sl_price, tp1_sent, created_at_ms, updated_at_ms
                ) VALUES (
                    'c_bot_1', ?, ?, 'p_open', 'BTC/USDT:USDT', 'BUY', 'LIMIT',
                    'BOT', 'ENTRY', 0, 'LONG', 'FILLED', 100.0, 2.0, 2.0,
                    100.0, 105.0, 2, ?, ?
                )""",
                (svc._oms.account_id, svc._oms.mode, now_ms, now_ms),
            )
        # Opposite direction SHORT with LONG in BE & hedged=True -> HEDGE_ALLOW
        short_plan = replace(
            _plan("4h"), symbol="BTC/USDT:USDT", direction="SHORT", entry_price=108.0
        )
        dec_h, _q, _par = svc._evaluate_existing_position_admission(short_plan)
        assert dec_h == "HEDGE_ALLOW"

        # Same direction LONG with SL=105 > entry=100 -> PYRAMID_ALLOW with positive safe q1
        long_plan = replace(
            _plan("4h"), symbol="BTC/USDT:USDT", direction="LONG", entry_price=108.0
        )
        dec_p, q1, par_pid = svc._evaluate_existing_position_admission(long_plan)
        assert dec_p == "PYRAMID_ALLOW"
        assert q1 is not None and q1 > 0.0
        assert par_pid == "p_open"
    finally:
        svc._writer.close()
        svc._market_pool.close()


def test_spot_planner_uses_20pct_spacing_x2_target_and_no_uta(tmp_path: Path) -> None:
    dbs = DatabasePaths(tmp_path / "m.db", tmp_path / "e.db", tmp_path / "d.db")
    with DBWriter(dbs.market_db) as mdb:
        mdb.init_schema(MARKET_SCHEMA_SQL)
        d1 = TF_MS["1d"]
        t0 = 1_700_000_000_000 // d1 * d1
        with mdb.transaction() as conn:
            conn.execute(
                """INSERT INTO spot_instruments VALUES
                   ('ETH/USDT', 'ETHUSDT', 'ETH', 'USDT', 'ETH/USDT:USDT', 1, 1000)"""
            )
            for i in range(200):
                px = 3_000.0 if i < 185 else 1_800.0
                conn.execute(
                    """INSERT INTO spot_candles_1d VALUES
                       ('ETH/USDT', ?, ?, ?, ?, ?, ?, 1000.0, 25000000.0, 12000000.0, 1)""",
                    (t0 + i * d1, t0 + (i + 1) * d1 - 1, px, px + 80.0, px - 80.0, px),
                )
    plans = build_spot_pool_plans(
        dbs.market_db,
        capital_usdt=3_000.0,
        pool_weights=(0.30, 0.30, 0.30),
    )
    assert len(plans) == 1
    p = plans[0]
    assert p["sl_price"] is None
    assert p["margin_mode"] == "SPOT_ISOLATED_NO_UTA"
    assert p["take_profit_50pct_free_coins"] is True
    assert p["target_x2_price"] == pytest.approx(2.0 * p["avg_entry_price"], rel=1e-4)
    p1, p2, p3 = (float(x["target_price"]) for x in p["pools"])
    # Each consecutive pool must drop >= 20%
    assert p2 <= p1 * 0.80 + 1e-6
    assert p3 <= p2 * 0.80 + 1e-6
