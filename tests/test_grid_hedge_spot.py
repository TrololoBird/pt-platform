"""TDD tests for grids, safe q1 add, hedge/pyramid, R-45 cancel, & spot 3-pool."""

from __future__ import annotations

import asyncio
from pathlib import Path
from unittest.mock import AsyncMock

import ccxt
import pytest

from pt_platform.collector.external_feeds import cme_market_schedule
from pt_platform.config import DatabasePaths, PlatformConfig
from pt_platform.core.json_codec import dumps_str
from pt_platform.core.types import TF_MS
from pt_platform.delivery.runtime import DeliveryRuntime
from pt_platform.execution.entry_policy import profile_rejection
from pt_platform.execution.grid_planner import (
    compute_grid_allocations,
    compute_safe_add_qty,
    evaluate_hedge_or_pyramid_admission,
)
from pt_platform.execution.oms import OrderManagementSystem
from pt_platform.storage.db import DBWriter
from pt_platform.storage.execution_store import ensure_execution_schema
from pt_platform.storage.schemas import MARKET_SCHEMA_SQL
from pt_platform.strategies.common import build_price_grid_legs
from pt_platform.strategies.spot_planner import build_spot_pool_plans
from tests.test_profile_execution import _plan
from tests.test_wave4_oms_hardening import _StubGateway


def test_grid_allocations_equal_risk_vs_notional_asymmetric_30_70() -> None:
    legs = build_price_grid_legs(
        entry_price=100.0,
        anchor_price=98.0,
        sl_price=95.0,
        tf="4h",
        tick_size=0.1,
        weighting_mode="notional_asymmetric",
        enable_multi_order_grid=True,
    )
    assert len(legs) == 2
    assert legs[0]["price"] == 100.0
    assert legs[1]["price"] == 99.0

    alloc_eq = compute_grid_allocations(
        legs=legs,
        sl_price=95.0,
        direction="LONG",
        total_risk_usdt=25.0,
        round_trip_cost_rate=0.0009,
        stop_slippage_rate=0.0005,
        weighting_mode="equal_risk",
    )
    alloc_30_70 = compute_grid_allocations(
        legs=legs,
        sl_price=95.0,
        direction="LONG",
        total_risk_usdt=25.0,
        round_trip_cost_rate=0.0009,
        stop_slippage_rate=0.0005,
        weighting_mode="notional_asymmetric",
    )
    assert alloc_eq[0].risk_usdt == pytest.approx(alloc_eq[1].risk_usdt, rel=1e-6)
    assert sum(a.risk_usdt for a in alloc_eq) == pytest.approx(25.0, rel=1e-6)
    assert sum(a.risk_usdt for a in alloc_30_70) == pytest.approx(25.0, rel=1e-6)
    assert alloc_30_70[1].notional_usdt / alloc_30_70[0].notional_usdt == pytest.approx(70.0 / 30.0)
    # Mathematically non-equivalent!
    assert alloc_eq[0].notional_usdt != pytest.approx(alloc_30_70[0].notional_usdt, rel=1e-2)


def test_safe_add_q1_formula_long_and_short_with_fees_and_funding() -> None:
    f_in, f_out, funding = 0.0002, 0.0005, 1.5
    # LONG: E0=100, q0=2.0, guard=105, E1=108 -> net PnL of (q0+q1) exiting at guard == 0
    q1_l = compute_safe_add_qty(
        q0=2.0,
        entry0=100.0,
        entry1=108.0,
        guard_price=105.0,
        direction="LONG",
        fee_in_rate=f_in,
        fee_out_rate=f_out,
        funding_paid_usdt=funding,
    )
    assert q1_l > 0.0
    net_at_guard_l = (
        (2.0 + q1_l) * 105.0 * (1.0 - f_out)
        - (2.0 * 100.0 + q1_l * 108.0) * (1.0 + f_in)
        - funding
    )
    assert net_at_guard_l == pytest.approx(0.0, abs=1e-9)

    # SHORT: E0=100, q0=2.0, guard=95, E1=92 -> net PnL of (q0+q1) buying back at guard == 0
    q1_s = compute_safe_add_qty(
        q0=2.0,
        entry0=100.0,
        entry1=92.0,
        guard_price=95.0,
        direction="SHORT",
        fee_in_rate=f_in,
        fee_out_rate=f_out,
        funding_paid_usdt=funding,
    )
    assert q1_s > 0.0
    net_at_guard_s = (
        (2.0 * 100.0 + q1_s * 92.0) * (1.0 - f_in)
        - (2.0 + q1_s) * 95.0 * (1.0 + f_out)
        - funding
    )
    assert net_at_guard_s == pytest.approx(0.0, abs=1e-9)

    # Unsafe guard (below breakeven) -> returns 0.0
    assert (
        compute_safe_add_qty(
            q0=2.0, entry0=100.0, entry1=102.0, guard_price=99.0, direction="LONG",
            fee_in_rate=f_in, fee_out_rate=f_out, funding_paid_usdt=0.0,
        )
        == 0.0
    )


def test_hedge_on_be_pyramiding_and_entry_policy_setup2_admission() -> None:
    assert (
        evaluate_hedge_or_pyramid_admission(
            existing_side="LONG",
            existing_in_be=True,
            new_direction="SHORT",
            hedged=True,
            enable_hedge_on_be=True,
            combined_risk_usdt=10.0,
            max_trade_risk_usdt=25.0,
        )
        == "HEDGE_ALLOW"
    )
    assert (
        evaluate_hedge_or_pyramid_admission(
            existing_side="LONG",
            existing_in_be=False,
            new_direction="SHORT",
            hedged=True,
            enable_hedge_on_be=True,
            combined_risk_usdt=10.0,
            max_trade_risk_usdt=25.0,
        )
        == "HEDGE_BLOCKED"
    )
    assert (
        evaluate_hedge_or_pyramid_admission(
            existing_side="LONG",
            existing_in_be=True,
            new_direction="LONG",
            hedged=False,
            enable_hedge_on_be=True,
            combined_risk_usdt=20.0,
            max_trade_risk_usdt=25.0,
        )
        == "PYRAMID_ALLOW"
    )
    setup2 = _plan("1h")
    setup2_meta = dumps_str(
        {
            "policy_version": "profile-2026",
            "setup_type": "SETUP2_RANGE",
            "setup_class": "AUTO_LIMIT",
            "entry_origin": "RANGE_BOUNDARY",
            "target_source": "RANGE_BOUNDARY",
            "risk_scale": 0.25,
        }
    )
    from dataclasses import replace

    valid_s2 = replace(setup2, risk_scale=0.25, meta_json=setup2_meta)
    assert profile_rejection(valid_s2) == ""


@pytest.mark.parametrize("base, expected", [("BTC", 1), ("ETH", 1), ("ETHFI", 0), ("SOL", 0)])
def test_oms_r45_grid_cancel_on_be_and_r19_weekend_cancel(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, base: str, expected: int
) -> None:
    with DBWriter(tmp_path / "exec.db") as writer:
        ensure_execution_schema(writer)
        gw = _StubGateway()
        monkeypatch.setattr(
            gw, "cancel_order", AsyncMock(return_value={"id": "ex_leg2", "status": "canceled"})
        )
        monkeypatch.setattr(
            gw,
            "fetch_order",
            AsyncMock(
                side_effect=lambda oid, sym: {
                    "id": oid,
                    "clientOrderId": "pt_leg2" if oid == "ex_leg2" else "pt_other",
                    "symbol": sym,
                    "side": "buy",
                    "status": "canceled",
                    "amount": 1.0,
                    "filled": 0.0,
                    "remaining": 1.0,
                    "info": {"positionSide": "BOTH"},
                }
            ),
        )
        oms = OrderManagementSystem(writer=writer, gateway=gw)
        now_ms = 1_700_000_000_000
        with writer.transaction() as conn:
            conn.execute(
                """INSERT INTO orders (
                    client_order_id, account_id, mode, exchange_order_id, plan_id, symbol,
                    side, order_type, owner, role, reduce_only, position_side, status,
                    price, amount, filled, created_at_ms, updated_at_ms
                ) VALUES (
                    'pt_leg2', ?, ?, 'ex_leg2', 'p1:leg2', 'BTC/USDT:USDT',
                    'BUY', 'LIMIT', 'BOT', 'ENTRY', 0, 'BOTH', 'WORKING',
                    98.0, 1.0, 0.0, ?, ?
                ), (
                    'pt_other', ?, ?, 'ex_other', 'other_plan', ?,
                    'BUY', 'LIMIT', 'BOT', 'ENTRY', 0, 'BOTH', 'WORKING',
                    3000.0, 0.5, 0.0, ?, ?
                )""",
                (
                    oms.account_id, oms.mode, now_ms, now_ms,
                    oms.account_id, oms.mode, f"{base}/USDT:USDT", now_ms, now_ms,
                ),
            )
        cancelled_grid = asyncio.run(oms.cancel_unfilled_grid_legs("p1"))
        assert cancelled_grid == 1
        st = writer.fetchone("SELECT status FROM orders WHERE client_order_id='pt_leg2'")
        assert st is not None and st[0] == "CANCELLED"

        # R-19 applies only to the two CME underlyings.
        weekend_cme = cme_market_schedule(
            # Sun Jun 7 2026 14:30 CT -> 2.5h before 17:00 CT open
            1_780_860_600_000,
            session_mode="5-day",
            weekend_cancel_before_open_hours=3.0,
        )
        cancelled_wk = asyncio.run(oms.cancel_weekend_cme_orders(cme_schedule=weekend_cme))
        assert cancelled_wk == expected
        st2 = writer.fetchone("SELECT status FROM orders WHERE client_order_id='pt_other'")
        assert st2 is not None and st2[0] == ("CANCELLED" if expected else "WORKING")


def test_spot_3_pool_planner_and_delivery_endpoints(tmp_path: Path) -> None:
    dbs = DatabasePaths(tmp_path / "m.db", tmp_path / "e.db", tmp_path / "d.db")
    with DBWriter(dbs.market_db) as mdb:
        mdb.init_schema(MARKET_SCHEMA_SQL)
        d1 = TF_MS["1d"]
        t0 = 1_700_000_000_000 // d1 * d1
        with mdb.transaction() as conn:
            conn.execute(
                """INSERT INTO spot_instruments VALUES
                   ('BTC/USDT', 'BTCUSDT', 'BTC', 'USDT', 'BTC/USDT:USDT', 1, 1000)"""
            )
            for i in range(200):
                px = 40_000.0 if i < 190 else 25_000.0
                conn.execute(
                    """INSERT INTO spot_candles_1d VALUES
                       ('BTC/USDT', ?, ?, ?, ?, ?, ?, 1000.0, 25000000.0, 12000000.0, 1)""",
                    (t0 + i * d1, t0 + (i + 1) * d1 - 1, px, px + 500.0, px - 500.0, px),
                )
            cap_json = (
                '{"btc_dominance_pct":55.0,"stable_dominance_pct":7.5,"stable_mcap_delta_pct":-1.5}'
            )
            cme_json = '{"session_mode":"7-day","is_closed":false,"cme_basis_pct":0.25}'
            conn.execute(
                """INSERT INTO external_feed_snapshots VALUES
                   ('CRYPTOCAP', 'coingecko', 1000, ?),
                   ('CME_BTC', 'cme_schedule', 1000, ?)""",
                (cap_json, cme_json),
            )
    plans = build_spot_pool_plans(
        dbs.market_db,
        capital_usdt=3_000.0,
        pool_weights=(0.30, 0.30, 0.30),
    )
    assert len(plans) >= 1
    assert plans[0]["symbol"] == "BTC/USDT"
    assert "stable_mcap_delta_pct" not in plans[0]
    assert plans[0]["sl_price"] is None
    assert len(plans[0]["pools"]) == 3
    assert plans[0]["pools"][0]["allocation_usdt"] == pytest.approx(900.0)
    assert plans[0]["cash_reserve_usdt"] == pytest.approx(300.0)

    rt = DeliveryRuntime(PlatformConfig(base_dir=tmp_path, dbs=dbs))
    try:
        feeds = rt.load_external_feeds()
        assert "CRYPTOCAP" in feeds and "CME_BTC" in feeds
        spot_plans = rt.load_spot_plans(capital_usdt=3_000.0)
        assert len(spot_plans.items) >= 1
    finally:
        rt.close()


def test_breaker_grid_planner_rejects_bad_weights_slippage_and_nan_funding() -> None:
    assert (
        compute_grid_allocations(
            legs=[{"price": 100.0, "weight": -1.0}, {"price": 98.0, "weight": 2.0}],
            sl_price=95.0,
            direction="LONG",
            total_risk_usdt=25.0,
            round_trip_cost_rate=0.0009,
            stop_slippage_rate=0.0005,
            weighting_mode="notional_asymmetric",
        )
        == []
    )
    assert (
        compute_grid_allocations(
            legs=[{"price": 100.0, "weight": 1.0}],
            sl_price=95.0,
            direction="LONG",
            total_risk_usdt=25.0,
            round_trip_cost_rate=0.0009,
            stop_slippage_rate=-0.2,
            weighting_mode="equal_risk",
        )
        == []
    )
    assert (
        compute_safe_add_qty(
            q0=2.0,
            entry0=100.0,
            entry1=108.0,
            guard_price=105.0,
            direction="LONG",
            fee_in_rate=0.0002,
            fee_out_rate=0.0005,
            funding_paid_usdt=float("nan"),
        )
        == 0.0
    )
    assert (
        evaluate_hedge_or_pyramid_admission(
            existing_side="LONG",
            existing_in_be=True,
            new_direction="LONG",
            hedged=False,
            enable_hedge_on_be=True,
            combined_risk_usdt=float("nan"),
            max_trade_risk_usdt=25.0,
        )
        == "PYRAMID_BLOCKED"
    )


def test_breaker_oms_cancel_does_not_clobber_raced_fill_or_empty_ex_id(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with DBWriter(tmp_path / "exec_race.db") as writer:
        ensure_execution_schema(writer)
        gw = _StubGateway()
        monkeypatch.setattr(gw, "cancel_order", AsyncMock(side_effect=ccxt.OrderNotFound("gone")))
        monkeypatch.setattr(
            gw,
            "fetch_order",
            AsyncMock(
                return_value={
                    "id": "ex_leg2",
                    "clientOrderId": "pt_leg2",
                    "symbol": "BTC/USDT:USDT",
                    "side": "buy",
                    "status": "closed",
                    "amount": 1.0,
                    "filled": 1.0,
                    "remaining": 0.0,
                    "average": 98.0,
                    "info": {"positionSide": "BOTH"},
                }
            ),
        )
        oms = OrderManagementSystem(writer=writer, gateway=gw)
        now_ms = 1_700_000_000_000
        with writer.transaction() as conn:
            conn.execute(
                """INSERT INTO orders (
                    client_order_id, account_id, mode, exchange_order_id, plan_id, symbol,
                    side, order_type, owner, role, reduce_only, position_side, status,
                    price, amount, filled, sl_price, tp_price, created_at_ms, updated_at_ms
                ) VALUES (
                    'pt_leg2', ?, ?, 'ex_leg2', 'p1:leg2', 'BTC/USDT:USDT',
                    'BUY', 'LIMIT', 'BOT', 'ENTRY', 0, 'BOTH', 'WORKING',
                    98.0, 1.0, 0.0, 95.0, 110.0, ?, ?
                ), (
                    'pt_inflight', ?, ?, '', 'p1:leg3', 'BTC/USDT:USDT',
                    'BUY', 'LIMIT', 'BOT', 'ENTRY', 0, 'BOTH', 'SUBMITTED',
                    97.0, 1.0, 0.0, 95.0, 110.0, ?, ?
                )""",
                (
                    oms.account_id, oms.mode, now_ms, now_ms,
                    oms.account_id, oms.mode, now_ms, now_ms,
                ),
            )
        cancelled = asyncio.run(oms.cancel_unfilled_grid_legs("p1"))
        assert cancelled == 0
        row_leg2 = writer.fetchone(
            "SELECT status, filled FROM orders WHERE client_order_id='pt_leg2'"
        )
        assert row_leg2 is not None and row_leg2["status"] == "FILLED" and row_leg2["filled"] == 1.0
        row_inflight = writer.fetchone(
            "SELECT status FROM orders WHERE client_order_id='pt_inflight'"
        )
        assert row_inflight is not None and row_inflight["status"] == "SUBMITTED"


def test_breaker_spot_planner_no_alphabetical_truncation_and_micro_precision(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "spot_many.db"
    d1 = TF_MS["1d"]
    t0 = 1_700_000_000_000 // d1 * d1
    with DBWriter(db_path) as mdb:
        mdb.init_schema(MARKET_SCHEMA_SQL)
        with mdb.transaction() as conn:
            for idx in range(90):
                sym = f"AAA{idx:02d}/USDT"
                conn.execute(
                    "INSERT INTO spot_instruments VALUES (?, ?, ?, 'USDT', NULL, 1, 1000)",
                    (sym, f"AAA{idx:02d}USDT", f"AAA{idx:02d}"),
                )
                for i in range(65):
                    conn.execute(
                        """INSERT INTO spot_candles_1d VALUES
                           (?, ?, ?, 100.0, 101.0, 99.0, 100.0, 100.0, 10000.0, 5000.0, 1)""",
                        (sym, t0 + i * d1, t0 + (i + 1) * d1 - 1),
                    )
            conn.execute(
                """INSERT INTO spot_instruments VALUES
                   ('ZEC/USDT', 'ZECUSDT', 'ZEC', 'USDT', 'ZEC/USDT:USDT', 1, 1000)"""
            )
            for i in range(200):
                px = 1e-9 * (4.0 if i < 190 else 1.2)
                conn.execute(
                    """INSERT INTO spot_candles_1d VALUES
                       ('ZEC/USDT', ?, ?, ?, ?, ?, ?, 1000.0, 1.0, 0.5, 1)""",
                    (t0 + i * d1, t0 + (i + 1) * d1 - 1, px, px * 1.1, px * 0.9, px),
                )
    plans = build_spot_pool_plans(db_path, capital_usdt=3_000.0, limit=20)
    zec_plans = [p for p in plans if p["symbol"] == "ZEC/USDT"]
    assert len(zec_plans) == 1
    assert zec_plans[0]["pools"][1]["target_price"] > 0.0
    assert build_spot_pool_plans(db_path, pool_weights=(float("nan"), 0.2, 0.2)) == []


def test_judge_process_tp1_cancels_grid_leg_without_deadlock_and_nan_scale_rejected(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from dataclasses import replace

    nan_meta = dumps_str(
        {
            "policy_version": "profile-2026",
            "setup_type": "SETUP2_RANGE",
            "setup_class": "AUTO_LIMIT",
            "entry_origin": "RANGE_BOUNDARY",
            "target_source": "RANGE_BOUNDARY",
            "risk_scale": float("nan"),
        }
    )
    bad_plan = replace(_plan("1h"), risk_scale=float("nan"), meta_json=nan_meta)
    assert profile_rejection(bad_plan) == "INVALID_PROFILE_RISK_SCALE"

    with DBWriter(tmp_path / "exec_tp1_grid.db") as writer:
        ensure_execution_schema(writer)
        gw = _StubGateway()
        gw.positions = [
            {
                "symbol": "BTC/USDT:USDT",
                "side": "long",
                "contracts": 0.5,
                "markPrice": 106.0,
                "info": {"positionSide": "BOTH"},
            }
        ]
        monkeypatch.setattr(
            gw, "cancel_order", AsyncMock(return_value={"id": "ex_leg2", "status": "canceled"})
        )
        monkeypatch.setattr(
            gw,
            "fetch_order",
            AsyncMock(
                return_value={
                    "id": "ex_leg2",
                    "clientOrderId": "pt_leg2",
                    "symbol": "BTC/USDT:USDT",
                    "side": "buy",
                    "status": "canceled",
                    "amount": 1.0,
                    "filled": 0.0,
                    "remaining": 1.0,
                    "info": {"positionSide": "BOTH"},
                }
            ),
        )
        oms = OrderManagementSystem(writer=writer, gateway=gw)
        now_ms = 1_700_000_000_000
        with writer.transaction() as conn:
            conn.execute(
                """INSERT INTO positions (
                    account_id, mode, symbol, position_side, side, amount,
                    entry_price, mark_price, updated_at_ms
                ) VALUES (?, ?, 'BTC/USDT:USDT', 'BOTH', 'LONG', 0.5, 100.0, 106.0, ?)""",
                (oms.account_id, oms.mode, now_ms),
            )
            conn.execute(
                """INSERT INTO orders (
                    client_order_id, account_id, mode, exchange_order_id, plan_id, symbol,
                    side, order_type, owner, role, reduce_only, position_side, status,
                    price, amount, filled, avg_price, sl_price, tp1_price, tp_price,
                    tp1_sent, created_at_ms, updated_at_ms
                ) VALUES (
                    'pt_leg1', ?, ?, 'ex_leg1', 'p1', 'BTC/USDT:USDT',
                    'BUY', 'LIMIT', 'BOT', 'ENTRY', 0, 'BOTH', 'FILLED',
                    100.0, 1.0, 1.0, 100.0, 95.0, 105.0, 112.0, 0, ?, ?
                ), (
                    'pt_tp1_1', ?, ?, 'ex_tp1_1', 'p1', 'BTC/USDT:USDT',
                    'SELL', 'MARKET', 'BOT', 'TP1', 1, 'BOTH', 'FILLED',
                    105.0, 0.5, 0.5, 105.0, NULL, NULL, NULL, 0, ?, ?
                ), (
                    'pt_leg2', ?, ?, 'ex_leg2', 'p1:leg2', 'BTC/USDT:USDT',
                    'BUY', 'LIMIT', 'BOT', 'ENTRY', 0, 'BOTH', 'WORKING',
                    98.0, 1.0, 0.0, NULL, 95.0, NULL, 112.0, 0, ?, ?
                )""",
                (
                    oms.account_id, oms.mode, now_ms, now_ms,
                    oms.account_id, oms.mode, now_ms, now_ms,
                    oms.account_id, oms.mode, now_ms, now_ms,
                ),
            )
            conn.execute(
                """INSERT INTO fills (
                    fill_id, account_id, mode, client_order_id, exchange_order_id, symbol,
                    side, position_side, price, amount, fee, fee_currency, ts_ms
                ) VALUES (
                    'tr_leg1', ?, ?, 'pt_leg1', 'ex_leg1', 'BTC/USDT:USDT',
                    'BUY', 'BOTH', 100.0, 1.0, 0.02, 'USDT', ?
                ), (
                    'tr_tp1_1', ?, ?, 'pt_tp1_1', 'ex_tp1_1', 'BTC/USDT:USDT',
                    'SELL', 'BOTH', 105.0, 0.5, 0.02, 'USDT', ?
                )""",
                (oms.account_id, oms.mode, now_ms - 10, oms.account_id, oms.mode, now_ms),
            )
        oms.handle_ws_positions(gw.positions)
        asyncio.run(asyncio.wait_for(oms.process_tp1(), timeout=5.0))
        row1 = writer.fetchone(
            "SELECT tp1_sent, sl_price FROM orders WHERE client_order_id='pt_leg1'"
        )
        row2 = writer.fetchone("SELECT status FROM orders WHERE client_order_id='pt_leg2'")
        assert row1 is not None and row1["tp1_sent"] == 2 and row1["sl_price"] > 100.0
        assert row2 is not None and row2["status"] == "CANCELLED"
