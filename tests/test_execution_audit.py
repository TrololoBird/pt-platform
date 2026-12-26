"""Executor safety boundaries with local SQLite and isolated CCXT responses."""

import asyncio
import math
import time
from collections.abc import Iterator
from dataclasses import replace
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, Mock

import ccxt
import pytest

from pt_platform.config import DatabasePaths, ExecutionConfig, PlatformConfig
from pt_platform.core.types import OrderStatus
from pt_platform.execution.bingx_gateway import BingXGateway
from pt_platform.execution.protection import inspect_coverage
from pt_platform.execution.risk import BingXQuote, RiskEvaluation, evaluate_pre_trade_risk
from pt_platform.execution.service import ExecutorService
from pt_platform.execution.sizing import size_entry
from pt_platform.storage.db import DBWriter
from tests.test_profile_execution import _plan


@pytest.fixture
def service(tmp_path: Path) -> Iterator[ExecutorService]:
    paths = DatabasePaths(tmp_path / "m.db", tmp_path / "e.db", tmp_path / "d.db")
    with DBWriter(paths.market_db) as market:
        market.execute(
            "CREATE TABLE collector_health (id INTEGER PRIMARY KEY, updated_at_ms INTEGER NOT NULL)"
        )
        market.execute(
            "INSERT INTO collector_health (id, updated_at_ms) VALUES (1, ?)",
            (int(time.time() * 1000),),
        )
    svc = ExecutorService(
        PlatformConfig(tmp_path, paths, execution=ExecutionConfig(kill_switch=False))
    )
    svc._ws_orders_ok = True
    svc._ws_positions_ok = True
    try:
        yield svc
    finally:
        asyncio.run(svc._gw.close())
        svc._writer.close()
        svc._market_pool.close()


@pytest.mark.parametrize("invalid", ["", None, "NaN", "inf", "bad", False])
def test_live_invalid_balance_excludes_virtual_cash(invalid: object) -> None:
    gateway = BingXGateway(ExecutionConfig())
    try:
        assert gateway.free_balance({"USDT": {"free": invalid}, "OTHER": {"free": 42}}) is None
        assert gateway.free_balance({"free": {"OTHER": 42, "USDT": invalid}}) is None
    finally:
        asyncio.run(gateway.close())


@pytest.mark.parametrize("value", ["", None, "false", 0])
def test_missing_position_mode_never_confirms_both(service: ExecutorService, value: object) -> None:
    gateway = service._gw
    gateway.position_mode_synced = True
    gateway._ex.fetch_position_mode = AsyncMock(return_value={"hedged": value})
    gateway._ex.set_position_mode = AsyncMock()
    with pytest.raises(TypeError, match="hedged"):
        asyncio.run(gateway.sync_position_mode(False))
    assert not gateway.position_mode_synced
    gateway._ex.set_position_mode.assert_not_awaited()


def test_mode_requires_verified_change(service: ExecutorService) -> None:
    gateway = service._gw
    gateway._ex.fetch_position_mode = AsyncMock(side_effect=[{"hedged": False}, {"hedged": True}])
    gateway._ex.set_position_mode = AsyncMock()
    assert asyncio.run(gateway.sync_position_mode(True))
    assert gateway.position_mode_synced
    gateway._ex.set_position_mode.assert_awaited_once_with(True)


def _risk(**changes: Any) -> RiskEvaluation:
    kwargs: dict[str, Any] = dict(
        plan=_plan(),
        quote=BingXQuote(101, 102, 101, 1000000, 1000000),
        now_ms=1000000,
        live_volume_24h_usdt=10_000_000.0,
        live_ticker_ts_ms=1000000,
        min_qty=0.01,
        min_notional=5.0,
        open_exposure_usdt=0.0,
        open_positions_count=0,
        has_symbol_position=False,
        free_balance_usdt=1000.0,
        tradable_on_bingx=True,
        cfg=ExecutionConfig(kill_switch=False),
    )
    return evaluate_pre_trade_risk(**(kwargs | changes))


@pytest.mark.parametrize(
    "field", ["open_exposure_usdt", "min_qty", "min_notional", "step_size", "tick_size"]
)
@pytest.mark.parametrize("bad", [math.nan, math.inf, -1.0])
def test_invalid_risk_inputs(field: str, bad: float) -> None:
    assert not _risk(**{field: bad}).approved


@pytest.mark.parametrize(
    ("age", "valid"), [(-1001, False), (-1000, True), (15000, True), (15001, False)]
)
def test_quote_skew_boundaries(age: int, valid: bool) -> None:
    assert _risk(now_ms=1000000 + age).approved is valid


@pytest.mark.parametrize(
    ("age", "valid"), [(-1001, False), (-1000, True), (600000, True), (600001, False)]
)
def test_short_skew_boundaries(age: int, valid: bool) -> None:
    plan = replace(_plan(), direction="SHORT", sl_price=102, tp_price=94)
    decision = _risk(
        plan=plan,
        quote=BingXQuote(98, 99, 99, 1000000, 1000000),
        live_volume_24h_usdt=25_000_000.0,
        live_ticker_ts_ms=1000000 - age,
    )
    assert decision.approved is valid


def test_partial_live_short_quote_cannot_use_plan_timestamp() -> None:
    meta = _plan().meta_json.replace("{", '{"ticker_ts_ms":1000000,')
    plan = replace(_plan(), direction="SHORT", sl_price=102, tp_price=94, meta_json=meta)
    decision = _risk(
        plan=plan,
        quote=BingXQuote(98, 99, 99, 1000000, 1000000),
        live_volume_24h_usdt=25_000_000.0,
        live_ticker_ts_ms=None,
    )
    assert decision.reason == "STALE_MARKET_DATA"


@pytest.mark.parametrize("formatted", [math.nan, math.inf, 0.0, 100.0])
def test_invalid_formatted_amount(
    service: ExecutorService, formatted: float, monkeypatch: pytest.MonkeyPatch
) -> None:
    gw = service._gw
    monkeypatch.setattr(gw, "market_rules", Mock(return_value=(0.01, 0.01, 0.01, 5.0)))
    monkeypatch.setattr(gw, "has_market", Mock(return_value=True))
    monkeypatch.setattr(gw, "format_amount", Mock(return_value=formatted))
    result = size_entry(
        _plan(),
        BingXQuote(101, 102, 101, 9000, 9000),
        9000,
        1000.0,
        ExecutionConfig(kill_switch=False),
        gw,
        service._oms,
        live_volume_24h_usdt=10_000_000.0,
        live_ticker_ts_ms=9000,
    )
    assert result == (0.0, "INVALID_ROUNDED_AMOUNT")


def test_invalid_protection_remaining() -> None:
    order = dict(
        symbol="X",
        id="owned",
        type="STOP_MARKET",
        side="sell",
        remaining="",
        stopPrice=98,
        amount=1,
        reduceOnly=True,
    )
    coverage = inspect_coverage(
        [order],
        symbol="X",
        position_side="BOTH",
        close_side="sell",
        kind="STOP_MARKET",
        price=98,
        qty=1,
        known_ids={"owned"},
        entry_ids=set(),
    )
    assert not coverage.valid
    assert coverage.owned == ("owned",)


def test_failed_balance_refresh_blocks_reconciliation(
    service: ExecutorService, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def reconcile(**_kw: object) -> bool:
        service._oms.reconciled = True
        return True

    service._gw.position_mode_synced = True
    service._balance_updated_ms = 1_000_000
    service._ws_orders_ok = True
    service._ws_positions_ok = True
    service._oms.reconciled = True
    assert service._can_accept_new_entries(1_000_000) == (True, "OK")
    monkeypatch.setattr(service._oms, "startup_reconciliation", reconcile)
    monkeypatch.setattr(service, "_refresh_balance", AsyncMock(side_effect=ccxt.NetworkError()))
    asyncio.run(service._reconcile_after_disconnect("orders"))
    assert service._can_accept_new_entries(1_000_000) == (False, "NOT_RECONCILED")


@pytest.mark.parametrize(
    ("exception", "expected", "locked"),
    [
        (ccxt.AuthenticationError(), OrderStatus.REJECTED, True),
        (ccxt.NetworkError(), OrderStatus.IN_FLIGHT, False),
        (ccxt.InvalidOrder(), OrderStatus.REJECTED, False),
        (ValueError(), OrderStatus.REJECTED, False),
    ],
)
def test_entry_failure_state(
    service: ExecutorService,
    monkeypatch: pytest.MonkeyPatch,
    exception: Exception,
    expected: OrderStatus,
    locked: bool,
) -> None:
    monkeypatch.setattr(service._gw, "ensure_leverage", AsyncMock())
    monkeypatch.setattr(service._gw, "create_entry_order", AsyncMock(side_effect=exception))
    status = asyncio.run(
        service._oms.execute_plan(
            plan=_plan(), recheck_before_send=AsyncMock(return_value=(1.0, ""))
        )
    )
    assert status == expected
    assert service._oms.auth_locked is locked
    row = service._writer.fetchone("SELECT status FROM orders WHERE plan_id='plan'")
    assert row is not None and row[0] == expected.value


@pytest.mark.parametrize("bad", [math.nan, math.inf, -math.inf])
def test_nonfinite_reward_is_rejected_without_nonfinite_metrics(bad: float) -> None:
    from pt_platform.strategies.common import StrategyPolicy, check_stop_and_net_rr

    ok, stop_pct, rr = check_stop_and_net_rr(
        direction="LONG", entry_price=100.0, sl_price=98.0, tp_price=bad,
        is_maker=True, policy=StrategyPolicy(),
    )
    assert not ok
    assert math.isfinite(stop_pct) and math.isfinite(rr)


def test_both_rejects_contradictory_position_side() -> None:
    order = dict(
        symbol="X", id="owned", type="STOP_MARKET", side="sell", remaining=1,
        stopPrice=98, reduceOnly=True, info={"positionSide": "SHORT"},
    )
    coverage = inspect_coverage(
        [order], symbol="X", position_side="BOTH", close_side="sell",
        kind="STOP_MARKET", price=98, qty=1, known_ids={"owned"}, entry_ids=set(),
    )
    assert not coverage.valid
    assert coverage.foreign and not coverage.owned


def test_malformed_raw_protection_is_not_accepted() -> None:
    order = dict(
        symbol="X", id="owned", type="STOP_MARKET", side="sell", remaining=1,
        stopPrice=98, reduceOnly=True, info="invalid",
    )
    coverage = inspect_coverage(
        [order], symbol="X", position_side="BOTH", close_side="sell",
        kind="STOP_MARKET", price=98, qty=1, known_ids={"owned"}, entry_ids=set(),
    )
    assert not coverage.valid and coverage.foreign and not coverage.owned


@pytest.mark.parametrize(
    ("age", "allowed"),
    [(-1001, False), (-1000, True), (0, True), (120000, True), (120001, False)],
)
def test_balance_clock_skew_gate(service: ExecutorService, age: int, allowed: bool) -> None:
    service._gw.position_mode_synced = True
    service._oms.reconciled = True
    service._balance_updated_ms = 1_000_000 - age
    assert service._can_accept_new_entries(1_000_000) == (
        allowed, "OK" if allowed else "STALE_BALANCE"
    )


@pytest.mark.parametrize(
    ("condition", "reason"),
    [
        ("critical", "CRITICAL_TASK_FAILED"), ("auth", "AUTH_LOCKED"),
        ("mode", "POS_MODE_UNSYNCED"), ("fill", "FILL_HISTORY_GAP"),
        ("reconcile", "NOT_RECONCILED"), ("unset_balance", "STALE_BALANCE"),
    ],
)
def test_entry_gate_fails_closed(service: ExecutorService, condition: str, reason: str) -> None:
    service._gw.position_mode_synced = True
    service._oms.reconciled = True
    service._balance_updated_ms = 1_000_000
    if condition == "critical":
        service._critical_task_failed = True
    elif condition == "auth":
        service._oms.auth_locked = True
    elif condition == "mode":
        service._gw.position_mode_synced = False
    elif condition == "fill":
        service._oms.fill_gaps.add("BTC/USDT:USDT")
    elif condition == "reconcile":
        service._oms.reconciled = False
    else:
        service._balance_updated_ms = 0
    assert service._can_accept_new_entries(1_000_000) == (False, reason)


@pytest.mark.parametrize("bad_mark", [
    {"markPrice": None, "info": "bad"},
    {"markPrice": "bad", "timestamp": 1000000},
    {"markPrice": True, "timestamp": 1000000},
])
def test_gateway_invalid_mark_payload_fails_closed(
    service: ExecutorService, bad_mark: dict[str, Any],
) -> None:
    gw = service._gw
    gw._ex.fetch_ticker = AsyncMock(return_value={"bid": 101, "ask": 102, "timestamp": 1000000})
    gw._ex.fetch_mark_price = AsyncMock(return_value=bad_mark)
    bid, ask, mark, _, _ = asyncio.run(gw.fetch_quote("BTC/USDT:USDT"))
    assert (bid, ask, mark) == (0.0, 0.0, 0.0)


def test_gateway_never_borrows_bbo_timestamp_for_mark(service: ExecutorService) -> None:
    gw = service._gw
    gw._ex.fetch_ticker = AsyncMock(return_value={"bid": 101, "ask": 102, "timestamp": 1000000})
    gw._ex.fetch_mark_price = AsyncMock(return_value={"markPrice": 101.5, "info": {}})
    bid, ask, mark, ts, mark_ts = asyncio.run(gw.fetch_quote("BTC/USDT:USDT"))
    assert (bid, ask, mark, ts, mark_ts) == (101.0, 102.0, 101.5, 1000000, 0)
    assert not _risk(quote=BingXQuote(bid, ask, mark, ts, mark_ts)).approved


@pytest.mark.parametrize(
    ("raw_status", "expected_valid"),
    [
        (None, False),
        ("", False),
        ("   ", False),
        (False, False),
        ("closed", False),
        ("canceled", False),
        ("open", True),
        ("OPEN", True),
    ],
)
def test_protection_requires_explicit_open_status(
    raw_status: object, expected_valid: bool
) -> None:
    order: dict[str, Any] = {
        "symbol": "X",
        "id": "owned",
        "type": "STOP_MARKET",
        "side": "sell",
        "amount": 1,
        "remaining": 1,
        "stopPrice": 98,
        "reduceOnly": True,
        "info": {"workingType": "MARK_PRICE"},
    }
    if raw_status is not None:
        order["status"] = raw_status
    cov = inspect_coverage(
        [order],
        symbol="X",
        position_side="BOTH",
        close_side="sell",
        kind="STOP_MARKET",
        price=98,
        qty=1,
        known_ids={"owned"},
        entry_ids=set(),
    )
    assert cov.valid is expected_valid


def test_gateway_sl_formatting_stays_outward_without_ccxt_round(
    service: ExecutorService, monkeypatch: pytest.MonkeyPatch
) -> None:
    gw = service._gw
    sym = "BTC/USDT:USDT"
    gw._ex.markets = {
        sym: {
            "symbol": sym,
            "active": True,
            "swap": True,
            "linear": True,
            "quote": "USDT",
            "precision": {"price": 0.01, "amount": 0.001},
            "limits": {"amount": {"min": 0.001}, "cost": {"min": 5.0}},
        }
    }
    seen_p2p: list[float] = []

    def fake_p2p(_symbol: str, value: float) -> str:
        seen_p2p.append(value)
        return str(round(value, 2))

    monkeypatch.setattr(gw._ex, "price_to_precision", fake_p2p)
    monkeypatch.setattr(gw._ex, "amount_to_precision", lambda _s, a: str(round(a, 3)))
    created = AsyncMock(return_value={"id": "e1", "status": "open"})
    monkeypatch.setattr(gw._ex, "create_order", created)

    asyncio.run(
        gw.create_entry_order(
            symbol=sym,
            side="buy",
            order_type="limit",
            amount=1.0,
            price=100.0,
            sl_price=99.006,
            tp_price=106.0,
            client_order_id="pt_long",
            post_only=True,
        )
    )
    assert created.call_args.args[5]["stopLoss"]["triggerPrice"] == 99.0
    assert 99.006 not in seen_p2p

    asyncio.run(
        gw.create_entry_order(
            symbol=sym,
            side="sell",
            order_type="limit",
            amount=1.0,
            price=100.0,
            sl_price=100.994,
            tp_price=94.0,
            client_order_id="pt_short",
            post_only=True,
        )
    )
    assert created.call_args.args[5]["stopLoss"]["triggerPrice"] == 101.0
    assert 100.994 not in seen_p2p

    seen_p2p.clear()
    asyncio.run(
        gw.place_protection_order(
            symbol=sym,
            close_side="sell",
            kind="STOP_MARKET",
            amount=1.0,
            trigger_price=99.006,
            client_order_id="pt_sl_l",
        )
    )
    assert created.call_args.args[5]["stopLossPrice"] == 99.0
    assert seen_p2p == []

    asyncio.run(
        gw.place_protection_order(
            symbol=sym,
            close_side="buy",
            kind="STOP_MARKET",
            amount=1.0,
            trigger_price=100.994,
            client_order_id="pt_sl_s",
        )
    )
    assert created.call_args.args[5]["stopLossPrice"] == 101.0
    assert seen_p2p == []

    asyncio.run(
        gw.place_protection_order(
            symbol=sym,
            close_side="sell",
            kind="TAKE_PROFIT_MARKET",
            amount=1.0,
            trigger_price=105.996,
            client_order_id="pt_tp_l",
        )
    )
    assert created.call_args.args[5]["takeProfitPrice"] == 106.0
    assert seen_p2p == [105.996]


def test_long_volume_min_stop_basis_and_single_order_exposure_guards() -> None:
    # 1. LONG volume floor (5M default) + stale LONG snapshot
    assert _risk(live_volume_24h_usdt=4_999_999.0).reason == "LONG_LOW_VOLUME"
    assert _risk(live_volume_24h_usdt=5_000_000.0).approved
    assert _risk(live_ticker_ts_ms=1_000_000 - 600_001).reason == "STALE_MARKET_DATA"

    # 2. min_stop_pct (0.5%) vs STOP_BELOW_FEE_FLOOR (0.18%)
    assert _risk(plan=replace(_plan(), sl_price=99.9)).reason == "STOP_BELOW_FEE_FLOOR"
    assert _risk(plan=replace(_plan(), sl_price=99.6)).reason == "STOP_TOO_TIGHT"
    assert _risk(plan=replace(_plan(), sl_price=99.5)).approved

    # 3. Cross-exchange basis guard
    wide_q = BingXQuote(101.0, 102.0, 101.6, 1000000, 1000000)
    ok_q = BingXQuote(101.0, 102.0, 101.4, 1000000, 1000000)
    assert _risk(binance_mark=100.0, quote=wide_q).reason == "BINANCE_BINGX_BASIS_TOO_WIDE"
    assert _risk(binance_mark=100.0, quote=ok_q).approved
    assert _risk(binance_mark=None).approved
    assert _risk(binance_mark=0.0).approved

    # 4. Single order exceeding max_exposure_usdt vs cumulative open exposure
    big_plan = replace(_plan("4h"), sl_price=99.5, tp_price=105.0)
    assert (
        _risk(
            plan=big_plan,
            free_balance_usdt=10_000.0,
            cfg=ExecutionConfig(kill_switch=False, risk_usdt=25.0, max_exposure_usdt=1500.0),
            open_exposure_usdt=0.0,
        ).reason
        == "SINGLE_ORDER_EXCEEDS_MAX_EXPOSURE"
    )
    assert (
        _risk(
            plan=big_plan,
            free_balance_usdt=10_000.0,
            cfg=ExecutionConfig(kill_switch=False, risk_usdt=25.0, max_exposure_usdt=5000.0),
            open_exposure_usdt=2000.0,
        ).reason
        == "MAX_EXPOSURE_EXCEEDED"
    )


def test_margin_liquidation_slippage_portfolio_caps_and_delisting_guards(tmp_path: Path) -> None:
    from pt_platform.execution.oms import OrderManagementSystem
    from pt_platform.storage.db import DBWriter
    from pt_platform.storage.execution_store import (
        ensure_execution_schema,
        record_closed_trade_conn,
    )
    from tests.test_wave4_oms_hardening import _StubGateway

    big_plan = replace(_plan("4h"), entry_price=100.0, sl_price=99.5, tp_price=105.0)
    # 1. Calibrated defaults (max_exposure_usdt=25_000, leverage=5, min_stop_pct=0.005):
    # 5 simultaneous $25-risk trades fit cleanly under max_exposure_usdt when free margin allows.
    five_ok = _risk(
        plan=big_plan,
        free_balance_usdt=10_000.0,
        open_positions_count=4,
        open_exposure_usdt=16_000.0,
        cfg=ExecutionConfig(
            kill_switch=False, risk_usdt=25.0, risk_pct=0.01, max_concurrent_risk_pct=0.20,
        ),
    )
    assert five_ok.approved

    # 2. Margin guard: notional / leverage <= free_balance_usdt
    no_margin = _risk(
        plan=big_plan,
        free_balance_usdt=500.0,
        cfg=ExecutionConfig(
            kill_switch=False, risk_usdt=25.0, risk_pct=0.02, leverage=1,
            max_concurrent_risk_pct=0.20,
        ),
    )
    assert not no_margin.approved and no_margin.reason == "INSUFFICIENT_FREE_MARGIN"

    # 3. Liquidation guard: stop_pct < (1 / leverage) - mmr - safety_margin
    wide_plan = replace(_plan("4h"), entry_price=100.0, sl_price=92.0, tp_price=140.0)
    liq_reject = _risk(
        plan=wide_plan,
        free_balance_usdt=10_000.0,
        cfg=ExecutionConfig(kill_switch=False, leverage=10, risk_pct=0.01),
    )
    assert not liq_reject.approved and liq_reject.reason == "STOP_NEAR_LIQUIDATION"
    liq_ok = _risk(
        plan=wide_plan,
        free_balance_usdt=10_000.0,
        cfg=ExecutionConfig(kill_switch=False, leverage=5, risk_pct=0.01),
    )
    assert liq_ok.approved

    # 4. stop_slippage_bps reduces sized amount proportionally
    no_slip = _risk(
        plan=big_plan,
        free_balance_usdt=10_000.0,
        cfg=ExecutionConfig(
            kill_switch=False, risk_usdt=25.0, risk_pct=0.01, stop_slippage_bps=0.0
        ),
    )
    with_slip = _risk(
        plan=big_plan,
        free_balance_usdt=10_000.0,
        cfg=ExecutionConfig(
            kill_switch=False, risk_usdt=25.0, risk_pct=0.01, stop_slippage_bps=15.0
        ),
    )
    assert no_slip.approved and with_slip.approved
    assert with_slip.amount < no_slip.amount

    # 5. Concurrent risk cap & weekly loss cap
    conc_reject = _risk(
        plan=big_plan,
        free_balance_usdt=1_000.0,
        open_risk_usdt=16.0,
        cfg=ExecutionConfig(
            kill_switch=False, risk_usdt=25.0, risk_pct=0.01, max_concurrent_risk_pct=0.02
        ),
    )
    assert not conc_reject.approved and conc_reject.reason == "MAX_CONCURRENT_RISK_EXCEEDED"

    weekly_reject = _risk(
        plan=big_plan,
        free_balance_usdt=1_000.0,
        weekly_realized_loss_usdt=50.0,
        cfg=ExecutionConfig(
            kill_switch=False, risk_usdt=5.0, risk_pct=0.01, max_weekly_loss_pct=0.05
        ),
    )
    assert not weekly_reject.approved and weekly_reject.reason == "MAX_WEEKLY_LOSS_REACHED"

    # 6. Delisting / monitoring guard + OMS open non-BE risk / weekly loss DB aggregation
    delist_reject = _risk(plan=big_plan, is_monitoring_or_delisting=True)
    assert not delist_reject.approved and delist_reject.reason == "MARKET_DELISTING_OR_MONITORING"

    gw = BingXGateway(ExecutionConfig())
    gw._ex.markets = {
        "DEL/USDT:USDT": {
            "symbol": "DEL/USDT:USDT", "active": True, "info": {"status": "SETTLING"}
        },
        "OK/USDT:USDT": {
            "symbol": "OK/USDT:USDT", "active": True, "info": {"status": "TRADING"}
        },
    }
    assert gw.is_market_delisting_or_monitoring("DEL/USDT:USDT") is True
    assert gw.is_market_delisting_or_monitoring("OK/USDT:USDT") is False
    asyncio.run(gw.close())

    # OMS compute_portfolio_risk ignores BE position and counts non-BE + weekly loss
    now_ms = 1_700_000_000_000
    with DBWriter(tmp_path / "exec_risk.db") as writer:
        ensure_execution_schema(writer)
        oms = OrderManagementSystem(writer=writer, gateway=_StubGateway())
        with writer.transaction() as conn:
            # BE LONG position (sl >= entry) -> 0.0 concurrent risk
            conn.execute(
                """INSERT INTO positions (account_id, mode, symbol, position_side, side, amount,
                   entry_price, sl_price, updated_at_ms)
                   VALUES (?, ?, 'BTC/USDT:USDT', 'BOTH', 'LONG', 2.0, 100.0, 100.2, ?)""",
                (oms.account_id, oms.mode, now_ms),
            )
            # Non-BE SHORT position (sl > entry): 1.0 * (105 - 100) = 5.0 risk
            conn.execute(
                """INSERT INTO positions (account_id, mode, symbol, position_side, side, amount,
                   entry_price, sl_price, updated_at_ms)
                   VALUES (?, ?, 'SOL/USDT:USDT', 'BOTH', 'SHORT', 1.0, 100.0, 105.0, ?)""",
                (oms.account_id, oms.mode, now_ms),
            )
            # Without a position SL, only a verified protective order can reduce risk.
            conn.execute(
                """INSERT INTO positions (account_id, mode, symbol, position_side, side, amount,
                   entry_price, sl_price, updated_at_ms)
                   VALUES (?, ?, 'XRP/USDT:USDT', 'BOTH', 'LONG', 10.0, 1.0, NULL, ?)""",
                (oms.account_id, oms.mode, now_ms),
            )
            conn.execute(
                """INSERT INTO orders (
                    client_order_id, account_id, mode, exchange_order_id, plan_id,
                    symbol, position_side, side, order_type, owner, role, reduce_only,
                    status, price, amount, filled, sl_price, tp_price,
                    created_at_ms, updated_at_ms
                ) VALUES (
                    'pt_xrp_e1', ?, ?, 'ex_xrp_e1', 'plan_xrp_1',
                    'XRP/USDT:USDT', 'BOTH', 'BUY', 'LIMIT', 'BOT', 'ENTRY', 0,
                    'FILLED', 1.0, 10.0, 10.0, 0.9, 1.3, ?, ?
                )""",
                (oms.account_id, oms.mode, now_ms, now_ms),
            )
            conn.execute(
                """INSERT INTO fills (
                    fill_id, account_id, mode, client_order_id, exchange_order_id,
                    symbol, position_side, side, price, amount, fee, fee_currency, ts_ms
                ) VALUES (
                    'f_xrp_1', ?, ?, 'pt_xrp_e1', 'ex_xrp_e1',
                    'XRP/USDT:USDT', 'BOTH', 'BUY', 1.0, 10.0, 0.0, 'USDT', ?
                )""",
                (oms.account_id, oms.mode, now_ms),
            )
            # Realized weekly net loss of -12.5 USDT
            record_closed_trade_conn(
                conn,
                trade_id="t_w1",
                plan_id=None,
                symbol="ETH/USDT:USDT",
                side="LONG",
                entry_price=100.0,
                exit_price=87.5,
                amount=1.0,
                fee_total=0.0,
                opened_at_ms=now_ms - 86_400_000,
                closed_at_ms=now_ms - 3_600_000,
                account_id=oms.account_id,
                mode=oms.mode,
            )
        # F10: filled ENTRY order with NULL positions.sl_price and no WORKING/SUBMITTED SL
        # counts conservatively as full notional (10.0), so 5.0 + 10.0 = 15.0.
        open_risk, weekly_loss = oms.compute_portfolio_risk(now_ms=now_ms)
        assert open_risk == pytest.approx(15.0)
        assert weekly_loss == pytest.approx(12.5)
        with writer.transaction() as conn:
            conn.execute(
                """INSERT INTO orders (
                    client_order_id, account_id, mode, plan_id, symbol, position_side, side,
                    order_type, owner, role, reduce_only, status, price, amount, filled,
                    created_at_ms, updated_at_ms
                ) VALUES (
                    'pt_xrp_sl1', ?, ?, 'plan_xrp_1', 'XRP/USDT:USDT', 'BOTH', 'SELL',
                    'STOP_MARKET', 'BOT', 'SL', 1, 'WORKING', 0.9, 10.0, 0.0, ?, ?
                )""",
                (oms.account_id, oms.mode, now_ms, now_ms),
            )
        open_risk, weekly_loss = oms.compute_portfolio_risk(now_ms=now_ms)
        assert open_risk == pytest.approx(6.0)
        assert weekly_loss == pytest.approx(12.5)
        writer.execute(
            "UPDATE orders SET price=1.01 WHERE client_order_id='pt_xrp_sl1'"
        )
        open_risk_be, _ = oms.compute_portfolio_risk(now_ms=now_ms)
        assert open_risk_be == pytest.approx(5.0)


def test_gateway_ensure_leverage_idempotent_and_rejects_errors() -> None:
    gw = BingXGateway(ExecutionConfig(hedged=False))
    gw._ex.set_leverage = AsyncMock(return_value={})
    asyncio.run(gw.ensure_leverage("BTC/USDT:USDT", 5))
    asyncio.run(gw.ensure_leverage("BTC/USDT:USDT", 5))
    gw._ex.set_leverage.assert_awaited_once_with(5, "BTC/USDT:USDT", {"side": "BOTH"})
    asyncio.run(gw.close())

    gw_hedged = BingXGateway(ExecutionConfig(hedged=True))
    gw_hedged._ex.set_leverage = AsyncMock(return_value={})
    asyncio.run(gw_hedged.ensure_leverage("ETH/USDT:USDT", 5))
    assert gw_hedged._ex.set_leverage.await_count == 2
    asyncio.run(gw_hedged.close())

    gw_live = BingXGateway(ExecutionConfig())
    gw_live._ex.set_leverage = AsyncMock(side_effect=ccxt.BadRequest("live reject"))
    with pytest.raises(ccxt.BadRequest):
        asyncio.run(gw_live.ensure_leverage("SOL/USDT:USDT", 5))
    asyncio.run(gw_live.close())


def test_protection_partial_remaining_and_working_type_mark_price() -> None:
    # Partial SL without remaining (origQty=1.0, filled=0.4 -> remaining 0.6 != 1.0)
    partial_no_rem = {
        "symbol": "X",
        "id": "owned",
        "type": "STOP_MARKET",
        "side": "sell",
        "status": "open",
        "amount": 1.0,
        "filled": 0.4,
        "stopPrice": 98.0,
        "reduceOnly": True,
        "info": {"workingType": "MARK_PRICE"},
    }
    assert not inspect_coverage(
        [partial_no_rem],
        symbol="X",
        position_side="BOTH",
        close_side="sell",
        kind="STOP_MARKET",
        price=98.0,
        qty=1.0,
        known_ids={"owned"},
        entry_ids=set(),
    ).valid

    # Missing both remaining and filled must fail closed (never assume full origQty)
    unknown_filled = {
        "symbol": "X",
        "id": "owned",
        "type": "STOP_MARKET",
        "side": "sell",
        "status": "open",
        "amount": 1.0,
        "stopPrice": 98.0,
        "reduceOnly": True,
        "info": {"workingType": "MARK_PRICE"},
    }
    assert not inspect_coverage(
        [unknown_filled],
        symbol="X",
        position_side="BOTH",
        close_side="sell",
        kind="STOP_MARKET",
        price=98.0,
        qty=1.0,
        known_ids={"owned"},
        entry_ids=set(),
    ).valid

    # LAST_PRICE must never be accepted when MARK_PRICE is required
    last_price_sl = {
        "symbol": "X",
        "id": "owned",
        "type": "STOP_MARKET",
        "side": "sell",
        "status": "open",
        "amount": 1.0,
        "remaining": 1.0,
        "stopPrice": 98.0,
        "reduceOnly": True,
        "info": {"workingType": "LAST_PRICE"},
    }
    assert not inspect_coverage(
        [last_price_sl],
        symbol="X",
        position_side="BOTH",
        close_side="sell",
        kind="STOP_MARKET",
        price=98.0,
        qty=1.0,
        known_ids={"owned"},
        entry_ids=set(),
    ).valid


def test_single_order_exceeds_max_exposure_even_with_existing_open_exposure() -> None:
    big_plan = replace(_plan("4h"), sl_price=99.5, tp_price=105.0)
    ev = _risk(
        plan=big_plan,
        free_balance_usdt=10_000.0,
        cfg=ExecutionConfig(kill_switch=False, risk_usdt=25.0, max_exposure_usdt=1500.0),
        open_exposure_usdt=500.0,
    )
    assert not ev.approved and ev.reason == "SINGLE_ORDER_EXCEEDS_MAX_EXPOSURE"


def test_execute_plan_blocks_entry_when_live_set_leverage_fails(
    service: ExecutorService, monkeypatch: pytest.MonkeyPatch
) -> None:
    svc = service
    svc._gw._ex.set_leverage = AsyncMock(side_effect=ccxt.BadRequest("leverage failed"))
    create = AsyncMock()
    monkeypatch.setattr(svc._gw, "create_entry_order", create)
    status = asyncio.run(
        svc._oms.execute_plan(
            plan=_plan(), recheck_before_send=AsyncMock(return_value=(1.0, "OK"))
        )
    )
    assert status == OrderStatus.REJECTED
    create.assert_not_awaited()


def test_account_fingerprint_matches_sha256_and_never_leaks_raw_key() -> None:
    import hashlib

    from pt_platform.execution.bingx_gateway import account_fingerprint

    secret_key = "bingx_super_secret_api_key_987654321"
    expected_digest = hashlib.sha256(secret_key.encode()).hexdigest()[:20]
    fp_live_1 = account_fingerprint("LIVE", secret_key)
    fp_live_2 = account_fingerprint("LIVE", secret_key)
    fp_other = account_fingerprint("LIVE", "different_key")

    assert fp_live_1 == f"bingx_live_{expected_digest}"
    assert fp_live_1 == fp_live_2
    assert fp_other != fp_live_1
    assert secret_key not in fp_live_1
    assert "987654321" not in fp_live_1
    gw = BingXGateway(ExecutionConfig(api_key=secret_key))
    assert gw.account_id == fp_live_1


def test_recovery_be_on_retest_atom_15m_short_counterexample(
    service: ExecutorService, monkeypatch: pytest.MonkeyPatch
) -> None:
    from pt_platform.core.types import TF_MS, Candle
    from pt_platform.storage.market_store import write_candles
    from pt_platform.storage.schemas import MARKET_SCHEMA_SQL

    svc = service
    sym = "ATOM/USDT:USDT"
    tf_ms = TF_MS["15m"]
    t0 = 1_700_000_000_000 // tf_ms * tf_ms
    with DBWriter(svc._cfg.dbs.market_db) as mdb:
        mdb.init_schema(MARKET_SCHEMA_SQL)
        with mdb.transaction() as conn:
            conn.execute(
                """INSERT INTO instruments (
                    symbol, exchange_id, base, quote, tick_size, step_size, min_qty,
                    min_notional, price_precision, amount_precision, tradable_on_bingx,
                    tradable_on_bingx_live, bingx_checked_ms, is_active, updated_at_ms
                ) VALUES (
                    ?, 'ATOMUSDT', 'ATOM', 'USDT', 0.001, 0.1, 1.0,
                    5.0, 3, 1, 1, 1, 1000, 1, 1000
                )""",
                (sym,),
            )
            conn.execute(
                """INSERT INTO trade_plans VALUES
                ('atom-15m-short', ?, '15m', 'profile_strategy', ?, 'SHORT', 'POST_ONLY',
                 4.50, 4.65, 4.10, ?, ?, 1.0, 'trap',
                 '{"zone_bottom":4.46,"zone_top":4.52,"zone_val":4.48,"zone_vah":4.51,
                   "zone_id":"atom-zone"}')""",
                (sym, t0, t0 + tf_ms - 1, t0 + 4 * tf_ms),
            )
        # Fill bar [t0, t0+tf_ms) without hitting SL (F15 continuity), then bar straddling VAH.
        write_candles(
            mdb,
            [
                Candle(
                    sym, "15m", t0, t0 + tf_ms - 1,
                    4.50, 4.55, 4.49, 4.51, 100.0, 450.0, 220.0, True,
                ),
                Candle(
                    sym, "15m", t0 + tf_ms, t0 + 2 * tf_ms - 1,
                    4.50, 4.58, 4.49, 4.56, 100.0, 456.0, 220.0, True,
                ),
            ],
        )

    assert hasattr(svc._oms, "process_recovery_be")
    assert hasattr(svc, "_recovery_be_plan_ids")
    # Seed open BOT SHORT position + entry fill + existing SL=4.65 and distant TP=4.10
    with svc._writer.transaction() as conn:
        conn.execute(
            """INSERT INTO orders (
                client_order_id, account_id, mode, exchange_order_id, plan_id, symbol,
                side, order_type, owner, role, reduce_only, position_side, status,
                price, amount, filled, avg_price, sl_price, tp_price, protection_pending,
                created_at_ms, updated_at_ms
            ) VALUES (
                'pt_atom_entry', ?, ?, 'ex_atom_e1', 'atom-15m-short', ?,
                'SELL', 'LIMIT', 'BOT', 'ENTRY', 0, 'BOTH', 'FILLED',
                4.50, 10.0, 10.0, 4.50, 4.65, 4.10, 0, ?, ?
            )""",
            (svc._oms.account_id, svc._oms.mode, sym, t0 + 1000, t0 + 1000),
        )
        conn.execute(
            """INSERT INTO orders (
                client_order_id, account_id, mode, exchange_order_id, plan_id, symbol,
                side, order_type, owner, role, reduce_only, position_side, status,
                price, amount, filled, created_at_ms, updated_at_ms
            ) VALUES (
                'pt_atom_sl', ?, ?, 'ex_atom_sl1', 'atom-15m-short', ?,
                'BUY', 'STOP_MARKET', 'BOT', 'SL', 1, 'BOTH', 'WORKING',
                4.65, 10.0, 0.0, ?, ?
            ), (
                'pt_atom_tp', ?, ?, 'ex_atom_tp1', 'atom-15m-short', ?,
                'BUY', 'TAKE_PROFIT_MARKET', 'BOT', 'TP', 1, 'BOTH', 'WORKING',
                4.10, 10.0, 0.0, ?, ?
            )""",
            (
                svc._oms.account_id, svc._oms.mode, sym, t0 + 2000, t0 + 2000,
                svc._oms.account_id, svc._oms.mode, sym, t0 + 2000, t0 + 2000,
            ),
        )
        conn.execute(
            """INSERT INTO fills (
                fill_id, account_id, mode, client_order_id, exchange_order_id,
                symbol, position_side, side, price, amount, fee, fee_currency, ts_ms
            ) VALUES (
                'fill_atom_1', ?, ?, 'pt_atom_entry', 'ex_atom_e1',
                ?, 'BOTH', 'SELL', 4.50, 10.0, 0.0, 'USDT', ?
            )""",
            (svc._oms.account_id, svc._oms.mode, sym, t0 + 1500),
        )
        conn.execute(
            """INSERT INTO positions (
                account_id, mode, symbol, position_side, side, amount, entry_price,
                mark_price, unrealized_pnl, leverage, sl_price, tp_price, origin,
                opened_at_ms, event_ts_ms, updated_at_ms
            ) VALUES (
                ?, ?, ?, 'BOTH', 'SHORT', 10.0, 4.50, 4.55, -0.5, 5.0,
                4.65, 4.10, 'BOT', ?, ?, ?
            )""",
            (svc._oms.account_id, svc._oms.mode, sym, t0 + 1500, t0 + tf_ms, t0 + tf_ms),
        )

    assert not svc._recovery_be_plan_ids()  # The first bar straddles VAH.
    with DBWriter(svc._cfg.dbs.market_db) as mdb:
        def held(i: int, high: float = 4.56) -> Candle:
            return Candle(
                sym, "15m", t0 + i * tf_ms, t0 + (i + 1) * tf_ms - 1,
                4.515, high, 4.50, 4.54, 100.0, 456.0, 220.0, True,
            )

        write_candles(mdb, [held(2)])
        assert not svc._recovery_be_plan_ids()
        write_candles(mdb, [held(3, 4.65)])
        assert not svc._recovery_be_plan_ids()
        mdb.execute("UPDATE candles SET high=4.56 WHERE open_ts=?", (t0 + 3 * tf_ms,))
        svc._writer.execute("UPDATE fills SET ts_ms=?", (t0 + 2 * tf_ms + 1,))
        assert not svc._recovery_be_plan_ids()  # First body predated actual fill.
        svc._writer.execute("UPDATE fills SET ts_ms=?", (t0 + 1500,))
    broken = svc._recovery_be_plan_ids()
    assert broken == frozenset({"atom-15m-short"})

    svc._gw._ex.markets = {
        sym: {
            "symbol": sym,
            "active": True,
            "swap": True,
            "linear": True,
            "quote": "USDT",
            "precision": {"price": 0.001, "amount": 0.1},
            "limits": {"amount": {"min": 0.1}, "cost": {"min": 5.0}},
        }
    }
    monkeypatch.setattr(svc._gw._ex, "price_to_precision", lambda _s, p: str(round(float(p), 3)))
    monkeypatch.setattr(svc._gw._ex, "amount_to_precision", lambda _s, a: str(round(float(a), 1)))
    monkeypatch.setattr(svc._oms, "sync_recent_fills", AsyncMock())

    open_orders = [
        {
            "symbol": sym,
            "id": "ex_atom_sl1",
            "type": "STOP_MARKET",
            "side": "buy",
            "status": "open",
            "amount": 10.0,
            "remaining": 10.0,
            "stopPrice": 4.65,
            "reduceOnly": True,
            "info": {"workingType": "MARK_PRICE", "positionSide": "BOTH"},
        },
        {
            "symbol": sym,
            "id": "ex_atom_tp1",
            "type": "TAKE_PROFIT_MARKET",
            "side": "buy",
            "status": "open",
            "amount": 10.0,
            "remaining": 10.0,
            "stopPrice": 4.10,
            "reduceOnly": True,
            "info": {"workingType": "MARK_PRICE", "positionSide": "BOTH"},
        },
    ]
    current_mark = {"v": 4.55}

    async def fake_positions(_syms=None):
        return [
            {
                "symbol": sym,
                "side": "short",
                "contracts": 10.0,
                "entryPrice": 4.50,
                "markPrice": current_mark["v"],
                "info": {"positionSide": "BOTH"},
            }
        ]

    async def fake_cancel(oid, _sym):
        open_orders[:] = [o for o in open_orders if o["id"] != oid]
        return {"id": oid, "status": "canceled"}

    placed: list[tuple[str, float]] = []

    async def fake_place(*, symbol, close_side, kind, amount, trigger_price, client_order_id):
        oid = f"ex_{kind}_{len(placed) + 1}"
        placed.append((kind, float(trigger_price)))
        open_orders.append(
            {
                "symbol": symbol,
                "id": oid,
                "type": kind,
                "side": close_side,
                "status": "open",
                "amount": amount,
                "remaining": amount,
                "stopPrice": float(trigger_price),
                "reduceOnly": True,
                "info": {"workingType": "MARK_PRICE", "positionSide": "BOTH"},
            }
        )
        return {"id": oid, "status": "open", "stopPrice": float(trigger_price)}

    svc._gw._ex.fetch_positions = AsyncMock(side_effect=fake_positions)
    svc._gw._ex.fetch_open_orders = AsyncMock(side_effect=lambda _s=None: list(open_orders))
    monkeypatch.setattr(svc._gw, "cancel_order", AsyncMock(side_effect=fake_cancel))
    monkeypatch.setattr(svc._gw, "place_protection_order", AsyncMock(side_effect=fake_place))

    # Case A: Underwater (mark=4.55 > entry=4.50) after break -> arm BE TP (~4.496), keep SL=4.65
    acted = asyncio.run(svc._oms.process_recovery_be(broken))
    assert acted == 1
    assert any(k == "TAKE_PROFIT_MARKET" and 4.49 <= p <= 4.50 for k, p in placed)
    assert all(k != "STOP_MARKET" for k, _ in placed)  # SL=4.65 untouched!
    assert any(o["type"] == "STOP_MARKET" and o["stopPrice"] == 4.65 for o in open_orders)
    row = svc._writer.fetchone(
        "SELECT recovery_be_sent, tp_price, sl_price FROM orders "
        "WHERE client_order_id='pt_atom_entry'"
    )
    assert row is not None and row["recovery_be_sent"] == 1
    assert 4.49 <= row["tp_price"] <= 4.50 and row["sl_price"] == 4.65
    ev = svc._writer.fetchone(
        "SELECT event_type FROM oms_events WHERE event_type='RECOVERY_BE_ON_RETEST'"
    )
    assert ev is not None

    # Idempotent while still underwater
    assert asyncio.run(svc._oms.process_recovery_be(broken)) == 0

    # Case B: Retrace continues favorably past BE (mark=4.48 < be_price) -> promote SL to BE!
    current_mark["v"] = 4.48
    acted2 = asyncio.run(svc._oms.process_recovery_be(broken))
    assert acted2 == 1
    assert any(k == "STOP_MARKET" and 4.49 <= p <= 4.50 for k, p in placed)
    row2 = svc._writer.fetchone(
        "SELECT recovery_be_sent, sl_price, tp_price FROM orders "
        "WHERE client_order_id='pt_atom_entry'"
    )
    assert row2 is not None and row2["recovery_be_sent"] == 2
    assert 4.49 <= row2["sl_price"] <= 4.50 and row2["tp_price"] < 4.48
