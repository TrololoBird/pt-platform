"""Executor safety boundaries with local SQLite and isolated CCXT responses."""

import asyncio
import math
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
    DBWriter(paths.market_db).close()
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
    gateway = BingXGateway(ExecutionConfig(vst_sandbox=False))
    try:
        assert gateway.free_balance({"USDT": {"free": invalid}, "VST": {"free": 42}}) is None
        assert gateway.free_balance({"free": {"VST": 42, "USDT": invalid}}) is None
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
    async def reconcile() -> bool:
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


def test_gateway_ensure_leverage_idempotent_and_rejects_errors() -> None:
    gw = BingXGateway(ExecutionConfig(vst_sandbox=True, hedged=False))
    gw._ex.set_leverage = AsyncMock(return_value={})
    asyncio.run(gw.ensure_leverage("BTC/USDT:USDT", 5))
    asyncio.run(gw.ensure_leverage("BTC/USDT:USDT", 5))
    gw._ex.set_leverage.assert_awaited_once_with(5, "BTC/USDT:USDT", {"side": "BOTH"})
    asyncio.run(gw.close())

    gw_hedged = BingXGateway(ExecutionConfig(vst_sandbox=True, hedged=True))
    gw_hedged._ex.set_leverage = AsyncMock(return_value={})
    asyncio.run(gw_hedged.ensure_leverage("ETH/USDT:USDT", 5))
    assert gw_hedged._ex.set_leverage.await_count == 2
    asyncio.run(gw_hedged.close())

    gw_err = BingXGateway(ExecutionConfig(vst_sandbox=True))
    gw_err._ex.set_leverage = AsyncMock(side_effect=ccxt.BadRequest("sandbox unsupported"))
    with pytest.raises(ccxt.BadRequest):
        asyncio.run(gw_err.ensure_leverage("SOL/USDT:USDT", 5))
    asyncio.run(gw_err.close())

    gw_live = BingXGateway(ExecutionConfig(vst_sandbox=False))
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


def test_execute_plan_blocks_entry_when_vst_set_leverage_fails(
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


def test_account_fingerprint_matches_legacy_sha256_and_never_leaks_raw_key() -> None:
    import hashlib

    from pt_platform.execution.bingx_gateway import account_fingerprint

    secret_key = "bingx_super_secret_api_key_987654321"
    expected_digest = hashlib.sha256(secret_key.encode()).hexdigest()[:20]
    fp_vst_1 = account_fingerprint("VST", secret_key)
    fp_vst_2 = account_fingerprint("VST", secret_key)
    fp_live = account_fingerprint("LIVE", secret_key)
    fp_other = account_fingerprint("VST", "different_key")

    assert fp_vst_1 == f"bingx_vst_{expected_digest}"
    assert fp_vst_1 == fp_vst_2
    assert fp_live == f"bingx_live_{expected_digest}"
    assert fp_other != fp_vst_1
    assert secret_key not in fp_vst_1
    assert "987654321" not in fp_vst_1
    gw = BingXGateway(ExecutionConfig(api_key=secret_key, vst_sandbox=True))
    assert gw.account_id == fp_vst_1
