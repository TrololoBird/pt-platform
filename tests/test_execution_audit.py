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
    svc = ExecutorService(PlatformConfig(tmp_path, paths))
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
        min_qty=0.01,
        min_notional=5.0,
        open_exposure_usdt=0.0,
        open_positions_count=0,
        has_symbol_position=False,
        free_balance_usdt=1000.0,
        tradable_on_bingx=True,
        cfg=ExecutionConfig(),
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
        plan=plan, quote=BingXQuote(98, 99, 99, 1000000, 1000000), live_volume_24h_usdt=25_000_000.0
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
        ExecutionConfig(),
        gw,
        service._oms,
        live_volume_24h_usdt=None,
        live_ticker_ts_ms=None,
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
    assert not service._ws_orders_ok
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
