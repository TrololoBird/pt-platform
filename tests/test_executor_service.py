"""Executor service contracts on isolated SQLite databases and in-memory OMS boundary stubs."""

from __future__ import annotations

import asyncio
import math
import sqlite3
import time
from collections.abc import Iterator
from dataclasses import astuple, replace
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, Mock

import ccxt
import pytest

from pt_platform.config import DatabasePaths, ExecutionConfig, PlatformConfig
from pt_platform.core.types import TradePlan
from pt_platform.execution.oms import make_client_order_id
from pt_platform.execution.service import ExecutorService
from pt_platform.storage.db import DBWriter, ReadOnlyPool
from pt_platform.storage.schemas import MARKET_SCHEMA_SQL, migrate_market_schema
from tests.test_profile_execution import _plan, _reserve


def _mock(method: object) -> AsyncMock:
    assert isinstance(method, AsyncMock)
    return method


def _now() -> int:
    return int(time.time() * 1000)


@pytest.fixture
def service(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[ExecutorService]:
    paths = DatabasePaths(
        tmp_path / "market.db", tmp_path / "execution.db", tmp_path / "delivery.db"
    )
    with DBWriter(paths.market_db) as market:
        market.init_schema(MARKET_SCHEMA_SQL, migrate_fn=migrate_market_schema)
    svc = ExecutorService(PlatformConfig(tmp_path, paths))
    svc._gw.position_mode_synced = True
    svc._oms.reconciled = True
    svc._free_balance_usdt = 1000
    svc._balance_updated_ms = _now()
    monkeypatch.setattr(svc._gw, "has_market", Mock(return_value=True))
    monkeypatch.setattr(svc._gw, "format_price", lambda _symbol, price: price)
    monkeypatch.setattr(
        svc._gw, "format_amount", lambda _symbol, amount: math.floor(amount * 1000) / 1000
    )
    monkeypatch.setattr(svc._gw, "market_rules", Mock(return_value=(0.001, 0.001, 0.001, 5.0)))

    async def quote(_symbol: str) -> tuple[float, float, float, int, int]:
        now = _now()
        return 101.0, 102.0, 101.5, now, now

    async def entry(**kw: Any) -> dict[str, Any]:
        return {
            "id": "exchange-entry",
            "status": "open",
            "type": "limit",
            "side": kw["side"],
            "amount": kw["amount"],
            "filled": 0.0,
            "price": kw["price"],
        }

    monkeypatch.setattr(svc._gw, "fetch_quote", AsyncMock(side_effect=quote))
    monkeypatch.setattr(svc._gw, "create_entry_order", AsyncMock(side_effect=entry))
    try:
        yield svc
    finally:
        asyncio.run(svc._gw.close())
        svc._market_pool.close()
        svc._writer.close()


def _publish(svc: ExecutorService, plan: TradePlan, *, outcome: str = "PENDING") -> sqlite3.Row:
    with DBWriter(svc._cfg.dbs.market_db) as market:
        market.execute(
            "INSERT INTO trade_plans VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            astuple(plan),
        )
        market.execute(
            """INSERT INTO signal_outcomes
               (plan_id,symbol,tf,direction,strategy,structure_type,tradable_on_bingx_vst,
                entry_price,sl_price,tp_price,created_at_ms,expires_at_ms,status,updated_at_ms)
               VALUES (?,?,?,?,?,'PURE_BASE',1,?,?,?,?,?,?,?)""",
            (
                plan.plan_id,
                plan.symbol,
                plan.tf,
                plan.direction,
                plan.strategy,
                plan.entry_price,
                plan.sl_price,
                plan.tp_price,
                plan.created_at_ms,
                plan.expires_at_ms,
                outcome,
                _now(),
            ),
        )
        row = market.fetchone("SELECT * FROM trade_plans WHERE plan_id=?", (plan.plan_id,))
        assert row is not None
        return row


def _consumed(svc: ExecutorService, plan_id: str = "plan") -> tuple[str, str] | None:
    row = svc._writer.fetchone(
        "SELECT status,reason FROM consumed_plans WHERE plan_id=?", (plan_id,)
    )
    return (str(row[0]), str(row[1])) if row else None


def _retry(svc: ExecutorService, plan_id: str = "plan") -> None:
    assert _consumed(svc, plan_id) is None
    deadline = svc._retry_at[plan_id]
    assert 0 < deadline - time.monotonic() <= 20
    assert not svc._claim_plan(plan_id)
    svc._retry_at[plan_id] = 0


@pytest.mark.parametrize(
    "restriction",
    [
        "INTRADAY_SLOT_OCCUPIED",
        "MAX_OPEN_POSITIONS_REACHED",
        "STALE_BINGX_QUOTE",
        "STALE_BALANCE",
        "NOT_RECONCILED",
    ],
)
def test_transient_plan_retry(service: ExecutorService, restriction: str) -> None:
    svc = service
    gw = svc._gw
    quote = gw.fetch_quote
    plan = replace(_plan(), expires_at_ms=0)
    row = _publish(svc, plan)
    if restriction == "INTRADAY_SLOT_OCCUPIED":
        svc._cfg = replace(
            svc._cfg, execution=replace(svc._cfg.execution, single_intraday_slot=True)
        )
        _reserve(
            svc._writer, replace(plan, plan_id="busy", symbol="ETH"), gw.account_id, "WORKING", 0
        )
        svc._writer.execute("UPDATE orders SET price=100")
    elif restriction == "MAX_OPEN_POSITIONS_REACHED":
        svc._cfg = replace(svc._cfg, execution=replace(svc._cfg.execution, max_open_positions=0))
    elif restriction == "STALE_BINGX_QUOTE":
        gw.fetch_quote = AsyncMock(return_value=(101.0, 102.0, 101.5, _now() - 20000, _now()))
    elif restriction == "STALE_BALANCE":
        svc._balance_updated_ms = _now() - 121000
    else:
        svc._oms.reconciled = False
    asyncio.run(svc._process_single_plan(row))
    _retry(svc)
    _mock(gw.create_entry_order).assert_not_awaited()
    assert svc._writer.fetchone("SELECT 1 FROM orders WHERE plan_id='plan'") is None
    svc._writer.execute("DELETE FROM orders WHERE plan_id='busy'")
    svc._cfg = replace(svc._cfg, execution=ExecutionConfig())
    svc._balance_updated_ms = _now()
    svc._oms.reconciled = True
    gw.fetch_quote = quote
    assert asyncio.run(svc._consume_new_trade_plans())
    assert _consumed(svc) == ("WORKING", "")
    _mock(gw.create_entry_order).assert_awaited_once()
    assert svc._writer.fetchone("SELECT 1 FROM orders WHERE plan_id='plan'") is not None
    assert asyncio.run(svc._consume_new_trade_plans())
    _mock(gw.create_entry_order).assert_awaited_once()


@pytest.mark.parametrize("reason", ["STOP_TOO_WIDE", "SHORT_LOW_VOLUME", "STOP_BELOW_FEE_FLOOR"])
def test_permanent_refusal_is_consumed_once(service: ExecutorService, reason: str) -> None:
    svc = service
    plan = replace(_plan(), expires_at_ms=0)
    if reason == "STOP_TOO_WIDE":
        plan = replace(plan, sl_price=80)
    elif reason == "STOP_BELOW_FEE_FLOOR":
        plan = replace(plan, sl_price=99.9)
    else:
        plan = replace(plan, direction="SHORT", sl_price=102, tp_price=94)
        with DBWriter(svc._cfg.dbs.market_db) as market:
            market.execute(
                "INSERT INTO latest_quotes(symbol,volume_24h_usdt,ts_ticker_ms) VALUES (?,?,?)",
                (plan.symbol, 1_000_000, _now()),
            )
    row = _publish(svc, plan)
    asyncio.run(svc._process_single_plan(row))
    assert _consumed(svc) == ("REJECTED", reason)
    assert plan.plan_id not in svc._retry_at
    asyncio.run(svc._process_single_plan(row))
    _mock(svc._gw.fetch_quote).assert_awaited_once()
    _mock(svc._gw.create_entry_order).assert_not_awaited()


def test_min_plan_created_at_ms_skips_backlog(service: ExecutorService) -> None:
    svc = service
    old_plan = replace(_plan(), plan_id="old_backlog", created_at_ms=1_000, expires_at_ms=0)
    fresh_plan = replace(
        _plan(),
        plan_id="fresh_plan",
        symbol="ETH",
        created_at_ms=5_000,
        expires_at_ms=0,
    )
    _publish(svc, old_plan)
    _publish(svc, fresh_plan)
    svc._cfg = replace(
        svc._cfg, execution=replace(svc._cfg.execution, min_plan_created_at_ms=5_000)
    )
    assert asyncio.run(svc._consume_new_trade_plans())
    assert _consumed(svc, "old_backlog") is None
    assert _consumed(svc, "fresh_plan") == ("WORKING", "")
    _mock(svc._gw.create_entry_order).assert_awaited_once()


@pytest.mark.parametrize("filled", [0.0, 0.5])
def test_cancelled_profile_limit_checks_final_fill(
    service: ExecutorService,
    monkeypatch: pytest.MonkeyPatch,
    filled: float,
) -> None:
    svc = service
    plan = replace(_plan(), expires_at_ms=0)
    asyncio.run(svc._process_single_plan(_publish(svc, plan)))
    coid = make_client_order_id(plan.plan_id, "entry")
    entry = svc._writer.fetchone("SELECT expires_at_ms,amount FROM orders WHERE plan_id='plan'")
    assert entry is not None and entry[0] is None
    amount = float(entry[1])
    assert amount >= filled
    order = dict(
        symbol=plan.symbol,
        id="exchange-entry",
        clientOrderId=coid,
        side="buy",
        type="limit",
        amount=amount,
        price=plan.entry_price,
    )
    first = dict(order, status="open", filled=0.0)
    final = dict(order, status="canceled", filled=filled)
    monkeypatch.setattr(svc._gw, "fetch_order", AsyncMock(side_effect=[first, final]))
    monkeypatch.setattr(svc._gw, "cancel_order", AsyncMock(return_value=final))
    verify = AsyncMock(return_value=True)
    monkeypatch.setattr(svc._oms, "verify_or_repair_protection", verify)
    assert not svc._cancelled_entry_plans()
    with DBWriter(svc._cfg.dbs.market_db) as market:
        market.execute("UPDATE signal_outcomes SET status='CANCELLED_BEFORE_FILL'")
    assert svc._cancelled_entry_plans() == frozenset({plan.plan_id})
    asyncio.run(svc._oms.poll_and_expire_orders(svc._cancelled_entry_plans()))
    _mock(svc._gw.cancel_order).assert_awaited_once_with("exchange-entry", plan.symbol)
    assert _mock(svc._gw.fetch_order).await_count == 2
    final_row = svc._writer.fetchone("SELECT filled,status FROM orders WHERE plan_id='plan'")
    assert final_row is not None and final_row[0] == filled
    if filled:
        verify.assert_awaited_once_with(
            symbol=plan.symbol,
            direction=plan.direction,
            expected_qty=filled,
            sl_price=plan.sl_price,
            tp_price=plan.tp_price,
            plan_id=plan.plan_id,
            entry_coid=coid,
        )
    else:
        verify.assert_not_awaited()


@pytest.mark.parametrize(
    ("sandbox", "payload", "expected"),
    [
        (True, {"VST": {"free": 42}, "USDT": {"free": 98}}, 42.0),
        (False, {"VST": {"free": 42}, "USDT": {"free": 98}}, 98.0),
        (False, {"VST": {"free": 42}}, None),
        (True, {"VST": {"free": "NaN"}}, None),
    ],
)
def test_balance_stream_scope_and_invalid_data(
    service: ExecutorService,
    monkeypatch: pytest.MonkeyPatch,
    sandbox: bool,
    payload: dict[str, Any],
    expected: float | None,
) -> None:
    svc = service
    svc._gw._cfg = replace(svc._gw._cfg, vst_sandbox=sandbox)
    svc._balance_updated_ms = _now() - 121000
    old = svc._balance_updated_ms

    async def one_event() -> dict[str, Any]:
        svc.request_stop()
        return payload

    monkeypatch.setattr(svc._gw, "watch_balance", one_event)
    asyncio.run(svc._watch_balance_loop())
    if expected is None:
        assert svc._balance_updated_ms == old
        assert svc._can_accept_new_entries(_now()) == (False, "STALE_BALANCE")
    else:
        assert svc._free_balance_usdt == expected and svc._balance_updated_ms > old
        assert svc._can_accept_new_entries(_now()) == (True, "OK")


@pytest.mark.parametrize("loop", ["orders", "positions"])
def test_disconnect_immediately_blocks_entries(
    service: ExecutorService,
    monkeypatch: pytest.MonkeyPatch,
    loop: str,
) -> None:
    svc = service
    monkeypatch.setattr(svc, f"_ws_{loop}_ok", True)
    monkeypatch.setattr(svc._gw, f"watch_{loop}", AsyncMock(side_effect=ccxt.NetworkError("lost")))

    async def reconcile(reason: str) -> None:
        assert reason == f"watch_{loop}: lost"
        assert svc._can_accept_new_entries(_now()) == (False, "NOT_RECONCILED")
        assert not getattr(svc, f"_ws_{loop}_ok")
        svc.request_stop()

    repair = AsyncMock(side_effect=reconcile)
    monkeypatch.setattr(svc, "_reconcile_after_disconnect", repair)
    asyncio.run(getattr(svc, f"_watch_{loop}_loop")())
    repair.assert_awaited_once()


def test_critical_task_failure_blocks_heartbeat(
    service: ExecutorService, monkeypatch: pytest.MonkeyPatch
) -> None:
    svc = service
    monkeypatch.setattr(svc._gw, "start", AsyncMock())
    monkeypatch.setattr(svc._oms, "startup_reconciliation", AsyncMock(return_value=True))
    monkeypatch.setattr(svc._gw, "fetch_free_balance_usdt", AsyncMock(return_value=1000.0))

    async def idle() -> None:
        await svc._stop_evt.wait()

    async def fail() -> None:
        raise RuntimeError("lost critical stream")

    for name in (
        "_watch_positions_loop",
        "_watch_balance_loop",
        "_protection_and_ttl_loop",
        "_plan_poll_loop",
    ):
        monkeypatch.setattr(svc, name, idle)
    monkeypatch.setattr(svc, "_watch_orders_loop", fail)
    monkeypatch.setattr(
        "pt_platform.execution.service.sample_open_positions", lambda *_args: idle()
    )
    asyncio.run(svc.run(duration_s=0.05))
    assert svc._critical_task_failed
    with ReadOnlyPool(svc._cfg.dbs.execution_db) as pool:
        heartbeat = pool.fetchone(
            "SELECT entry_allowed,block_reason,last_error FROM executor_heartbeat"
        )
    assert heartbeat is not None
    assert tuple(heartbeat) == (
        0,
        "CRITICAL_TASK_FAILED",
        "task_watch-orders: lost critical stream",
    )


def test_recover_claims_only_releases_orphan_in_current_scope(service: ExecutorService) -> None:
    svc = service
    account, mode = svc._gw.account_id, svc._gw.mode_label
    for plan_id, scope in (("orphan", account), ("linked", account), ("other", "foreign")):
        assert svc._writer.try_consume_plan(
            plan_id=plan_id,
            status="CLAIMED",
            ts_ms=_now(),
            account_id=scope,
            mode=mode,
        )
    _reserve(svc._writer, replace(_plan(), plan_id="linked"), account, "QUEUED", 0)
    svc._recover_interrupted_claims()
    rows = svc._writer.fetchall("SELECT plan_id FROM consumed_plans ORDER BY plan_id")
    assert [row[0] for row in rows] == ["linked", "other"]


def test_protection_loop_retains_ttl_when_outcome_query_fails(
    service: ExecutorService,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    svc = service
    svc._cfg = replace(svc._cfg, execution=replace(svc._cfg.execution, enable_tp1_breakeven=True))
    svc._balance_updated_ms = _now() - 61000
    pending = AsyncMock(return_value=False)
    monkeypatch.setattr(svc._oms, "process_protection_pending", pending)
    monkeypatch.setattr(svc, "_cancelled_entry_plans", Mock(side_effect=sqlite3.OperationalError()))
    poll = AsyncMock()
    monkeypatch.setattr(svc._oms, "poll_and_expire_orders", poll)
    partial = AsyncMock()
    monkeypatch.setattr(svc._oms, "process_tp1", partial)

    async def reconcile() -> bool:
        assert not svc._oms.reconciled
        svc._oms.reconciled = True
        return True

    monkeypatch.setattr(svc._oms, "startup_reconciliation", reconcile)

    async def balance() -> float:
        svc.request_stop()
        return 2000.0

    monkeypatch.setattr(svc._gw, "fetch_free_balance_usdt", balance)
    asyncio.run(svc._protection_and_ttl_loop())
    pending.assert_awaited_once()
    poll.assert_awaited_once_with(frozenset())
    partial.assert_awaited_once()
    assert svc._oms.reconciled and svc._free_balance_usdt == 2000.0


@pytest.mark.parametrize("success", [True, False])
def test_plan_poll_retries_due_claims_without_market_change(
    service: ExecutorService,
    monkeypatch: pytest.MonkeyPatch,
    success: bool,
) -> None:
    svc = service
    svc._cfg = replace(svc._cfg, execution=replace(svc._cfg.execution, plan_poll_interval_s=0))
    version = svc._market_pool.data_version()
    svc._last_market_dv = version
    svc._retry_at["due"] = time.monotonic() - 1
    svc._retry_at["later"] = time.monotonic() + 20

    async def consume() -> bool:
        assert set(svc._retry_at) == {"later"}
        svc.request_stop()
        return success

    callback = AsyncMock(side_effect=consume)
    monkeypatch.setattr(svc, "_consume_new_trade_plans", callback)
    asyncio.run(svc._plan_poll_loop())
    callback.assert_awaited_once()
    assert svc._last_market_dv == (version if success else -1)


def test_plan_recheck_after_market_outcome_change(
    service: ExecutorService,
) -> None:
    svc = service
    plan = replace(_plan(), expires_at_ms=0)
    row = _publish(svc, plan, outcome="CANCELLED_BEFORE_FILL")
    asyncio.run(svc._process_single_plan(row))
    assert _consumed(svc) == ("REJECTED", "SIGNAL_NO_LONGER_PENDING")
    assert isinstance(svc._gw.create_entry_order, AsyncMock)
    _mock(svc._gw.create_entry_order).assert_not_awaited()


def test_gate_blocks_before_reading_any_plans(service: ExecutorService) -> None:
    svc = service
    svc._cfg = replace(svc._cfg, execution=replace(svc._cfg.execution, kill_switch=True))
    assert not asyncio.run(svc._consume_new_trade_plans())
    assert svc._can_accept_new_entries(_now()) == (False, "KILL_SWITCH")


def test_default_allows_multiple_intraday_symbols(service: ExecutorService) -> None:
    svc = service
    assert svc._cfg.execution.single_intraday_slot is False
    plan = replace(_plan("15m"), expires_at_ms=0)
    _reserve(
        svc._writer,
        replace(plan, plan_id="busy", symbol="ETH/USDT:USDT"),
        svc._gw.account_id,
        "WORKING",
        0,
    )
    svc._writer.execute("UPDATE orders SET price=100")
    row = _publish(svc, plan)
    asyncio.run(svc._process_single_plan(row))
    assert _consumed(svc) == ("WORKING", "")
    _mock(svc._gw.create_entry_order).assert_awaited_once()
