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
        market.execute(
            """INSERT OR REPLACE INTO collector_health(
                   id,updated_at_ms,symbols_total,symbols_bingx,ws_shards_connected,
                   ws_shards_total,candles_written,force_orders_written,oi_points_written,
                   cpu_pct,loop_lag_p95_ms,backfill_complete
               ) VALUES (1, ?, 1, 1, 1, 1, 1, 0, 0, 1.0, 1.0, 1)""",
            (_now(),),
        )
    svc = ExecutorService(
        PlatformConfig(
            tmp_path,
            paths,
            execution=ExecutionConfig(kill_switch=False, min_plan_created_at_ms=1),
        )
    )
    svc._gw.position_mode_synced = True
    svc._oms.reconciled = True
    svc._ws_orders_ok = True
    svc._ws_positions_ok = True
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
    monkeypatch.setattr(svc._gw, "ensure_leverage", AsyncMock())
    monkeypatch.setattr(svc._gw, "create_entry_order", AsyncMock(side_effect=entry))
    try:
        yield svc
    finally:
        try:
            asyncio.run(svc._gw.close())
        finally:
            try:
                svc._market_pool.close()
            finally:
                svc._writer.close()


def _publish(
    svc: ExecutorService,
    plan: TradePlan,
    *,
    outcome: str = "PENDING",
    volume_24h_usdt: float = 10_000_000.0,
    binance_mark: float | None = None,
) -> sqlite3.Row:
    with DBWriter(svc._cfg.dbs.market_db) as market:
        market.execute(
            "INSERT INTO trade_plans VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            astuple(plan),
        )
        market.execute(
            """INSERT INTO signal_outcomes
               (plan_id,symbol,tf,direction,strategy,structure_type,tradable_on_bingx,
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
        market.execute(
            """INSERT OR IGNORE INTO latest_quotes
               (symbol,volume_24h_usdt,ts_ticker_ms,mark_price) VALUES (?,?,?,?)""",
            (plan.symbol, volume_24h_usdt, _now(), binance_mark),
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
        svc._writer.execute("UPDATE orders SET price=100, sl_price=95")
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
    svc._cfg = replace(
        svc._cfg,
        execution=ExecutionConfig(kill_switch=False, min_plan_created_at_ms=1),
    )
    svc._balance_updated_ms = _now()
    svc._oms.reconciled = True
    gw.fetch_quote = quote
    assert asyncio.run(svc._consume_new_trade_plans())
    assert _consumed(svc) == ("WORKING", "")
    _mock(gw.create_entry_order).assert_awaited_once()
    assert svc._writer.fetchone("SELECT 1 FROM orders WHERE plan_id='plan'") is not None
    assert asyncio.run(svc._consume_new_trade_plans())
    _mock(gw.create_entry_order).assert_awaited_once()


@pytest.mark.parametrize(
    "reason",
    [
        "STOP_TOO_WIDE",
        "STOP_TOO_TIGHT",
        "SHORT_LOW_VOLUME",
        "LONG_LOW_VOLUME",
        "STOP_BELOW_FEE_FLOOR",
        "BINANCE_BINGX_BASIS_TOO_WIDE",
        "SINGLE_ORDER_EXCEEDS_MAX_EXPOSURE",
    ],
)
def test_permanent_refusal_is_consumed_once(service: ExecutorService, reason: str) -> None:
    svc = service
    plan = replace(_plan(), expires_at_ms=0)
    if reason == "STOP_TOO_WIDE":
        plan = replace(plan, sl_price=80)
    elif reason == "STOP_TOO_TIGHT":
        plan = replace(plan, sl_price=99.6)
    elif reason == "STOP_BELOW_FEE_FLOOR":
        plan = replace(plan, sl_price=99.9)
    elif reason == "LONG_LOW_VOLUME":
        with DBWriter(svc._cfg.dbs.market_db) as market:
            market.execute(
                "INSERT OR REPLACE INTO latest_quotes(symbol,volume_24h_usdt,ts_ticker_ms) "
                "VALUES (?,?,?)",
                (plan.symbol, 2_000_000, _now()),
            )
    elif reason == "BINANCE_BINGX_BASIS_TOO_WIDE":
        with DBWriter(svc._cfg.dbs.market_db) as market:
            market.execute(
                "INSERT OR REPLACE INTO latest_quotes"
                "(symbol,volume_24h_usdt,ts_ticker_ms,mark_price) VALUES (?,?,?,?)",
                (plan.symbol, 10_000_000, _now(), 95.0),
            )
    elif reason == "SINGLE_ORDER_EXCEEDS_MAX_EXPOSURE":
        svc._cfg = replace(
            svc._cfg, execution=replace(svc._cfg.execution, max_exposure_usdt=40.0)
        )
    else:
        plan = replace(plan, direction="SHORT", sl_price=102, tp_price=94)
        with DBWriter(svc._cfg.dbs.market_db) as market:
            market.execute(
                "INSERT OR REPLACE INTO latest_quotes(symbol,volume_24h_usdt,ts_ticker_ms) "
                "VALUES (?,?,?)",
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
    ("payload", "expected"),
    [
        ({"OTHER": {"free": 42}, "USDT": {"free": 98}}, 98.0),
        ({"OTHER": {"free": 42}}, None),
        ({"USDT": {"free": "NaN"}}, None),
    ],
)
def test_balance_stream_scope_and_invalid_data(
    service: ExecutorService,
    monkeypatch: pytest.MonkeyPatch,
    payload: dict[str, Any],
    expected: float | None,
) -> None:
    svc = service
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

    async def reconcile(**_kw: object) -> bool:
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


def test_intraday_slot_default_blocks_and_toggle_allows(service: ExecutorService) -> None:
    svc = service
    assert svc._cfg.execution.single_intraday_slot is True
    plan = replace(_plan("15m"), expires_at_ms=0)
    _reserve(
        svc._writer,
        replace(plan, plan_id="busy", symbol="ETH/USDT:USDT"),
        svc._gw.account_id,
        "WORKING",
        0,
    )
    svc._writer.execute("UPDATE orders SET price=100, sl_price=95")
    row = _publish(svc, plan)
    asyncio.run(svc._process_single_plan(row))
    assert _consumed(svc) is None
    assert plan.plan_id in svc._retry_at
    _mock(svc._gw.create_entry_order).assert_not_awaited()

    svc._retry_at.clear()
    svc._cfg = replace(
        svc._cfg, execution=replace(svc._cfg.execution, single_intraday_slot=False)
    )
    asyncio.run(svc._process_single_plan(row))
    assert _consumed(svc) == ("WORKING", "")
    _mock(svc._gw.create_entry_order).assert_awaited_once()


def test_collector_staleness_blocks_entries_and_cancels_working_orders(
    service: ExecutorService,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    svc = service
    plan = replace(_plan("15m"), expires_at_ms=0)
    asyncio.run(svc._process_single_plan(_publish(svc, plan)))
    assert _consumed(svc) == ("WORKING", "")

    with DBWriter(svc._cfg.dbs.market_db) as market:
        market.execute(
            """INSERT OR REPLACE INTO collector_health(
                   id,updated_at_ms,symbols_total,symbols_bingx,ws_shards_connected,
                   ws_shards_total,candles_written,force_orders_written,oi_points_written,
                   cpu_pct,loop_lag_p95_ms,backfill_complete
               ) VALUES (1, ?, 1, 1, 1, 1, 1, 0, 0, 1.0, 1.0, 1)""",
            (_now() - 150_000,),
        )
    assert svc._can_accept_new_entries(_now()) == (False, "COLLECTOR_STALE")
    assert svc._cancelled_entry_plans() == frozenset({plan.plan_id})

    cancel = AsyncMock(return_value={"id": "exchange-entry", "status": "canceled"})
    fetch = AsyncMock(
        side_effect=[
            {"id": "exchange-entry", "symbol": plan.symbol, "status": "open", "filled": 0.0},
            {"id": "exchange-entry", "symbol": plan.symbol, "status": "canceled", "filled": 0.0},
        ]
    )
    monkeypatch.setattr(svc._gw, "cancel_order", cancel)
    monkeypatch.setattr(svc._gw, "fetch_order", fetch)
    monkeypatch.setattr(svc._oms, "process_protection_pending", AsyncMock(return_value=True))
    monkeypatch.setattr(
        svc._oms, "process_tp1", AsyncMock(side_effect=lambda: svc.request_stop())
    )
    asyncio.run(svc._protection_and_ttl_loop())
    cancel.assert_awaited_once_with("exchange-entry", plan.symbol)


def test_plan_poll_prioritizes_higher_tf_and_newer_plans(
    service: ExecutorService,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    svc = service
    plans = [
        replace(
            _plan("15m"),
            plan_id="p_15m_old",
            symbol="A/USDT:USDT",
            created_at_ms=100,
            expires_at_ms=0,
        ),
        replace(
            _plan("1h"),
            plan_id="p_1h_new",
            symbol="B/USDT:USDT",
            created_at_ms=300,
            expires_at_ms=0,
        ),
        replace(
            _plan("4h"),
            plan_id="p_4h_old",
            symbol="C/USDT:USDT",
            created_at_ms=50,
            expires_at_ms=0,
        ),
        replace(
            _plan("4h"),
            plan_id="p_4h_new",
            symbol="D/USDT:USDT",
            created_at_ms=400,
            expires_at_ms=0,
        ),
        replace(
            _plan("1d"),
            plan_id="p_1d_old",
            symbol="E/USDT:USDT",
            created_at_ms=10,
            expires_at_ms=0,
        ),
    ]
    for p in plans:
        _publish(svc, p)
    svc._cfg = replace(
        svc._cfg, execution=replace(svc._cfg.execution, single_intraday_slot=False)
    )
    seen: list[str] = []

    async def record_plan(row: sqlite3.Row, **_kw: object) -> None:
        seen.append(str(row["plan_id"]))

    monkeypatch.setattr(svc, "_process_single_plan", record_plan)
    assert asyncio.run(svc._consume_new_trade_plans())
    assert seen == ["p_1d_old", "p_4h_new", "p_4h_old", "p_1h_new", "p_15m_old"]


def test_empty_default_config_blocks_all_orders_fail_closed(tmp_path: Path) -> None:
    paths = DatabasePaths(
        tmp_path / "market.db", tmp_path / "execution.db", tmp_path / "delivery.db"
    )
    with DBWriter(paths.market_db) as market:
        market.init_schema(MARKET_SCHEMA_SQL, migrate_fn=migrate_market_schema)
        market.execute(
            """INSERT OR REPLACE INTO collector_health(
                   id,updated_at_ms,symbols_total,symbols_bingx,ws_shards_connected,
                   ws_shards_total,candles_written,force_orders_written,oi_points_written,
                   cpu_pct,loop_lag_p95_ms,backfill_complete
               ) VALUES (1, ?, 1, 1, 1, 1, 1, 0, 0, 1.0, 1.0, 1)""",
            (_now(),),
        )
    svc = ExecutorService(PlatformConfig(tmp_path, paths))
    try:
        svc._gw.position_mode_synced = True
        svc._oms.reconciled = True
        svc._ws_orders_ok = True
        svc._ws_positions_ok = True
        svc._balance_updated_ms = _now()
        svc._gw.create_entry_order = AsyncMock()
        _publish(svc, replace(_plan(), created_at_ms=_now(), expires_at_ms=0))
        assert svc._can_accept_new_entries(_now()) == (False, "KILL_SWITCH")
        assert asyncio.run(svc._consume_new_trade_plans()) is False
        svc._gw.create_entry_order.assert_not_awaited()
    finally:
        asyncio.run(svc._gw.close())
        svc._market_pool.close()
        svc._writer.close()


def test_ws_readiness_gate_requires_both_feeds_allows_silence_and_never_blocks_protection(
    service: ExecutorService, monkeypatch: pytest.MonkeyPatch
) -> None:
    svc = service
    svc._ws_orders_ok = False
    svc._ws_positions_ok = True
    assert svc._can_accept_new_entries(_now()) == (False, "WS_ORDERS_NOT_READY")

    svc._ws_orders_ok = True
    svc._ws_positions_ok = False
    assert svc._can_accept_new_entries(_now()) == (False, "WS_POSITIONS_NOT_READY")

    # Protection/TTL loop still runs even when private WS feeds are not ready
    pending = AsyncMock(return_value=True)
    poll = AsyncMock()
    monkeypatch.setattr(svc._oms, "process_protection_pending", pending)
    monkeypatch.setattr(svc._oms, "poll_and_expire_orders", poll)
    monkeypatch.setattr(svc._oms, "process_tp1", AsyncMock(side_effect=lambda: svc.request_stop()))
    asyncio.run(svc._protection_and_ttl_loop())
    pending.assert_awaited_once()
    poll.assert_awaited_once()

    # Connected + subscribed WS feeds with zero events ("silence of trades") -> ready!
    svc._stop_evt.clear()
    svc._ws_orders_ok = False
    svc._ws_positions_ok = False

    class _FakeWsClient:
        error = None

        def __init__(self, url: str) -> None:
            self.url = url
            self.subscriptions = {"swap:private": True}
            self.futures = {"swap:order": object(), "swap:positions": object()}
            self.connected: asyncio.Future[bool] = asyncio.Future()
            self.connected.set_result(True)

        def closed(self) -> bool:
            return False

        async def close(self) -> None:
            return None

    async def _check_silence() -> None:
        base_ws = svc._gw._ex.urls["api"]["ws"]["linear"]
        url = f"{base_ws}?listenKey=lk_test"
        svc._gw._ex.options["listenKey"] = "lk_test"
        svc._gw._ex.clients[url] = _FakeWsClient(url)
        try:
            assert svc._can_accept_new_entries(_now()) == (True, "OK")
        finally:
            svc._gw._ex.clients.clear()

    asyncio.run(_check_silence())


def test_ws_disconnect_during_quote_abort_and_slow_rest_does_not_block_protection(
    service: ExecutorService, monkeypatch: pytest.MonkeyPatch
) -> None:
    svc = service
    plan = replace(_plan(), expires_at_ms=0)
    row = _publish(svc, plan)

    async def run() -> None:
        quote_entered = asyncio.Event()
        release_quote = asyncio.Event()
        protection_done = asyncio.Event()

        async def slow_quote(_sym: str) -> tuple[float, float, float, int, int]:
            quote_entered.set()
            await release_quote.wait()
            now = _now()
            return 101.0, 102.0, 101.5, now, now

        monkeypatch.setattr(svc._gw, "fetch_quote", slow_quote)
        plan_task = asyncio.create_task(svc._process_single_plan(row))
        await quote_entered.wait()

        # While slow REST quote is in flight, urgent protection verification runs unblocked!
        async def urgent_protection() -> bool:
            protection_done.set()
            return True

        monkeypatch.setattr(svc._oms, "process_protection_pending", urgent_protection)
        monkeypatch.setattr(svc._oms, "poll_and_expire_orders", AsyncMock())
        monkeypatch.setattr(
            svc._oms, "process_tp1", AsyncMock(side_effect=lambda: svc.request_stop())
        )
        await asyncio.wait_for(svc._protection_and_ttl_loop(), timeout=2.0)
        assert protection_done.is_set()

        # Simulate WS disconnect during slow quote -> admission epoch increments & order aborted!
        svc._invalidate_admission(orders_ok=False, reason="ws_disconnect_race")
        release_quote.set()
        await plan_task
        _mock(svc._gw.create_entry_order).assert_not_awaited()
        assert svc._writer.fetchone("SELECT 1 FROM orders WHERE plan_id=?", (plan.plan_id,)) is None

    asyncio.run(run())


def test_clean_startup_without_cutoff_skips_historical_pending_plans(
    service: ExecutorService,
) -> None:
    svc = service
    svc._cfg = replace(svc._cfg, execution=replace(svc._cfg.execution, min_plan_created_at_ms=0))
    old_plan = replace(
        _plan(),
        plan_id="old_pending_backlog",
        created_at_ms=svc._startup_ms - 60_000,
        expires_at_ms=0,
    )
    new_plan = replace(
        _plan(),
        plan_id="fresh_after_start",
        symbol="ETH/USDT:USDT",
        created_at_ms=svc._startup_ms + 1_000,
        expires_at_ms=0,
    )
    _publish(svc, old_plan)
    _publish(svc, new_plan)
    assert asyncio.run(svc._consume_new_trade_plans())
    assert _consumed(svc, "old_pending_backlog") is None
    assert _consumed(svc, "fresh_after_start") == ("WORKING", "")
    _mock(svc._gw.create_entry_order).assert_awaited_once()


def test_ws_disconnect_during_reconcile_or_balance_refresh_never_exposes_entry_allowed(
    service: ExecutorService, monkeypatch: pytest.MonkeyPatch
) -> None:
    svc = service
    svc._ws_orders_ok = True
    svc._ws_positions_ok = True

    # Case 1: WS disconnects during startup_reconciliation.
    reconciled_seen_during_balance: list[bool] = []

    async def rec_with_disconnect(
        *, expected_epoch: int | None = None, commit_reconciled: bool = True
    ) -> bool:
        assert commit_reconciled is False
        assert expected_epoch is not None
        svc._invalidate_admission(orders_ok=False, reason="ws_drop_during_reconcile")
        return False

    async def bal_probe() -> None:
        reconciled_seen_during_balance.append(svc._oms.reconciled)

    orig_startup_rec = svc._oms.startup_reconciliation
    monkeypatch.setattr(svc._oms, "startup_reconciliation", rec_with_disconnect)
    monkeypatch.setattr(svc, "_refresh_balance", bal_probe)
    asyncio.run(svc._reconcile_after_disconnect("init_drop"))
    assert svc._oms.reconciled is False
    assert svc._can_accept_new_entries(_now())[0] is False
    assert svc._last_error in ("reconcile_superseded_by_disconnect", "protection_unverified")
    assert reconciled_seen_during_balance == []

    # Case 2: real startup_reconciliation succeeds, WS drops during _refresh_balance().
    svc._ws_orders_ok = True
    svc._ws_positions_ok = True
    monkeypatch.setattr(svc._oms, "startup_reconciliation", orig_startup_rec)
    monkeypatch.setattr(svc._oms, "resolve_non_terminal_orders", AsyncMock(return_value=True))
    monkeypatch.setattr(svc._oms, "sync_recent_fills", AsyncMock())
    monkeypatch.setattr(svc._oms, "process_protection_pending", AsyncMock(return_value=True))
    monkeypatch.setattr(svc._gw, "fetch_open_orders", AsyncMock(return_value=[]))
    monkeypatch.setattr(svc._gw, "fetch_positions", AsyncMock(return_value=[]))

    async def bal_with_disconnect() -> None:
        # Must NEVER observe reconciled=True before commit_reconciled runs!
        reconciled_seen_during_balance.append(svc._oms.reconciled)
        svc._invalidate_admission(positions_ok=False, reason="ws_drop_during_balance")

    monkeypatch.setattr(svc, "_refresh_balance", bal_with_disconnect)
    asyncio.run(svc._reconcile_after_disconnect("second_drop"))
    assert reconciled_seen_during_balance == [False]
    assert svc._oms.reconciled is False
    assert svc._can_accept_new_entries(_now())[0] is False
    assert svc._last_error in ("reconcile_superseded_by_disconnect", "protection_unverified")


def test_f10_empty_collector_health_fails_closed(service: ExecutorService) -> None:
    with DBWriter(service._cfg.dbs.market_db) as market:
        market.execute("UPDATE collector_health SET pending_evaluations=50")
        assert service._collector_stale(_now()) is True
        market.execute("DELETE FROM collector_health")
    assert service._collector_stale(_now()) is True
    assert service._can_accept_new_entries(_now()) == (False, "COLLECTOR_STALE")


def test_f10_missing_collector_health_table_fails_closed(service: ExecutorService) -> None:
    with DBWriter(service._cfg.dbs.market_db) as market:
        market.execute("DROP TABLE collector_health")
    assert service._collector_stale(_now()) is True
    assert service._can_accept_new_entries(_now()) == (False, "COLLECTOR_STALE")
