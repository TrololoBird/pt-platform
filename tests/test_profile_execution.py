"""Profile execution policy tests using local SQLite and deterministic plans."""

import asyncio
import time
from dataclasses import replace
from pathlib import Path
from typing import Literal
from unittest.mock import AsyncMock

import pytest

from pt_platform.config import ExecutionConfig
from pt_platform.core.json_codec import dumps_str
from pt_platform.core.types import OrderStatus, Timeframe, TradePlan
from pt_platform.execution.bingx_gateway import BingXGateway
from pt_platform.execution.entry_policy import intraday_occupied
from pt_platform.execution.oms import OrderManagementSystem
from pt_platform.execution.risk import BingXQuote, RiskEvaluation, evaluate_pre_trade_risk
from pt_platform.storage.db import DBWriter
from pt_platform.storage.execution_store import ensure_execution_schema, record_closed_trade_conn


def _plan(tf: Timeframe = "1h") -> TradePlan:
    scale = 1.0 if tf in ("4h", "1d") else 0.5
    return TradePlan(
        plan_id="plan",
        symbol="BTC/USDT:USDT",
        tf=tf,
        strategy="profile_strategy",
        strategy_bar_ts=1,
        direction="LONG",
        entry_mode="POST_ONLY",
        entry_price=100,
        sl_price=98,
        tp_price=106,
        created_at_ms=2,
        expires_at_ms=9_000_000_000_000,
        risk_scale=scale,
        reason="test",
        meta_json=dumps_str(
            dict(
                policy_version="profile-2026",
                setup_type="PURE_BASE",
                setup_class="AUTO_LIMIT",
                entry_origin="FRVP_POC",
                target_source="SAME_TF_POC",
                risk_scale=scale,
            )
        ),
    )


def _risk(plan: TradePlan, pct: float = 0.05) -> RiskEvaluation:
    now = int(time.time() * 1000)
    return evaluate_pre_trade_risk(
        plan=plan,
        quote=BingXQuote(100.2, 100.3, 100.25, now, now),
        free_balance_usdt=1000,
        open_positions_count=0,
        open_exposure_usdt=0,
        has_symbol_position=False,
        min_qty=0.01,
        min_notional=5,
        cfg=ExecutionConfig(kill_switch=False, risk_usdt=25.0, risk_pct=pct),
        tradable_on_bingx=True,
        now_ms=now,
        live_volume_24h_usdt=10_000_000.0,
        live_ticker_ts_ms=now,
        tick_size=0.1,
    )


@pytest.mark.parametrize(("tf", "budget"), [("15m", 5), ("1h", 5), ("4h", 10), ("1d", 10)])
def test_risk_scale_applied_once_with_absolute_cap(tf: Timeframe, budget: int) -> None:
    result = _risk(_plan(tf))
    assert result.approved
    assert result.risk_usdt == budget
    assert result.amount * (2 + 100 * 0.0004 + 98 * 0.0005) <= budget + 1e-12
    assert _risk(_plan(tf), 0.004).risk_usdt == pytest.approx(0.4 * budget)


@pytest.mark.parametrize(
    ("equity", "tf", "expected_risk"),
    [
        (100_000.0, "1h", 12.5),
        (100_000.0, "4h", 25.0),
        (1_000.0, "1h", 5.0),
        (1_000.0, "4h", 10.0),
    ],
)
def test_risk_usdt_caps_high_equity_and_risk_pct_caps_low_equity(
    equity: float, tf: Timeframe, expected_risk: float
) -> None:
    now = 1_000_000
    result = evaluate_pre_trade_risk(
        plan=_plan(tf),
        quote=BingXQuote(100.2, 100.3, 100.25, now, now),
        free_balance_usdt=equity,
        open_positions_count=0,
        open_exposure_usdt=0.0,
        has_symbol_position=False,
        min_qty=0.01,
        min_notional=5.0,
        cfg=ExecutionConfig(
            kill_switch=False, risk_usdt=25.0, risk_pct=0.01, max_exposure_usdt=10_000.0
        ),
        tradable_on_bingx=True,
        now_ms=now,
        live_volume_24h_usdt=10_000_000.0,
        live_ticker_ts_ms=now,
        tick_size=0.1,
    )
    assert result.approved
    assert result.risk_usdt == pytest.approx(expected_risk)


@pytest.mark.parametrize(
    ("direction", "entry_p", "sl_p", "tp_p", "bid", "ask", "mark", "expected_reason"),
    [
        ("LONG", 100.0, 98.0, 106.0, 100.2, 100.3, 98.0, "MARK_BEYOND_SL"),
        ("LONG", 100.0, 98.0, 106.0, 100.2, 100.3, 97.5, "MARK_BEYOND_SL"),
        ("LONG", 100.0, 98.0, 106.0, 100.2, 100.3, 106.0, "MARK_BEYOND_TP"),
        ("LONG", 100.0, 98.0, 106.0, 100.2, 100.3, 106.5, "MARK_BEYOND_TP"),
        ("SHORT", 100.0, 102.0, 94.0, 99.7, 99.8, 102.0, "MARK_BEYOND_SL"),
        ("SHORT", 100.0, 102.0, 94.0, 99.7, 99.8, 102.5, "MARK_BEYOND_SL"),
        ("SHORT", 100.0, 102.0, 94.0, 99.7, 99.8, 94.0, "MARK_BEYOND_TP"),
        ("SHORT", 100.0, 102.0, 94.0, 99.7, 99.8, 93.5, "MARK_BEYOND_TP"),
    ],
)
def test_mark_beyond_sl_or_tp_rejected_for_long_and_short(
    direction: Literal["LONG", "SHORT"],
    entry_p: float,
    sl_p: float,
    tp_p: float,
    bid: float,
    ask: float,
    mark: float,
    expected_reason: str,
) -> None:
    now = 1_000_000
    base = _plan("1h")
    meta = base.meta_json.replace("{", f'{{"volume_24h_usdt":30000000,"ticker_ts_ms":{now},')
    plan = replace(
        base,
        direction=direction,
        entry_price=entry_p,
        sl_price=sl_p,
        tp_price=tp_p,
        meta_json=meta,
    )
    result = evaluate_pre_trade_risk(
        plan=plan,
        quote=BingXQuote(bid, ask, mark, now, now),
        free_balance_usdt=1_000.0,
        open_positions_count=0,
        open_exposure_usdt=0.0,
        has_symbol_position=False,
        min_qty=0.01,
        min_notional=5.0,
        cfg=ExecutionConfig(kill_switch=False),
        tradable_on_bingx=True,
        now_ms=now,
        live_volume_24h_usdt=30_000_000.0,
        live_ticker_ts_ms=now,
        tick_size=0.1,
    )
    assert not result.approved
    assert result.reason == expected_reason


@pytest.mark.parametrize(
    "plan",
    [
        replace(_plan(), strategy="peak_dump_strategy"),
        replace(_plan(), meta_json="{}"),
        replace(_plan(), meta_json="[]"),
        replace(_plan(), meta_json="{"),
        replace(_plan(), meta_json=_plan("4h").meta_json),
        replace(_plan(), meta_json=_plan().meta_json.replace("AUTO_LIMIT", "WATCH_REACTION")),
        replace(_plan(), meta_json=_plan().meta_json.replace("FRVP_POC", "UNKNOWN")),
        replace(_plan(), risk_scale=1),
        replace(_plan(), entry_mode="MARKET"),
        _plan("5m"),
        replace(_plan(), sl_price=99.9),
        replace(_plan(), tp_price=105.34),
        replace(_plan(), meta_json=_plan().meta_json.replace("SAME_TF_POC", "FALLBACK")),
    ],
)
def test_refuse_untrusted_or_unsafe_plan(plan: TradePlan) -> None:
    assert not _risk(plan).approved


def _reserve(writer: DBWriter, plan: TradePlan, account: str, status: str, filled: float) -> None:
    from pt_platform.storage.trade_journal import record_entry_plan

    record_entry_plan(writer, plan, account_id=account, mode="LIVE")
    writer.execute(
        """INSERT INTO orders
            (client_order_id, account_id, plan_id, symbol, side, order_type, owner,
            role, status, amount, filled, created_at_ms, updated_at_ms)
            VALUES ('entry', ?, ?, ?, 'BUY','LIMIT','BOT','ENTRY',?,2,?,1,2)""",
        (account, plan.plan_id, plan.symbol, status, filled),
    )


@pytest.mark.parametrize(
    ("status", "filled"),
    [
        ("QUEUED", 0),
        ("IN_FLIGHT", 0),
        ("WORKING", 0),
        ("SUBMITTED", 0),
        ("PARTIALLY_FILLED", 1),
        ("CANCELLED", 1),
        ("FILLED", 2),
        ("EXPIRED", 1),
    ],
)
def test_intraday_persists_across_restart(tmp_path: Path, status: str, filled: int) -> None:
    path = tmp_path / "execution.db"
    with DBWriter(path) as writer:
        ensure_execution_schema(writer)
        _reserve(writer, _plan(), "A", status, filled)
    with DBWriter(path) as writer:
        assert intraday_occupied(writer, account_id="A", mode="LIVE")
        assert not intraday_occupied(writer, account_id="A", mode="OTHER")
        assert not intraday_occupied(writer, account_id="B", mode="LIVE")
        writer.execute("UPDATE entry_journal SET tf='4h'")
        assert not intraday_occupied(writer, account_id="A", mode="LIVE")
        writer.execute("DELETE FROM entry_journal")
        assert intraday_occupied(writer, account_id="A", mode="LIVE")


def test_slot_release_needs_complete_fifo_close(tmp_path: Path) -> None:
    with DBWriter(tmp_path / "execution.db") as writer:
        ensure_execution_schema(writer)
        plan = _plan()
        _reserve(writer, plan, "A", "FILLED", 2)
        for trade_id in ("first", "second"):
            with writer.transaction() as conn:
                record_closed_trade_conn(
                    conn,
                    trade_id=trade_id,
                    plan_id=plan.plan_id,
                    symbol=plan.symbol,
                    side="LONG",
                    entry_price=100,
                    exit_price=105,
                    amount=1,
                    fee_total=0.1,
                    opened_at_ms=2,
                    closed_at_ms=3,
                    account_id="A",
                )
            assert intraday_occupied(writer, account_id="A", mode="LIVE") == (trade_id == "first")


def test_entry_on_another_symbol_during_quote_blocks_send(tmp_path: Path) -> None:
    with DBWriter(tmp_path / "execution.db") as writer:
        ensure_execution_schema(writer)
        gateway = BingXGateway(ExecutionConfig())
        oms = OrderManagementSystem(writer=writer, gateway=gateway, single_intraday_slot=True)
        other = replace(_plan("15m"), symbol="ETH/USDT:USDT", plan_id="other")

        async def recheck() -> tuple[float, str]:
            await asyncio.sleep(0)
            _reserve(writer, other, gateway.account_id, "QUEUED", 0)
            return 1.0, "OK"

        result = asyncio.run(oms.execute_plan(plan=_plan(), recheck_before_send=recheck))
        assert result == OrderStatus.REJECTED
        assert writer.fetchone("SELECT 1 FROM orders WHERE plan_id='plan'") is None


def test_intraday_single_slot_toggle_controls_concurrent_symbols(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with DBWriter(tmp_path / "execution.db") as writer:
        ensure_execution_schema(writer)
        gateway = BingXGateway(ExecutionConfig())
        monkeypatch.setattr(gateway, "ensure_leverage", AsyncMock())
        other = replace(_plan("15m"), symbol="ETH/USDT:USDT", plan_id="other")
        _reserve(writer, other, gateway.account_id, "WORKING", 0)

        async def recheck() -> tuple[float, str]:
            return 1.0, "OK"

        oms_strict = OrderManagementSystem(
            writer=writer, gateway=gateway, single_intraday_slot=True
        )
        assert asyncio.run(oms_strict.execute_plan(plan=_plan(), recheck_before_send=recheck)) == (
            OrderStatus.REJECTED
        )

        oms_open = OrderManagementSystem(writer=writer, gateway=gateway, single_intraday_slot=False)
        result = asyncio.run(oms_open.execute_plan(plan=_plan(), recheck_before_send=recheck))
        assert result != OrderStatus.REJECTED
        assert writer.fetchone("SELECT 1 FROM orders WHERE plan_id='plan'") is not None


def test_late_fill_on_cancelled_entry_reserves_slot(tmp_path: Path) -> None:
    with DBWriter(tmp_path / "execution.db") as writer:
        ensure_execution_schema(writer)
        plan = _plan()
        _reserve(writer, plan, "A", "CANCELLED", 0)
        assert not intraday_occupied(writer, account_id="A", mode="LIVE")
        writer.execute(
            """INSERT INTO fills(fill_id,account_id,client_order_id,symbol,
            side,price,amount,fee,ts_ms) VALUES ('f','A','entry',?,'BUY',100,1,0,3)""",
            (plan.symbol,),
        )
        assert intraday_occupied(writer, account_id="A", mode="LIVE")


def test_oms_blocks_historical_plans_before_quote(tmp_path: Path) -> None:
    with DBWriter(tmp_path / "execution.db") as writer:
        ensure_execution_schema(writer)
        oms = OrderManagementSystem(writer=writer, gateway=BingXGateway(ExecutionConfig()))

        async def unexpected_quote() -> tuple[float, str]:
            raise AssertionError("Historical plan reached quote lookup")

        for plan in (
            replace(_plan(), meta_json="{}"),
            replace(_plan(), strategy="peak_dump_strategy"),
        ):
            assert (
                asyncio.run(oms.execute_plan(plan=plan, recheck_before_send=unexpected_quote))
                == OrderStatus.REJECTED
            )
        assert writer.fetchone("SELECT 1 FROM orders") is None


def test_exact_one_percent_stop_survives_tick_rounding() -> None:
    now = 1_000_000
    res = evaluate_pre_trade_risk(
        plan=replace(_plan(), entry_price=50, sl_price=49.5, tp_price=52),
        quote=BingXQuote(50.1, 50.2, 50.15, now, now),
        free_balance_usdt=1000,
        open_positions_count=0,
        open_exposure_usdt=0,
        has_symbol_position=False,
        min_qty=0.01,
        min_notional=5,
        cfg=ExecutionConfig(kill_switch=False, risk_pct=0.05),
        tradable_on_bingx=True,
        now_ms=now,
        live_volume_24h_usdt=10_000_000.0,
        live_ticker_ts_ms=now,
        tick_size=0.1,
    )
    assert res.approved


def test_retry_released_claim_and_cancel_persistent_entry(tmp_path: Path) -> None:
    from pt_platform.config import DatabasePaths, PlatformConfig
    from pt_platform.execution.service import ExecutorService
    from tests.test_wave4_oms_hardening import _StubGateway

    paths = DatabasePaths(
        tmp_path / "market.db", tmp_path / "execution.db", tmp_path / "delivery.db"
    )
    with DBWriter(paths.market_db) as market:
        import time

        market.execute(
            """CREATE TABLE collector_health (id INTEGER PRIMARY KEY, updated_at_ms INT,
               backfill_complete INT, degraded INT, pending_evaluations INT)"""
        )
        market.execute(
            "INSERT INTO collector_health VALUES (1, ?, 1, 0, 0)", (int(time.time() * 1000),)
        )
        market.execute("CREATE TABLE signal_outcomes(plan_id TEXT PRIMARY KEY, status TEXT)")
        market.execute("INSERT INTO signal_outcomes VALUES ('plan', 'PENDING')")
        service = ExecutorService(PlatformConfig(base_dir=tmp_path, dbs=paths))
        writer = service._writer
        account = service._gw.account_id
        gateway = _StubGateway()
        gateway.account_id = account
        oms = OrderManagementSystem(writer=writer, gateway=gateway)
        plan = replace(_plan(), expires_at_ms=0)
        try:
            _reserve(writer, replace(plan, plan_id="busy", symbol="ETH"), account, "WORKING", 0)
            assert service._claim_plan(plan.plan_id)
            service._finish_plan(plan.plan_id, "REJECTED", "INTRADAY_SLOT_OCCUPIED")
            assert writer.fetchone("SELECT 1 FROM consumed_plans") is None
            assert not service._claim_plan(plan.plan_id)
            writer.execute("DELETE FROM orders WHERE plan_id='busy'")
            service._retry_at[plan.plan_id] = 0
            assert service._claim_plan(plan.plan_id)

            async def recheck() -> tuple[float, str]:
                return 1.0, "OK"

            asyncio.run(oms.execute_plan(plan=plan, recheck_before_send=recheck))
            assert writer.fetchone("SELECT 1 FROM orders WHERE plan_id='plan'") is not None
            writer.execute("UPDATE orders SET status='WORKING', exchange_order_id='e'")
            service._finish_plan(plan.plan_id, "REJECTED", "INTRADAY_SLOT_OCCUPIED")
            assert not service._claim_plan(plan.plan_id)
            assert not service._cancelled_entry_plans()
            market.execute("UPDATE signal_outcomes SET status='CANCELLED_BEFORE_FILL'")
            asyncio.run(oms.poll_and_expire_orders(service._cancelled_entry_plans()))
            assert gateway.cancelled == ["e"]
        finally:
            writer.close()
            service._market_pool.close()
            asyncio.run(service._gw.close())
