"""Track 2 Red-Team regression tests: BingX gateway, OMS, protection, TP1, risk, and store."""

from __future__ import annotations

import asyncio
from dataclasses import replace
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, Mock

import ccxt
import pytest

from pt_platform.config import ExecutionConfig
from pt_platform.core.types import OrderState, OrderStatus
from pt_platform.execution.bingx_gateway import (
    BingXGateway,
    GatewayErrorKind,
    classify_ccxt_error,
)
from pt_platform.execution.fifo import reconstruct_trades_pnl_from_fills
from pt_platform.execution.oms import OrderManagementSystem
from pt_platform.execution.protection import inspect_coverage
from pt_platform.execution.risk import BingXQuote, evaluate_pre_trade_risk
from pt_platform.execution.service import ExecutorService
from pt_platform.storage.db import DBWriter
from pt_platform.storage.execution_store import (
    ensure_execution_schema,
    insert_queued_order,
    list_protection_pending_entries,
    position_direction_and_side,
    record_closed_trade_conn,
    record_fill,
    update_order_status,
    upsert_order_conn,
)
from tests.test_executor_service import _now, _plan, _publish, service
from tests.test_wave4_oms_hardening import _seed_entry, _StubGateway

_ = service  # pytest fixture import


def test_fetch_quote_separates_http_date_from_mark_timestamp() -> None:
    gw = BingXGateway(ExecutionConfig())

    async def run() -> None:
        try:
            async def fake_ticker(_sym: str) -> dict[str, Any]:
                gw._ex.last_response_headers = {"Date": "Wed, 15 Nov 2023 00:00:00 GMT"}
                return {"bid": 101.0, "ask": 102.0, "timestamp": 1_700_000_000_000}

            async def fake_mark_with_hdr(_sym: str) -> dict[str, Any]:
                gw._ex.last_response_headers = {"Date": "Tue, 14 Nov 2023 22:13:20 GMT"}
                return {
                    "markPrice": 101.5,
                    "timestamp": None,
                    "info": {"updateTime": 1_699_996_800_000},
                }

            gw._ex.fetch_ticker = AsyncMock(side_effect=fake_ticker)
            gw._ex.fetch_mark_price = AsyncMock(side_effect=fake_mark_with_hdr)
            detail = await gw.fetch_quote_detail("BTC/USDT:USDT")
            assert (
                detail.bid,
                detail.ask,
                detail.mark,
                detail.ts_ms,
                detail.quote_ts_ms,
                detail.response_ts_ms,
            ) == (101.0, 102.0, 101.5, 1_700_000_000_000, 0, 1_700_000_000_000)

            bid, ask, mark, ts, mark_ts = await gw.fetch_quote("BTC/USDT:USDT")
            assert (bid, ask, mark, ts, mark_ts) == (
                101.0, 102.0, 101.5, 1_700_000_000_000, 0
            )
            # Entry admission rejects missing source mark timestamp even with fresh HTTP Date.
            ev = evaluate_pre_trade_risk(
                plan=_plan(),
                quote=BingXQuote(bid, ask, mark, ts, mark_ts),
                free_balance_usdt=1000.0,
                open_positions_count=0,
                open_exposure_usdt=0.0,
                has_symbol_position=False,
                min_qty=0.01,
                min_notional=5.0,
                cfg=ExecutionConfig(kill_switch=False),
                tradable_on_bingx=True,
                now_ms=1_700_000_000_000,
                live_volume_24h_usdt=10_000_000.0,
                live_ticker_ts_ms=1_700_000_000_000,
            )
            assert not ev.approved and ev.reason == "MISSING_BINGX_MARK_TIMESTAMP"

            # When fetch_mark_price returns NO headers, prior ticker Date header must NOT leak
            async def fake_mark_no_hdr(_sym: str) -> dict[str, Any]:
                return {"markPrice": 101.5, "info": {}}

            gw._ex.fetch_mark_price = AsyncMock(side_effect=fake_mark_no_hdr)
            detail2 = await gw.fetch_quote_detail("BTC/USDT:USDT")
            assert detail2.ts_ms == 1_700_000_000_000
            assert detail2.quote_ts_ms == 0
            assert detail2.response_ts_ms == 0
        finally:
            await gw.close()

    asyncio.run(run())


def test_fetch_my_trades_includes_fills_ahead_of_local_clock_within_skew() -> None:
    gw = BingXGateway(ExecutionConfig())

    async def run() -> None:
        try:
            gw._ex.milliseconds = Mock(return_value=100_000)
            gw._ex.fetch_my_trades = AsyncMock(
                return_value=[{"id": "f1", "timestamp": 100_500, "amount": 1.0}]
            )
            rows = await gw.fetch_my_trades("BTC/USDT:USDT", since=99_000)
            assert [r["id"] for r in rows] == ["f1"]
        finally:
            await gw.close()

    asyncio.run(run())


def test_listen_key_keepalive_updates_last_authenticated_time() -> None:
    gw = BingXGateway(ExecutionConfig())

    async def run() -> None:
        try:
            gw._ex.options["listenKey"] = "lk_1"
            gw._ex.options["lastAuthenticatedTime"] = 1_000
            gw._ex.milliseconds = Mock(return_value=1_501_000)
            gw._ex.userAuthPrivatePutUserDataStream = AsyncMock(return_value={})
            scheduled: list[tuple[int, Any]] = []
            gw._ex.delay = lambda ms, fn, *_args: scheduled.append((ms, fn))
            await gw._ex.keep_alive_listen_key()
            assert gw._ex.options["lastAuthenticatedTime"] == 1_501_000
            assert scheduled and scheduled[0][0] == 750_000
            # With a large refresh interval (e.g. 2h), delay is capped to 30m (1_800_000 ms)
            gw._ex.options["listenKeyRefreshRate"] = 7_200_000
            await gw._ex.keep_alive_listen_key()
            assert scheduled[-1][0] == 1_800_000
            # Error path resets auth state and must NOT instantiate empty spot/inverse clients
            gw._ex.clients.clear()
            gw._ex.userAuthPrivatePutUserDataStream = AsyncMock(
                side_effect=ccxt.NetworkError("timeout")
            )
            await gw._ex.keep_alive_listen_key()
            assert gw._ex.clients == {}
            assert gw._ex.options["listenKey"] is None
            assert gw._ex.options["lastAuthenticatedTime"] == 0
        finally:
            await gw.close()

    asyncio.run(run())


def test_duplicate_order_id_classified_as_in_flight() -> None:
    assert classify_ccxt_error(ccxt.DuplicateOrderId("101481")) == GatewayErrorKind.IN_FLIGHT


def test_in_flight_order_not_hijacked_by_external_stub_row(tmp_path: Path) -> None:
    with DBWriter(tmp_path / "execution.db") as w:
        ensure_execution_schema(w)
        gw = _StubGateway()
        oms = OrderManagementSystem(writer=w, gateway=gw)
        insert_queued_order(
            w,
            OrderState(
                client_order_id="pt_abc_entry",
                exchange_order_id=None,
                plan_id="p_hijack",
                symbol="ETH/USDT:USDT",
                side="BUY",
                order_type="LIMIT",
                status=OrderStatus.IN_FLIGHT,
                price=3000.0,
                amount=1.0,
                filled=0.0,
                avg_price=None,
                sl_price=2900.0,
                tp_price=3300.0,
                created_at_ms=1000,
                updated_at_ms=1000,
                owner="BOT",
                role="ENTRY",
                account_id="test_acc",
                mode="LIVE",
            ),
        )
        # WS/openOrders arrives with empty clientOrderId -> creates external stub with ex_id="ex1"
        with w.transaction() as conn:
            upsert_order_conn(
                conn,
                {
                    "id": "ex1",
                    "symbol": "ETH/USDT:USDT",
                    "side": "buy",
                    "type": "limit",
                    "status": "closed",
                    "amount": 1.0,
                    "filled": 1.0,
                    "price": 3000.0,
                    "clientOrderId": "",
                },
                account_id="test_acc",
                mode="LIVE",
                now_ms=1500,
            )
        # resolve_non_terminal_orders fetches by clientOrderId; response omits clientOrderId
        gw.fetch_order_by_client_id = AsyncMock(
            return_value={
                "id": "ex1",
                "symbol": "ETH/USDT:USDT",
                "side": "buy",
                "type": "limit",
                "status": "closed",
                "amount": 1.0,
                "filled": 1.0,
                "price": 3000.0,
            }
        )
        asyncio.run(oms.resolve_non_terminal_orders())
        bot_rows = w.fetchall(
            "SELECT client_order_id, exchange_order_id, owner, status FROM orders"
        )
        assert [tuple(r) for r in bot_rows] == [("pt_abc_entry", "ex1", "BOT", "FILLED")]


def test_process_tp1_recovers_fill_without_client_order_id_and_falls_back_on_be_retrace(
    tmp_path: Path,
) -> None:
    with DBWriter(tmp_path / "execution.db") as w:
        ensure_execution_schema(w)
        _seed_entry(w)
        gw = _StubGateway()
        oms = OrderManagementSystem(writer=w, gateway=gw, enable_tp1_breakeven=True)
        symbol = "ETH/USDT:USDT"
        w.execute("UPDATE orders SET tp1_price=3150, avg_price=3000, protection_pending=0")
        # Real BingX fill has NO client_order_id
        record_fill(
            w,
            fill_id="tp1_f",
            client_order_id=None,
            exchange_order_id="tp1_ex",
            symbol=symbol,
            account_id="test_acc",
            mode="LIVE",
            side="SELL",
            price=3200.0,
            amount=0.5,
            fee=0.0,
            fee_currency="USDT",
            ts_ms=20,
        )
        gw.fetch_order_by_client_id = AsyncMock(
            return_value={"id": "tp1_ex", "symbol": symbol, "status": "closed", "filled": 0.5}
        )
        gw.positions = [
            {"symbol": symbol, "side": "long", "contracts": 0.5, "markPrice": 3050.0}
        ]
        oms.handle_ws_positions(gw.positions)
        orig_place = gw.place_protection_order

        async def reject_be(**kw: Any) -> dict[str, Any]:
            if kw["kind"] == "STOP_MARKET" and kw["trigger_price"] == 3009.0:
                raise ccxt.InvalidOrder("would trigger immediately")
            return await orig_place(**kw)

        gw.place_protection_order = reject_be
        asyncio.run(oms.process_tp1())
        assert gw.emergency_closed == []
        row = w.fetchone("SELECT tp1_sent, sl_price FROM orders WHERE role='ENTRY'")
        assert row is not None and (int(row["tp1_sent"]), float(row["sl_price"])) == (1, 2900.0)
        assert sorted((o["amount"], o["stopPrice"]) for o in gw.open_orders) == [
            (0.5, 2900.0),
            (0.5, 3300.0),
        ]


def test_verify_protection_persists_attached_sl_tp_as_bot_and_handles_cancel_failure_safely(
    tmp_path: Path,
) -> None:
    with DBWriter(tmp_path / "execution.db") as w:
        ensure_execution_schema(w)
        _seed_entry(w)
        gw = _StubGateway()
        oms = OrderManagementSystem(writer=w, gateway=gw)
        sym = "ETH/USDT:USDT"
        gw.positions = [{"symbol": sym, "side": "long", "contracts": 1.0, "markPrice": 3050.0}]
        gw.open_orders = [
            {
                "id": "att_sl",
                "symbol": sym,
                "side": "sell",
                "type": "stop_market",
                "status": "open",
                "amount": 1.0,
                "remaining": 1.0,
                "stopPrice": 2900.0,
                "reduceOnly": True,
                "info": {
                    "orderId": "att_sl",
                    "triggerOrderId": "oid",
                    "type": "STOP_MARKET",
                    "stopPrice": "2900.0",
                    "positionSide": "BOTH",
                    "reduceOnly": True,
                    "workingType": "MARK_PRICE",
                },
            },
            {
                "id": "att_tp",
                "symbol": sym,
                "side": "sell",
                "type": "take_profit_market",
                "status": "open",
                "amount": 1.0,
                "remaining": 1.0,
                "stopPrice": 3300.0,
                "reduceOnly": True,
                "info": {
                    "orderId": "att_tp",
                    "triggerOrderId": "oid",
                    "type": "TAKE_PROFIT_MARKET",
                    "stopPrice": "3300.0",
                    "positionSide": "BOTH",
                    "reduceOnly": True,
                    "workingType": "MARK_PRICE",
                },
            },
        ]
        assert asyncio.run(
            oms.verify_or_repair_protection(
                symbol=sym,
                direction="LONG",
                expected_qty=1.0,
                sl_price=2900.0,
                tp_price=3300.0,
                plan_id="plan_eth_1",
                entry_coid="entry",
            )
        )
        # Attached SL fill must now be attributed to BOT, not EXTERNAL
        record_fill(
            w,
            fill_id="sl_fill",
            client_order_id=None,
            exchange_order_id="att_sl",
            symbol=sym,
            side="SELL",
            price=2900.0,
            amount=1.0,
            fee=0.0,
            fee_currency="USDT",
            ts_ms=50,
            account_id="test_acc",
            mode="LIVE",
            position_side="BOTH",
        )
        assert reconstruct_trades_pnl_from_fills(w, sym, account_id="test_acc") == 1
        pnl_row = w.fetchone("SELECT close_origin FROM trades_pnl")
        assert pnl_row is not None and pnl_row["close_origin"] == "BOT"

        # Cancel failure on SL replacement must enter emergency close guard (not escape)
        gw.open_orders[0]["stopPrice"] = 2850.0
        gw.open_orders[0]["info"]["stopPrice"] = "2850.0"

        async def fail_cancel(order_id: str, symbol: str) -> dict[str, Any]:
            raise ccxt.NetworkError(f"cancel failed {order_id} {symbol}")

        gw.cancel_order = fail_cancel
        ok = asyncio.run(
            oms.verify_or_repair_protection(
                symbol=sym,
                direction="LONG",
                expected_qty=1.0,
                sl_price=2900.0,
                tp_price=3300.0,
                plan_id="plan_eth_1",
                entry_coid="entry",
            )
        )
        assert ok is False


def test_malformed_exchange_payloads_do_not_crash_oms_or_store(tmp_path: Path) -> None:
    assert position_direction_and_side({"symbol": "S", "contracts": ""}, hedged=False)[2] == 0.0
    assert position_direction_and_side({"symbol": "S", "contracts": "NaN"}, hedged=False)[2] == 0.0
    assert position_direction_and_side({"symbol": "S", "contracts": "inf"}, hedged=False)[2] == 0.0

    with DBWriter(tmp_path / "execution.db") as w:
        ensure_execution_schema(w)
        gw = _StubGateway()
        oms = OrderManagementSystem(writer=w, gateway=gw)
        oms.handle_ws_positions(
            [
                {
                    "symbol": "BTC/USDT:USDT",
                    "side": "long",
                    "contracts": "1.0",
                    "entryPrice": "NaN",
                    "unrealizedPnl": "",
                    "leverage": "20X",
                    "timestamp": 1000,
                }
            ]
        )
        with w.transaction() as conn:
            upsert_order_conn(
                conn,
                {
                    "id": "o1",
                    "symbol": "BTC/USDT:USDT",
                    "side": "buy",
                    "amount": "NaN",
                    "filled": "",
                    "price": "",
                    "average": "inf",
                    "info": "bad_info",
                },
                account_id="test_acc",
                mode="LIVE",
                now_ms=1000,
            )
        # Non-dict fee/info in sync_recent_fills must not raise AttributeError
        gw.fetch_my_trades = AsyncMock(
            return_value=[{"id": "t1", "order": "o1", "info": "bad", "fee": "bad"}]
        )
        asyncio.run(oms.sync_recent_fills("BTC/USDT:USDT"))
        assert "BTC/USDT:USDT" in oms.fill_gaps

        # Malformed tp1_price in meta_json must not leave orphaned QUEUED order
        plan = replace(
            _plan(),
            plan_id="bad_tp1",
            meta_json='{"policy_version":"profile-2026","setup_type":"PURE_BASE",'
            '"setup_class":"AUTO_LIMIT","entry_origin":"FRVP_POC",'
            '"target_source":"SAME_TF_POC","risk_scale":0.5,"tp1_price":""}',
        )
        gw.create_entry_order = AsyncMock(
            return_value={"id": "ex_tp1", "status": "open", "amount": 1.0, "filled": 0.0}
        )
        status = asyncio.run(
            oms.execute_plan(plan=plan, recheck_before_send=AsyncMock(return_value=(1.0, "")))
        )
        assert status == OrderStatus.WORKING


def test_risk_sl_rounds_outward_and_step_size_uses_decimal(service: ExecutorService) -> None:
    cfg = ExecutionConfig(kill_switch=False, risk_usdt=25.0, risk_pct=0.01)
    long_plan = replace(_plan(), entry_price=1.05, sl_price=0.986, tp_price=1.30)
    now = _now()
    quote = BingXQuote(bid=1.06, ask=1.061, mark=1.0605, ts_ms=now, mark_ts_ms=now)
    ev = evaluate_pre_trade_risk(
        plan=long_plan,
        quote=quote,
        free_balance_usdt=1000.0,
        open_positions_count=0,
        open_exposure_usdt=0.0,
        has_symbol_position=False,
        min_qty=1.0,
        min_notional=5.0,
        cfg=cfg,
        tradable_on_bingx=True,
        now_ms=now,
        live_volume_24h_usdt=10_000_000.0,
        live_ticker_ts_ms=now,
        tick_size=0.01,
        step_size=1.0,
    )
    assert ev.approved is True
    # Risk dist MUST use floored SL 0.98 (dist=0.07), NOT nearest 0.99 (dist=0.06)
    assert ev.amount == pytest.approx(70.0, abs=1.0)
    assert ev.amount * 0.07 <= ev.risk_usdt

    # Decimal step_size floor: 5 * 1e-6 must equal exact 5e-6, not 4.9999999999999996e-6
    micro_plan = replace(_plan(), entry_price=2000000.0, sl_price=1900000.0, tp_price=2300000.0)
    micro_quote = BingXQuote(
        bid=2050000.0, ask=2051000.0, mark=2050500.0, ts_ms=now, mark_ts_ms=now
    )
    ev2 = evaluate_pre_trade_risk(
        plan=micro_plan,
        quote=micro_quote,
        free_balance_usdt=1000.0,
        open_positions_count=0,
        open_exposure_usdt=0.0,
        has_symbol_position=False,
        min_qty=1e-6,
        min_notional=5.0,
        cfg=replace(cfg, risk_usdt=1.04),
        tradable_on_bingx=True,
        now_ms=now,
        live_volume_24h_usdt=10_000_000.0,
        live_ticker_ts_ms=now,
        tick_size=0.1,
        step_size=1e-6,
    )
    assert ev2.approved is True
    # Ensure exact representation without binary float under-rounding
    assert str(ev2.amount) == "5e-06" or ev2.amount == 5e-6
    # Verify ExecutorService does not round SL inward via format_price
    service._gw.market_rules = Mock(return_value=(1.0, 1.0, 0.01, 5.0))
    service._gw.format_price = Mock(side_effect=lambda _s, p: round(p, 2))
    service._gw.ensure_leverage = AsyncMock()
    service._gw.fetch_quote = AsyncMock(
        return_value=(1.06, 1.061, 1.0605, _now(), _now())
    )
    service._gw.create_entry_order = AsyncMock(
        return_value={"id": "e1", "status": "open", "amount": 70.0, "filled": 0.0}
    )
    row = _publish(service, replace(long_plan, expires_at_ms=0))
    asyncio.run(service._process_single_plan(row))
    call_kw = service._gw.create_entry_order.call_args.kwargs
    assert call_kw["sl_price"] == 0.98


def test_watch_balance_triggers_rest_refresh_instead_of_wallet_balance_overwrite(
    service: ExecutorService,
) -> None:
    service._free_balance_usdt = 100.0
    service._balance_updated_ms = 1_000
    calls = 0

    async def fake_watch() -> dict[str, Any]:
        nonlocal calls
        calls += 1
        if calls == 1:
            return {
                "free": {"USDT": 9999.0},
                "info": [{"a": "USDT", "wb": "9999.0", "cw": "9999.0", "bc": "0"}],
            }
        service.request_stop()
        return {}

    service._gw.watch_balance = fake_watch
    service._gw.fetch_free_balance_usdt = AsyncMock(return_value=123.45)
    asyncio.run(service._watch_balance_loop())
    assert service._free_balance_usdt == 123.45


def test_zero_filled_closed_entry_keeps_protection_pending_and_status_monotonic(
    tmp_path: Path,
) -> None:
    with DBWriter(tmp_path / "execution.db") as w:
        ensure_execution_schema(w)
        insert_queued_order(
            w,
            OrderState(
                client_order_id="c0",
                exchange_order_id="ex0",
                plan_id="p0",
                symbol="BTC/USDT:USDT",
                side="BUY",
                order_type="LIMIT",
                status=OrderStatus.WORKING,
                price=100.0,
                amount=1.0,
                filled=0.0,
                avg_price=None,
                sl_price=95.0,
                tp_price=115.0,
                created_at_ms=100,
                updated_at_ms=100,
                owner="BOT",
                role="ENTRY",
                account_id="test_acc",
                mode="LIVE",
            ),
        )
        with w.transaction() as conn:
            upsert_order_conn(
                conn,
                {
                    "id": "ex0",
                    "clientOrderId": "c0",
                    "symbol": "BTC/USDT:USDT",
                    "side": "buy",
                    "status": "closed",
                    "amount": 1.0,
                    "filled": 0.0,
                },
                account_id="test_acc",
                mode="LIVE",
                now_ms=200,
            )
        pending = list_protection_pending_entries(w, account_id="test_acc", mode="LIVE")
        assert len(pending) == 1
        assert pending[0]["client_order_id"] == "c0"

        # Status must NEVER downgrade from FILLED to IN_FLIGHT
        update_order_status(
            w,
            account_id="test_acc",
            mode="LIVE",
            symbol="BTC/USDT:USDT",
            position_side="BOTH",
            client_order_id="c0",
            status=OrderStatus.IN_FLIGHT,
            now_ms=300,
            raw_error="transient",
        )
        st = w.fetchone("SELECT status FROM orders WHERE client_order_id='c0'")
        assert st is not None and st["status"] == "FILLED"


def test_compute_reserved_risk_subtracts_closed_trades_no_phantom_lockout(tmp_path: Path) -> None:
    with DBWriter(tmp_path / "execution.db") as w:
        ensure_execution_schema(w)
        now = _now()
        insert_queued_order(
            w,
            OrderState(
                client_order_id="c_done",
                exchange_order_id="ex_done",
                plan_id="p_done",
                symbol="SOL/USDT:USDT",
                side="BUY",
                order_type="LIMIT",
                status=OrderStatus.FILLED,
                price=100.0,
                amount=2.0,
                filled=2.0,
                avg_price=100.0,
                sl_price=95.0,
                tp_price=115.0,
                created_at_ms=now - 10_000,
                updated_at_ms=now - 5_000,
                owner="BOT",
                role="ENTRY",
                account_id="test_acc",
                mode="LIVE",
            ),
        )
        with w.transaction() as conn:
            record_closed_trade_conn(
                conn,
                trade_id="t_done",
                plan_id="p_done",
                symbol="SOL/USDT:USDT",
                side="LONG",
                entry_price=100.0,
                exit_price=105.0,
                amount=2.0,
                fee_total=0.1,
                opened_at_ms=now - 9_000,
                closed_at_ms=now - 1_000,
                account_id="test_acc",
                mode="LIVE",
            )
        oms = OrderManagementSystem(writer=w, gateway=_StubGateway())
        known, slots, exposure, conflict = oms.compute_reserved_risk(
            symbol="SOL/USDT:USDT", target_pos_side="BOTH", quote_mark=105.0
        )
        assert (known, slots, exposure, conflict) == (True, 0, 0.0, False)


def test_protection_ignores_zero_string_stop_price_fallback() -> None:
    cov = inspect_coverage(
        [
            {
                "id": "sl1",
                "symbol": "BTC/USDT:USDT",
                "side": "sell",
                "type": "stop_market",
                "status": "open",
                "amount": 1.0,
                "remaining": 1.0,
                "stopLossPrice": 98.0,
                "reduceOnly": True,
                "info": {
                    "orderId": "sl1",
                    "type": "STOP_MARKET",
                    "stopPrice": "0",
                    "positionSide": "BOTH",
                    "reduceOnly": True,
                    "workingType": "MARK_PRICE",
                },
            }
        ],
        symbol="BTC/USDT:USDT",
        position_side="BOTH",
        close_side="sell",
        kind="STOP_MARKET",
        price=98.0,
        qty=1.0,
        known_ids={"sl1"},
        entry_ids=set(),
    )
    assert cov.valid is True


def test_transient_exchange_error_and_kill_switch_do_not_permanently_consume_plan(
    service: ExecutorService,
) -> None:
    row = _publish(service, replace(_plan(), plan_id="p_tmp", expires_at_ms=0))
    service._gw.fetch_quote = AsyncMock(side_effect=ccxt.OperationFailed("100500"))
    asyncio.run(service._process_single_plan(row))
    assert service._writer.fetchone("SELECT 1 FROM consumed_plans WHERE plan_id='p_tmp'") is None

    service._retry_at.clear()
    service._cfg = replace(
        service._cfg, execution=replace(service._cfg.execution, kill_switch=True)
    )
    asyncio.run(service._process_single_plan(row))
    assert service._writer.fetchone("SELECT 1 FROM consumed_plans WHERE plan_id='p_tmp'") is None


def test_fetch_quote_detail_isolates_headers_across_concurrent_rest_calls() -> None:
    gw = BingXGateway(ExecutionConfig())

    async def run() -> None:
        try:
            async def fake_ticker(_sym: str) -> dict[str, Any]:
                return {"bid": 100.0, "ask": 101.0, "timestamp": 1_700_000_000_000}

            async def slow_mark(_sym: str) -> dict[str, Any]:
                gw._ex.on_rest_response(
                    200, "OK", "mark", "GET",
                    {"Date": "Wed, 15 Nov 2023 00:00:00 GMT"}, "{}", {}, None,
                )
                await asyncio.sleep(0.01)
                gw._ex.last_response_headers = {"Date": "Thu, 16 Nov 2023 00:00:00 GMT"}
                return {"markPrice": 100.5, "timestamp": 1_700_000_000_000, "info": {}}

            gw._ex.fetch_ticker = AsyncMock(side_effect=fake_ticker)
            gw._ex.fetch_mark_price = AsyncMock(side_effect=slow_mark)
            snap = await gw.fetch_quote_detail("BTC/USDT:USDT")
            assert snap.quote_ts_ms == 1_700_000_000_000
            assert snap.response_ts_ms == 1_700_006_400_000
        finally:
            await gw.close()

    asyncio.run(run())
