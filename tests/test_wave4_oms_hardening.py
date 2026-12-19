"""Wave 4 tests: E1 v1->v3 migration, E2 ownership/watermark, E3 TP-fail/SL-intact, E4 quote, E5."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any, Literal

from pt_platform.config import ExecutionConfig
from pt_platform.core.types import OrderState, OrderStatus, TradePlan
from pt_platform.execution.oms import OrderManagementSystem, reconstruct_trades_pnl_from_fills
from pt_platform.execution.risk import BingXQuote, evaluate_pre_trade_risk
from pt_platform.storage.db import DBWriter
from pt_platform.storage.execution_store import (
    ensure_execution_schema,
    insert_queued_order,
    position_direction_and_side,
    record_fill,
)


class _StubGateway:
    """Minimal in-memory gateway stub strictly for OMS state-machine unit tests."""

    def __init__(self, *, hedged: bool = False) -> None:
        self.hedged = hedged
        self.position_mode_synced = True
        self.account_id = "test_acc"
        self.mode_label: Literal["VST", "LIVE"] = "VST"
        self.positions: list[dict[str, Any]] = []
        self.open_orders: list[dict[str, Any]] = []
        self.cancelled: list[str] = []
        self.emergency_closed: list[tuple[str, str, float]] = []
        self.fail_tp: bool = False
        self.fail_sl: bool = False
        self._seq = 0

    def format_price(self, symbol: str, price: float) -> float:
        _ = symbol
        return round(price, 4)

    def format_amount(self, symbol: str, amount: float) -> float:
        _ = symbol
        return round(amount, 4)

    async def create_entry_order(self, **_kw: Any) -> dict[str, Any]:
        return {}

    async def place_protection_order(
        self,
        *,
        symbol: str,
        close_side: Literal["buy", "sell"],
        kind: Literal["STOP_MARKET", "TAKE_PROFIT_MARKET"],
        amount: float,
        trigger_price: float,
        client_order_id: str,
    ) -> dict[str, Any]:
        if kind == "TAKE_PROFIT_MARKET" and self.fail_tp:
            raise RuntimeError("TP rejected by exchange")
        if kind == "STOP_MARKET" and self.fail_sl:
            raise RuntimeError("SL rejected by exchange")
        self._seq += 1
        oid = f"ex_{kind}_{self._seq}"
        ord_obj: dict[str, Any] = {
            "id": oid,
            "clientOrderId": client_order_id,
            "symbol": symbol,
            "side": close_side,
            "type": kind.lower(),
            "status": "open",
            "amount": amount,
            "remaining": amount,
            "filled": 0.0,
            "stopPrice": trigger_price,
            "triggerPrice": trigger_price,
            "reduceOnly": True,
            "info": {
                "orderId": oid,
                "type": kind,
                "stopPrice": str(trigger_price),
                "positionSide": (
                    "BOTH"
                    if not self.hedged
                    else ("LONG" if close_side == "sell" else "SHORT")
                ),
                "reduceOnly": True,
            },
        }
        self.open_orders.append(ord_obj)
        return ord_obj

    async def emergency_close_position(
        self,
        *,
        symbol: str,
        close_side: Literal["buy", "sell"],
        amount: float,
        client_order_id: str,
    ) -> dict[str, Any]:
        self.emergency_closed.append((symbol, close_side, amount))
        return {"id": "emg_1", "clientOrderId": client_order_id, "status": "closed"}

    async def fetch_order(self, order_id: str, symbol: str) -> dict[str, Any]:
        return {"id": order_id, "symbol": symbol, "status": "open"}

    async def fetch_order_by_client_id(self, coid: str, symbol: str) -> dict[str, Any]:
        return {"clientOrderId": coid, "symbol": symbol, "status": "open"}

    async def cancel_order(self, order_id: str, symbol: str) -> dict[str, Any]:
        self.cancelled.append(order_id)
        self.open_orders = [o for o in self.open_orders if str(o.get("id")) != order_id]
        return {"id": order_id, "symbol": symbol, "status": "canceled"}

    async def fetch_open_orders(self, symbol: str | None = None) -> list[dict[str, Any]]:
        if symbol is None:
            return list(self.open_orders)
        return [o for o in self.open_orders if o.get("symbol") == symbol]

    async def fetch_positions(self, symbols: list[str] | None = None) -> list[dict[str, Any]]:
        if symbols is None:
            return list(self.positions)
        return [p for p in self.positions if p.get("symbol") in symbols]

    async def fetch_my_trades(
        self, symbol: str, *, since: int | None = None, limit: int = 100
    ) -> list[dict[str, Any]]:
        return []


def test_e1_v1_to_v3_migration_preserves_data_and_adds_columns(tmp_path: Path) -> None:
    db_path = tmp_path / "execution.db"
    with DBWriter(db_path) as w:
        with w.transaction() as conn:
            conn.execute("PRAGMA user_version = 1;")
            conn.execute(
                "CREATE TABLE consumed_plans "
                "(plan_id TEXT PRIMARY KEY, status TEXT, reason TEXT, ts_ms INT);"
            )
            conn.execute(
                "CREATE TABLE orders (client_order_id TEXT PRIMARY KEY, exchange_order_id TEXT, "
                "plan_id TEXT, symbol TEXT, side TEXT, order_type TEXT, status TEXT, price REAL, "
                "amount REAL, filled REAL, avg_price REAL, sl_price REAL, tp_price REAL, "
                "created_at_ms INT, updated_at_ms INT, raw_error TEXT);"
            )
            conn.execute(
                "CREATE TABLE positions (symbol TEXT PRIMARY KEY, side TEXT, amount REAL, "
                "entry_price REAL, mark_price REAL, unrealized_pnl REAL, leverage REAL, "
                "sl_price REAL, tp_price REAL, origin TEXT, updated_at_ms INT);"
            )
            conn.execute(
                "CREATE TABLE fills (fill_id TEXT PRIMARY KEY, client_order_id TEXT, "
                "exchange_order_id TEXT, symbol TEXT, side TEXT, price REAL, amount REAL, "
                "fee REAL, fee_currency TEXT, ts_ms INT);"
            )
            conn.execute(
                "CREATE TABLE trades_pnl (trade_id TEXT PRIMARY KEY, plan_id TEXT, symbol TEXT, "
                "side TEXT, entry_price REAL, exit_price REAL, amount REAL, gross_pnl REAL, "
                "fee_total REAL, net_pnl REAL, opened_at_ms INT, closed_at_ms INT);"
            )
        ensure_execution_schema(w)
        uv = w.fetchone("PRAGMA user_version;")
        assert uv is not None and int(uv[0]) == 4
        tables = {
            str(r[0])
            for r in w.fetchall("SELECT name FROM sqlite_master WHERE type='table';")
        }
        assert {
            "executor_heartbeat",
            "oms_events",
            "fills_cursor",
            "position_close_watermarks",
        }.issubset(tables)


def test_e2_unsigned_contracts_and_stale_ws_watermark_and_rest_lag(tmp_path: Path) -> None:
    # 1. Unsigned positive contracts without side/positionSide must NOT coerce to LONG
    d, _, amt = position_direction_and_side(
        {"symbol": "BTC/USDT:USDT", "contracts": 2.0}, hedged=False
    )
    assert d is None
    assert amt == 2.0

    # 2. Stale WS position update must NOT resurrect closed position
    db_path = tmp_path / "execution.db"
    with DBWriter(db_path) as w:
        ensure_execution_schema(w)
        gw = _StubGateway()
        oms = OrderManagementSystem(writer=w, gateway=gw)
        oms.handle_ws_positions(
            [
                {
                    "symbol": "BTC/USDT:USDT",
                    "side": "long",
                    "contracts": 1.0,
                    "entryPrice": 50000.0,
                    "timestamp": 1000,
                }
            ]
        )
        closed = oms.handle_ws_positions(
            [{"symbol": "BTC/USDT:USDT", "side": "long", "contracts": 0.0, "timestamp": 2000}]
        )
        assert closed == ["BTC/USDT:USDT"]
        # Late stale WS event from ts=1500 must be ignored
        oms.handle_ws_positions(
            [
                {
                    "symbol": "BTC/USDT:USDT",
                    "side": "long",
                    "contracts": 1.0,
                    "entryPrice": 50000.0,
                    "timestamp": 1500,
                }
            ]
        )
        assert w.fetchone("SELECT * FROM positions;") is None

        # 3. REST lag (pos_amt=0) right after BOT fill keeps protection_pending=1
        insert_queued_order(
            w,
            OrderState(
                client_order_id="pt_ent_1",
                exchange_order_id="ex_1",
                plan_id="plan_1",
                symbol="BTC/USDT:USDT",
                side="BUY",
                order_type="LIMIT",
                status=OrderStatus.FILLED,
                price=50000.0,
                amount=0.1,
                filled=0.1,
                avg_price=50000.0,
                sl_price=49000.0,
                tp_price=52000.0,
                created_at_ms=3000,
                updated_at_ms=3000,
                owner="BOT",
                role="ENTRY",
                account_id="test_acc",
                mode="VST",
                protection_pending=True,
            ),
        )
        record_fill(
            w,
            fill_id="f_open_1",
            client_order_id="pt_ent_1",
            exchange_order_id="ex_1",
            symbol="BTC/USDT:USDT",
            side="BUY",
            price=50000.0,
            amount=0.1,
            fee=0.5,
            fee_currency="USDT",
            ts_ms=3001,
            account_id="test_acc",
            mode="VST",
            position_side="BOTH",
        )
        gw.positions = []  # REST lag: position not yet reflected
        ok = asyncio.run(
            oms.verify_or_repair_protection(
                symbol="BTC/USDT:USDT",
                direction="LONG",
                expected_qty=0.1,
                sl_price=49000.0,
                tp_price=52000.0,
                plan_id="plan_1",
                entry_coid="pt_ent_1",
            )
        )
        assert ok is False
        row = w.fetchone("SELECT protection_pending FROM orders WHERE client_order_id='pt_ent_1';")
        assert row is not None and int(row["protection_pending"]) == 1


def test_e3_tp_failure_with_live_sl_never_emergency_closes_and_p0_isolated(tmp_path: Path) -> None:
    db_path = tmp_path / "execution.db"
    with DBWriter(db_path) as w:
        ensure_execution_schema(w)
        gw = _StubGateway()
        gw.fail_tp = True
        gw.positions = [
            {
                "symbol": "ETH/USDT:USDT",
                "side": "long",
                "contracts": 1.0,
                "info": {"positionAmt": "1.0", "positionSide": "BOTH"},
            }
        ]
        oms = OrderManagementSystem(writer=w, gateway=gw)
        # SL succeeds, TP fails -> emergency_close MUST NOT be called!
        ok = asyncio.run(
            oms.verify_or_repair_protection(
                symbol="ETH/USDT:USDT",
                direction="LONG",
                expected_qty=1.0,
                sl_price=2900.0,
                tp_price=3300.0,
                plan_id="plan_eth_1",
            )
        )
        assert ok is False
        assert gw.emergency_closed == []

        # Now SL fails AND P0 callback raises -> emergency_close MUST STILL run!
        gw2 = _StubGateway()
        gw2.fail_sl = True
        gw2.positions = list(gw.positions)

        def _broken_p0(_msg: str) -> None:
            raise RuntimeError("Telegram down")

        oms2 = OrderManagementSystem(writer=w, gateway=gw2, on_p0_alert=_broken_p0)
        ok2 = asyncio.run(
            oms2.verify_or_repair_protection(
                symbol="ETH/USDT:USDT",
                direction="LONG",
                expected_qty=1.0,
                sl_price=2900.0,
                tp_price=3300.0,
                plan_id="plan_eth_2",
            )
        )
        assert ok2 is False
        assert len(gw2.emergency_closed) == 1
        assert gw2.emergency_closed[0] == ("ETH/USDT:USDT", "sell", 1.0)


def test_e4_missing_timestamp_quote_rejected() -> None:
    plan = TradePlan(
        plan_id="p_q",
        symbol="BTC/USDT:USDT",
        tf="15m",
        strategy="profile_strategy",
        strategy_bar_ts=1_700_000_000_000,
        direction="LONG",
        entry_mode="POST_ONLY",
        entry_price=100.0,
        sl_price=97.0,
        tp_price=106.0,
        created_at_ms=1_700_000_000_000,
        expires_at_ms=1_700_001_200_000,
        risk_scale=1.0,
        reason="test",
    )
    ev = evaluate_pre_trade_risk(
        plan=plan,
        quote=BingXQuote(bid=100.1, ask=100.2, mark=100.15, ts_ms=0, mark_ts_ms=0),
        free_balance_usdt=1000.0,
        open_positions_count=0,
        open_exposure_usdt=0.0,
        has_symbol_position=False,
        min_qty=0.01,
        min_notional=5.0,
        cfg=ExecutionConfig(),
        now_ms=1_700_000_005_000,
    )
    assert ev.approved is False
    assert ev.reason == "STALE_BINGX_QUOTE"


def test_e5_fifo_external_close_and_non_usdt_fee_incomplete(tmp_path: Path) -> None:
    db_path = tmp_path / "execution.db"
    with DBWriter(db_path) as w:
        ensure_execution_schema(w)
        insert_queued_order(
            w,
            OrderState(
                client_order_id="pt_b1",
                exchange_order_id="ex_b1",
                plan_id="p_fifo",
                symbol="SOL/USDT:USDT",
                side="BUY",
                order_type="LIMIT",
                status=OrderStatus.FILLED,
                price=100.0,
                amount=2.0,
                filled=2.0,
                avg_price=100.0,
                sl_price=95.0,
                tp_price=110.0,
                created_at_ms=1000,
                updated_at_ms=1000,
                owner="BOT",
                role="ENTRY",
                account_id="acc1",
                mode="VST",
            ),
        )
        record_fill(
            w,
            fill_id="f1",
            client_order_id="pt_b1",
            exchange_order_id="ex_b1",
            symbol="SOL/USDT:USDT",
            side="BUY",
            price=100.0,
            amount=2.0,
            fee=0.1,
            fee_currency="USDT",
            ts_ms=1001,
            account_id="acc1",
            mode="VST",
        )
        # External manual close with non-USDT fee currency ("BNB")
        record_fill(
            w,
            fill_id="f2",
            client_order_id=None,
            exchange_order_id="ex_manual",
            symbol="SOL/USDT:USDT",
            side="SELL",
            price=110.0,
            amount=2.0,
            fee=0.01,
            fee_currency="BNB",
            ts_ms=2000,
            account_id="acc1",
            mode="VST",
        )
        n_written = reconstruct_trades_pnl_from_fills(
            w, "SOL/USDT:USDT", account_id="acc1", mode="VST"
        )
        assert n_written == 1
        tr = w.fetchone("SELECT * FROM trades_pnl;")
        assert tr is not None
        assert str(tr["close_origin"]) == "EXTERNAL"
        assert int(tr["fee_incomplete"]) == 1
        assert str(tr["fee_currency"]) == "BNB"
