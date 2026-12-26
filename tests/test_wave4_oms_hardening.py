"""Wave 4 tests: E1 schema migration, E2 ownership/watermark, E3 TP-fail/SL-intact, E4 quote, E5."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any, Literal

from pt_platform.config import ExecutionConfig
from pt_platform.core.types import OrderState, OrderStatus, TradePlan
from pt_platform.execution.fifo import reconstruct_trades_pnl_from_fills
from pt_platform.execution.oms import OrderManagementSystem
from pt_platform.execution.risk import BingXQuote, evaluate_pre_trade_risk
from pt_platform.storage.db import DBWriter
from pt_platform.storage.execution_store import (
    ensure_execution_schema,
    insert_queued_order,
    position_direction_and_side,
    record_fill,
)
from pt_platform.strategies.common import round_tick


class _StubGateway:
    """Minimal in-memory gateway stub strictly for OMS state-machine unit tests."""

    def __init__(self, *, hedged: bool = False) -> None:
        self.hedged = hedged
        self.position_mode_synced = True
        self.account_id = "test_acc"
        self.mode_label: Literal["LIVE"] = "LIVE"
        self.positions: list[dict[str, Any]] = []
        self.open_orders: list[dict[str, Any]] = []
        self.cancelled: list[str] = []
        self.emergency_closed: list[tuple[str, str, float]] = []
        self.fail_tp: bool = False
        self.fail_sl: bool = False
        self.tick_size: float = 0.0
        self._seq = 0

    def format_price(self, symbol: str, price: float) -> float:
        _ = symbol
        if self.tick_size > 0.0:
            return round_tick(price, self.tick_size, mode="nearest")
        return round(price, 4)

    def format_sl_price(
        self, symbol: str, price: float, *, direction: Literal["LONG", "SHORT"]
    ) -> float:
        if self.tick_size > 0.0:
            mode: Literal["floor", "ceil"] = "floor" if direction == "LONG" else "ceil"
            return round_tick(price, self.tick_size, mode=mode)
        return self.format_price(symbol, price)

    def format_be_price(
        self, symbol: str, price: float, *, direction: Literal["LONG", "SHORT"]
    ) -> float:
        if self.tick_size > 0.0:
            mode: Literal["floor", "ceil"] = "ceil" if direction == "LONG" else "floor"
            return round_tick(price, self.tick_size, mode=mode)
        return self.format_price(symbol, price)

    def format_amount(self, symbol: str, amount: float) -> float:
        _ = symbol
        return round(amount, 4)

    def market_rules(self, symbol: str) -> tuple[float, float, float, float]:
        _ = symbol
        return (0.001, 0.001, self.tick_size or 0.01, 5.0)

    async def ensure_leverage(self, symbol: str, leverage: int) -> None:
        _ = (symbol, leverage)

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
                    "BOTH" if not self.hedged else ("LONG" if close_side == "sell" else "SHORT")
                ),
                "reduceOnly": True,
                "workingType": "MARK_PRICE",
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
            conn.execute(
                "INSERT INTO positions VALUES ('S','SHORT',1,100,101,-1,1,102,96,'EXTERNAL',50)"
            )
        ensure_execution_schema(w)
        ensure_execution_schema(w)
        assert [
            r["name"]
            for r in sorted(w.fetchall("PRAGMA table_info(positions)"), key=lambda r: r["pk"])
            if r["pk"]
        ] == ["account_id", "mode", "symbol", "position_side"]
        assert tuple(w.fetchall("SELECT symbol,side,amount,origin FROM positions")[0]) == (
            "S",
            "SHORT",
            1,
            "EXTERNAL",
        )
        uv = w.fetchone("PRAGMA user_version;")
        assert uv is not None and int(uv[0]) == 5
        tables = {
            str(r[0]) for r in w.fetchall("SELECT name FROM sqlite_master WHERE type='table';")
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
                mode="LIVE",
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
            mode="LIVE",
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
        _seed_entry(w)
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
        assert ok is True
        assert gw.emergency_closed == []
        assert asyncio.run(oms.process_protection_pending()) is True
        assert not gw.cancelled
        assert len(gw.open_orders) == 1
        assert w.fetchall("SELECT protection_pending FROM orders WHERE role='ENTRY'")[0][0] == 1
        gw.fail_tp = False
        assert asyncio.run(oms.process_protection_pending()) is True
        assert len(gw.open_orders) == 2
        assert w.fetchall("SELECT protection_pending FROM orders WHERE role='ENTRY'")[0][0] == 0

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
                plan_id="plan_eth_1",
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
        risk_scale=0.5,
        reason="test",
        meta_json=(
            '{"policy_version":"profile-2026","setup_type":"PURE_BASE",'
            '"setup_class":"AUTO_LIMIT","entry_origin":"FRVP_POC",'
            '"target_source":"SAME_TF_POC","risk_scale":0.5}'
        ),
    )
    ev = evaluate_pre_trade_risk(
        plan=plan,
        tradable_on_bingx=True,
        quote=BingXQuote(bid=100.1, ask=100.2, mark=100.15, ts_ms=0, mark_ts_ms=0),
        free_balance_usdt=1000.0,
        open_positions_count=0,
        open_exposure_usdt=0.0,
        has_symbol_position=False,
        min_qty=0.01,
        min_notional=5.0,
        cfg=ExecutionConfig(kill_switch=False),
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
                mode="LIVE",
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
            mode="LIVE",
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
            mode="LIVE",
        )
        n_written = reconstruct_trades_pnl_from_fills(
            w, "SOL/USDT:USDT", account_id="acc1", mode="LIVE"
        )
        assert n_written == 1
        tr = w.fetchone("SELECT * FROM trades_pnl;")
        assert tr is not None
        assert str(tr["close_origin"]) == "EXTERNAL"
        assert int(tr["fee_incomplete"]) == 1
        assert str(tr["fee_currency"]) == "BNB"


def _seed_entry(w: DBWriter) -> None:
    w.execute("""INSERT INTO orders(client_order_id,exchange_order_id,
        account_id,mode,plan_id,symbol,
        side,order_type,status,amount,filled,sl_price,tp_price,
            owner,role,created_at_ms,updated_at_ms,protection_pending)
        VALUES ('entry','oid','test_acc','LIVE','plan_eth_1',
            'ETH/USDT:USDT','BUY','LIMIT','FILLED',1,1,2900,3300,'BOT','ENTRY',1,1,1)""")
    record_fill(
        w,
        fill_id="f",
        client_order_id="entry",
        exchange_order_id="oid",
        symbol="ETH/USDT:USDT",
        account_id="test_acc",
        mode="LIVE",
        side="BUY",
        price=3000,
        amount=1,
        fee=0,
        fee_currency="USDT",
        ts_ms=10,
    )


def test_scoped_fill_ids_and_atomic_dirty(tmp_path: Path) -> None:
    with DBWriter(tmp_path / "execution.db") as w:
        ensure_execution_schema(w)
        for account, mode, ps in [
            ("a", "LIVE", "SHORT"),
            ("a", "LIVE", "LONG"),
            ("a", "ALT", "LONG"),
            ("b", "ALT", "LONG"),
        ]:
            assert record_fill(
                w,
                fill_id="same",
                client_order_id=None,
                exchange_order_id="id",
                symbol="S",
                account_id=account,
                mode=mode,
                position_side=ps,
                side="BUY",
                price=1,
                amount=1,
                fee=0,
                fee_currency="USDT",
                ts_ms=11,
            )
            assert (
                w.fetchall(
                    "SELECT pnl_dirty FROM fills_cursor WHERE account_id=? "
                    "AND mode=? AND symbol='S'",
                    (account, mode),
                )[0][0]
                == 1
            )
        assert w.try_consume_plan(plan_id="p", status="CLAIMED", ts_ms=1, mode="LIVE")
        assert w.try_consume_plan(plan_id="p", status="CLAIMED", ts_ms=1, mode="ALT")


def test_cancel_replace_by_id_and_exact_ownership(tmp_path: Path) -> None:
    with DBWriter(tmp_path / "execution.db") as w:
        ensure_execution_schema(w)
        gw = _StubGateway()
        oms = OrderManagementSystem(writer=w, gateway=gw)
        gw.positions = [{"symbol": "ETH/USDT:USDT", "side": "long", "contracts": 1}]

        def check() -> bool:
            return asyncio.run(
                oms.verify_or_repair_protection(
                    symbol="ETH/USDT:USDT",
                    direction="LONG",
                    expected_qty=1,
                    sl_price=2900,
                    tp_price=3300,
                    plan_id="plan_eth_1",
                    entry_coid="entry",
                )
            )

        assert not check()
        assert not gw.open_orders and not gw.emergency_closed
        _seed_entry(w)
        assert check()
        for order in gw.open_orders:
            order.pop("clientOrderId", None)
            order["info"]["positionSide"] = "LONG"
        assert check()
        assert not gw.cancelled
        old = gw.open_orders[0]
        old["triggerPrice"] = old["stopPrice"] = old["info"]["stopPrice"] = 2880
        assert check()
        assert gw.cancelled == [old["id"]]
        assert len(gw.open_orders) == 2
        gw.positions[0]["contracts"] = 0.999
        assert not check()
        assert len(gw.cancelled) == 1 and not gw.emergency_closed


def test_all_fill_orders_without_side_uses_scoped_order(tmp_path: Path) -> None:
    with DBWriter(tmp_path / "execution.db") as w:
        ensure_execution_schema(w)
        _seed_entry(w)
        oms = OrderManagementSystem(writer=w, gateway=_StubGateway())
        assert asyncio.run(oms._fill_direction("ETH/USDT:USDT", "oid", "", "")) == ("BUY", "BOTH")
        import pytest

        with pytest.raises(ValueError):
            asyncio.run(oms._fill_direction("BTC/USDT:USDT", "oid", "", ""))


def test_manual_lot_precedes_bot_in_fifo(tmp_path: Path) -> None:
    with DBWriter(tmp_path / "execution.db") as w:
        ensure_execution_schema(w)
        _seed_entry(w)
        for ts, side in [(9, "BUY"), (11, "SELL")]:
            record_fill(
                w,
                fill_id=str(ts),
                client_order_id=None,
                exchange_order_id=str(ts),
                symbol="ETH/USDT:USDT",
                account_id="test_acc",
                mode="LIVE",
                side=side,
                price=3001,
                amount=1,
                fee=0,
                fee_currency="USDT",
                ts_ms=ts,
            )
        assert reconstruct_trades_pnl_from_fills(w, "ETH/USDT:USDT", account_id="test_acc") == 0


def test_conditional_client_id_cannot_replace_entry(tmp_path: Path) -> None:
    with DBWriter(tmp_path / "execution.db") as w:
        ensure_execution_schema(w)
        _seed_entry(w)
        oms = OrderManagementSystem(writer=w, gateway=_StubGateway())
        oms.handle_ws_orders(
            [
                {
                    "symbol": "ETH/USDT:USDT",
                    "id": "other",
                    "clientOrderId": "entry",
                    "side": "sell",
                    "info": {"type": "STOP_MARKET", "positionSide": "BOTH"},
                }
            ]
        )
        assert w.fetchall("SELECT exchange_order_id FROM orders WHERE owner='BOT'")[0][0] == "oid"


def test_fill_windows_cover_each_millisecond_once() -> None:
    import pytest

    from pt_platform.execution.bingx_gateway import split_fill_window

    for size in (2, 3, 101, 1000):
        left, right = split_fill_window(100, 100 + size - 1)
        assert (left[0], right[1]) == (100, 100 + size - 1)
        assert left[1] + 1 == right[0]
        assert left[0] <= left[1] and right[0] <= right[1]
    with pytest.raises(RuntimeError, match="saturated"):
        split_fill_window(100, 100)


def test_one_way_position_tag_preserves_bot_and_trigger(tmp_path: Path) -> None:
    with DBWriter(tmp_path / "execution.db") as writer:
        ensure_execution_schema(writer)
        _seed_entry(writer)
        writer.execute("UPDATE orders SET filled=0, status='WORKING'")
        oms = OrderManagementSystem(writer=writer, gateway=_StubGateway())
        triggers = oms.handle_ws_orders([{
            "id": "oid", "symbol": "ETH/USDT:USDT", "side": "buy", "positionSide": "LONG",
            "amount": 1, "filled": 1, "status": "closed",
        }])
        assert triggers == [("ETH/USDT:USDT", "LONG", 1, 2900, 3300, "plan_eth_1", "entry")]
        assert [tuple(r) for r in writer.fetchall("SELECT owner,position_side FROM orders")] == [
            ("BOT", "BOTH")
        ]
        assert asyncio.run(oms._fill_direction("ETH/USDT:USDT", "oid", "", "LONG")) == (
            "BUY", "BOTH",
        )


def test_missing_exchange_id_releases_only_verified_empty_order(tmp_path: Path) -> None:
    import ccxt

    from pt_platform.execution.entry_policy import intraday_occupied

    async def missing(coid: str, symbol: str) -> dict[str, Any]:
        raise ccxt.OrderNotFound(coid)

    with DBWriter(tmp_path / "execution.db") as writer:
        ensure_execution_schema(writer)
        _seed_entry(writer)
        writer.execute("DELETE FROM fills")
        writer.execute("""UPDATE orders SET filled=0, status='IN_FLIGHT',
                       exchange_order_id=NULL, protection_pending=0""")
        gateway = _StubGateway()
        gateway.fetch_order_by_client_id = missing
        oms = OrderManagementSystem(writer=writer, gateway=gateway)
        assert intraday_occupied(writer, account_id="test_acc", mode="LIVE")
        gateway.positions = [{"symbol": "ETH/USDT:USDT", "side": "long", "contracts": 1}]
        asyncio.run(oms.resolve_non_terminal_orders())
        assert intraday_occupied(writer, account_id="test_acc", mode="LIVE")
        gateway.positions.clear()
        asyncio.run(oms.resolve_non_terminal_orders())
        assert writer.fetchall("SELECT status FROM orders")[0][0] == "REJECTED"
        assert not intraday_occupied(writer, account_id="test_acc", mode="LIVE")


def test_startup_reconciliation_internal_and_mixed_positions(tmp_path: Path) -> None:
    with DBWriter(tmp_path / "execution.db") as writer:
        ensure_execution_schema(writer)
        _seed_entry(writer)
        gateway = _StubGateway()
        gateway.positions = [
            {"symbol": "ETH/USDT:USDT", "side": "long", "contracts": 1, "markPrice": 3100},
            {"symbol": "EMPTY", "side": "long", "contracts": 0},
        ]
        gateway.open_orders = [
            {"symbol": "ETH/USDT:USDT", "side": "buy", "id": "oid",
             "amount": 1, "filled": 1, "status": "closed"},
        ]
        oms = OrderManagementSystem(writer=writer, gateway=gateway)
        assert asyncio.run(oms.startup_reconciliation())
        assert oms.reconciled and oms.last_reconcile_ms > 0
        assert [tuple(row) for row in writer.fetchall("SELECT symbol, origin FROM positions")] == [
            ("ETH/USDT:USDT", "INTERNAL"),
        ]
        assert len(gateway.open_orders) == 3
        gateway.positions.append(
            {"symbol": "BTC/USDT:USDT", "side": "short", "contracts": 2, "markPrice": 100}
        )
        assert not asyncio.run(oms.startup_reconciliation())
        assert not oms.reconciled
        assert [tuple(row) for row in writer.fetchall(
            "SELECT symbol, origin FROM positions ORDER BY symbol"
        )] == [("BTC/USDT:USDT", "UNKNOWN"), ("ETH/USDT:USDT", "INTERNAL")]
        assert not gateway.emergency_closed
        assert not gateway.cancelled
        assert writer.fetchone(
            "SELECT 1 FROM oms_events WHERE event_type='MIXED_OWNERSHIP'"
        )


def test_reconciliation_blocks_when_internal_stop_failed(tmp_path: Path) -> None:
    with DBWriter(tmp_path / "execution.db") as writer:
        ensure_execution_schema(writer)
        _seed_entry(writer)
        gateway = _StubGateway()
        gateway.positions = [
            {"symbol": "ETH/USDT:USDT", "side": "long", "contracts": 1, "markPrice": 3100}
        ]
        gateway.fail_sl = True
        oms = OrderManagementSystem(writer=writer, gateway=gateway)
        assert not asyncio.run(oms.startup_reconciliation())
        assert not oms.reconciled
        assert gateway.emergency_closed
        assert writer.fetchone(
            "SELECT 1 FROM orders WHERE owner='BOT' AND role='EMERGENCY'"
        )


def test_fill_sync_normalizes_one_way_and_rebuilds_after_gap(tmp_path: Path) -> None:
    with DBWriter(tmp_path / "execution.db") as writer:
        ensure_execution_schema(writer)
        _seed_entry(writer)
        gateway = _StubGateway()
        symbol = "ETH/USDT:USDT"
        trades: list[dict[str, Any]] = [{
            "id": "new", "symbol": symbol, "order": "oid", "side": "buy",
            "timestamp": 11, "price": 3000, "amount": 0.5,
            "fee": {"currency": "USDT", "cost": 0.02}, "info": {"positionSide": "LONG"},
        }]

        async def fetch_trades(
            symbol: str, *, since: int | None = None, limit: int = 100
        ) -> list[dict[str, Any]]:
            return trades

        gateway.fetch_my_trades = fetch_trades
        oms = OrderManagementSystem(writer=writer, gateway=gateway)
        assert asyncio.run(oms.sync_recent_fills()) == 1
        assert [tuple(row) for row in writer.fetchall(
            "SELECT fill_id,position_side FROM fills ORDER BY ts_ms"
        )] == [("f", "BOTH"), ("new", "BOTH")]
        assert asyncio.run(oms.sync_recent_fills(symbol)) == 0
        assert not oms.fill_gaps
        trades.append({
            "id": "bad", "symbol": symbol, "order": "oid", "side": "buy",
            "timestamp": 12, "price": 3000, "amount": -1,
            "fee": {"currency": "USDT", "cost": 0.02}, "info": {"positionSide": "LONG"},
        })
        assert asyncio.run(oms.sync_recent_fills(symbol)) == 0
        assert symbol in oms.fill_gaps
        assert not writer.fetchone("SELECT 1 FROM fills WHERE fill_id='bad'")
        trades[-1]["amount"] = 0.25
        assert asyncio.run(oms.sync_recent_fills(symbol)) == 1
        assert not oms.fill_gaps
        assert writer.fetchone("SELECT 1 FROM fills WHERE fill_id='bad' AND position_side='BOTH'")


def test_missing_order_preserves_reservation_on_open_order_and_hedge_side(tmp_path: Path) -> None:
    import ccxt

    async def missing(order_id: str, symbol: str) -> dict[str, Any]:
        raise ccxt.OrderNotFound(order_id)

    with DBWriter(tmp_path / "execution.db") as writer:
        ensure_execution_schema(writer)
        _seed_entry(writer)
        writer.execute("DELETE FROM fills")
        writer.execute("""UPDATE orders SET filled=0, status='IN_FLIGHT',
                       exchange_order_id=NULL, protection_pending=0,position_side='LONG'""")
        gateway = _StubGateway(hedged=True)
        async def missing_client(coid: str, symbol: str) -> dict[str, Any]:
            return await missing(coid, symbol)

        gateway.fetch_order_by_client_id = missing_client
        gateway.fetch_order = missing
        oms = OrderManagementSystem(writer=writer, gateway=gateway)
        symbol = "ETH/USDT:USDT"
        gateway.positions = [{"symbol": symbol, "side": "short", "contracts": 1}]
        gateway.open_orders = [
            {"symbol": symbol, "side": "buy", "id": "oid", "positionSide": "LONG"},
        ]
        asyncio.run(oms.resolve_non_terminal_orders())
        assert writer.fetchall("SELECT status FROM orders")[0][0] == "IN_FLIGHT"
        gateway.open_orders[0]["clientOrderId"] = "entry"
        asyncio.run(oms.resolve_non_terminal_orders())
        assert writer.fetchall("SELECT status FROM orders")[0][0] == "IN_FLIGHT"
        writer.execute("UPDATE orders SET exchange_order_id='oid'")
        asyncio.run(oms.resolve_non_terminal_orders())
        assert writer.fetchall("SELECT status FROM orders")[0][0] == "IN_FLIGHT"
        gateway.open_orders.clear()
        asyncio.run(oms.resolve_non_terminal_orders())
        assert writer.fetchall("SELECT status FROM orders")[0][0] == "REJECTED"


def test_missing_order_keeps_reservation_with_fill_or_history_gap(tmp_path: Path) -> None:
    import ccxt

    async def missing(coid: str, symbol: str) -> dict[str, Any]:
        raise ccxt.OrderNotFound(coid)

    with DBWriter(tmp_path / "execution.db") as writer:
        ensure_execution_schema(writer)
        _seed_entry(writer)
        writer.execute("DELETE FROM fills")
        writer.execute("""UPDATE orders SET filled=0,status='IN_FLIGHT',
                       exchange_order_id=NULL,protection_pending=0""")
        gateway = _StubGateway()
        gateway.fetch_order_by_client_id = missing
        oms = OrderManagementSystem(writer=writer, gateway=gateway)
        symbol = "ETH/USDT:USDT"

        async def unavailable(
            symbol: str, *, since: int | None = None, limit: int = 100
        ) -> list[dict[str, Any]]:
            raise ccxt.NetworkError("history unavailable")

        fetch_trades = gateway.fetch_my_trades
        gateway.fetch_my_trades = unavailable
        asyncio.run(oms.resolve_non_terminal_orders())
        assert symbol in oms.fill_gaps
        assert writer.fetchall("SELECT status FROM orders")[0][0] == "IN_FLIGHT"
        gateway.fetch_my_trades = fetch_trades
        record_fill(
            writer, fill_id="unattributed", client_order_id=None, exchange_order_id="unknown",
            symbol=symbol, account_id="test_acc", mode="LIVE", side="BUY", price=3000,
            amount=0.5, fee=0, fee_currency="USDT", ts_ms=20,
        )
        asyncio.run(oms.resolve_non_terminal_orders())
        assert symbol not in oms.fill_gaps
        assert writer.fetchall("SELECT status FROM orders")[0][0] == "IN_FLIGHT"


def test_stop_risk_survives_restart_and_blocks_widening_after_reduction(tmp_path: Path) -> None:
    symbol = "ETH/USDT:USDT"
    gw = _StubGateway()
    gw.positions = [{"symbol": symbol, "side": "long", "contracts": 1}]

    def verify(oms: OrderManagementSystem, stop: float) -> bool:
        return asyncio.run(oms.verify_or_repair_protection(
            symbol=symbol, direction="LONG", expected_qty=1, sl_price=stop,
            tp_price=3300, plan_id="plan_eth_1", entry_coid="entry",
        ))

    path = tmp_path / "execution.db"
    with DBWriter(path) as w:
        ensure_execution_schema(w)
        _seed_entry(w)
        oms = OrderManagementSystem(writer=w, gateway=gw)
        assert not verify(oms, 2899)
        assert not gw.open_orders
        assert verify(oms, 2950)
        assert not verify(oms, 2949)
        assert not gw.cancelled
    gw.open_orders.clear()
    with DBWriter(path) as w:
        ensure_execution_schema(w)
        oms = OrderManagementSystem(writer=w, gateway=gw)
        w.execute("UPDATE orders SET sl_price=2900 WHERE role='ENTRY'")
        assert not verify(oms, 2900)
        assert not gw.open_orders
        assert verify(oms, 2950)
        gw.positions[0]["contracts"] = 0.5
        record_fill(
            w, fill_id="partial", client_order_id=None, exchange_order_id="reduce",
            symbol=symbol, account_id="test_acc", mode="LIVE", side="SELL", price=3100,
            amount=0.5, fee=0, fee_currency="USDT", ts_ms=11,
        )
        assert not verify(oms, 2899)
        assert not gw.cancelled
        assert not verify(oms, 2900)
        assert verify(oms, 3001)
        assert not verify(oms, 2999)


def test_short_tighter_exchange_stop_and_unsafe_fallback(tmp_path: Path) -> None:
    symbol = "ETH/USDT:USDT"
    gw = _StubGateway()
    gw.positions = [{"symbol": symbol, "side": "short", "contracts": 1}]
    with DBWriter(tmp_path / "execution.db") as w:
        ensure_execution_schema(w)
        _seed_entry(w)
        w.execute("UPDATE orders SET side='SELL',sl_price=3100,tp_price=2700")
        w.execute("UPDATE fills SET side='SELL'")
        oms = OrderManagementSystem(writer=w, gateway=gw)

        def verify(stop: float, fallback: float | None = None) -> bool:
            return asyncio.run(oms.verify_or_repair_protection(
                symbol=symbol, direction="SHORT", expected_qty=1, sl_price=stop,
                tp_price=2700, plan_id="plan_eth_1", entry_coid="entry",
                fallback_sl_price=fallback,
            ))

        assert verify(3100)
        sl = next(o for o in gw.open_orders if o["info"]["type"] == "STOP_MARKET")
        sl["stopPrice"] = sl["triggerPrice"] = sl["info"]["stopPrice"] = 3050
        assert not verify(3100)
        assert not gw.cancelled
        attempts: list[float] = []

        async def reject(**kwargs: Any) -> dict[str, Any]:
            attempts.append(kwargs["trigger_price"])
            raise RuntimeError("Stop rejected")

        gw.place_protection_order = reject
        assert not verify(2999, fallback=3100)
        assert attempts == [2999]
        assert gw.emergency_closed == [(symbol, "buy", 1)]
