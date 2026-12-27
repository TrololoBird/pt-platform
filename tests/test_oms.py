"""Comprehensive Stage 5 OMS tests covering P0.4, P0.5, P0.6, P0.7, P0.8, P0.9 & FIFO PnL."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any, Literal

import pytest

from pt_platform.config import ExecutionConfig
from pt_platform.core.types import OrderState, OrderStatus
from pt_platform.execution.fifo import reconstruct_trades_pnl_from_fills
from pt_platform.execution.oms import OrderManagementSystem, make_client_order_id
from pt_platform.storage.db import DBWriter
from pt_platform.storage.execution_store import (
    ensure_execution_schema,
    infer_order_meta,
    position_direction_and_side,
    record_fill,
)


class _StubGateway:
    """Minimal protocol stub for deterministic OMS FSM transition testing."""

    def __init__(self, *, hedged: bool = False) -> None:
        self.hedged = hedged
        self.position_mode_synced = True
        self.mode_label: Literal["LIVE"] = "LIVE"
        self.account_id = "bingx_live"
        self.positions: list[dict[str, Any]] = []
        self.open_orders: list[dict[str, Any]] = []
        self.cancelled: list[str] = []
        self.placed_prot: list[tuple[str, float, float]] = []
        self.emergency_closed: list[tuple[str, str, float]] = []
        self.fail_sl_place = False

    def format_price(self, symbol: str, price: float) -> float:
        _ = symbol
        return round(price, 4)

    def format_sl_price(
        self, symbol: str, price: float, *, direction: Literal["LONG", "SHORT"]
    ) -> float:
        _ = direction
        return self.format_price(symbol, price)

    def format_be_price(
        self, symbol: str, price: float, *, direction: Literal["LONG", "SHORT"]
    ) -> float:
        _ = direction
        return self.format_price(symbol, price)

    def format_amount(self, symbol: str, amount: float) -> float:
        _ = symbol
        return round(amount, 4)

    def market_rules(self, symbol: str) -> tuple[float, float, float, float]:
        _ = symbol
        return (0.001, 0.001, 0.01, 5.0)

    async def ensure_leverage(self, symbol: str, leverage: int) -> None:
        _ = (symbol, leverage)

    async def create_entry_order(
        self,
        *,
        symbol: str,
        side: Literal["buy", "sell"],
        order_type: Literal["limit", "market"],
        amount: float,
        price: float | None,
        sl_price: float,
        tp_price: float,
        client_order_id: str,
        post_only: bool,
    ) -> dict[str, Any]:
        _ = (
            symbol,
            side,
            order_type,
            amount,
            price,
            sl_price,
            tp_price,
            client_order_id,
            post_only,
        )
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
        if kind == "STOP_MARKET" and self.fail_sl_place:
            raise RuntimeError("SL exchange rejection")
        self.placed_prot.append((kind, amount, trigger_price))
        return {
            "id": f"ex_{client_order_id}",
            "clientOrderId": client_order_id,
            "symbol": symbol,
            "side": close_side,
            "type": "market",
            "status": "open",
            "amount": amount,
            "filled": 0.0,
            "info": {"type": kind, "reduceOnly": True, "workingType": "MARK_PRICE"},
        }

    async def emergency_close_position(
        self,
        *,
        symbol: str,
        close_side: Literal["buy", "sell"],
        amount: float,
        client_order_id: str,
    ) -> dict[str, Any]:
        self.emergency_closed.append((symbol, close_side, amount))
        return {"id": f"emg_{client_order_id}", "status": "closed"}

    async def fetch_order(self, order_id: str, symbol: str) -> dict[str, Any]:
        _ = (order_id, symbol)
        return {}

    async def fetch_order_by_client_id(self, coid: str, symbol: str) -> dict[str, Any]:
        _ = (coid, symbol)
        return {}

    async def cancel_order(self, order_id: str, symbol: str) -> dict[str, Any]:
        _ = symbol
        self.cancelled.append(order_id)
        return {"id": order_id, "status": "canceled"}

    async def fetch_open_orders(self, symbol: str | None = None) -> list[dict[str, Any]]:
        _ = symbol
        return list(self.open_orders)

    async def fetch_positions(self, symbols: list[str] | None = None) -> list[dict[str, Any]]:
        _ = symbols
        return list(self.positions)

    async def fetch_my_trades(
        self, symbol: str, *, since: int | None = None, limit: int = 100
    ) -> list[dict[str, Any]]:
        _ = (symbol, since, limit)
        return []


def test_p0_5_both_signed_short_and_hedge_closing_pair() -> None:
    # Signed positionAmt = -2.5 in BOTH mode with CCXT side="both" MUST normalize to SHORT!
    direction, ps, amt = position_direction_and_side(
        {
            "symbol": "BTC/USDT:USDT",
            "side": "both",
            "contracts": 2.5,
            "info": {"positionSide": "BOTH", "positionAmt": "-2.5"},
        },
        hedged=False,
    )
    assert direction == "SHORT"
    assert ps == "BOTH"
    assert amt == 2.5

    # In Hedge mode, CCXT strips reduceOnly; LONG+SELL with STOP_MARKET is closing SL
    owner, role, ro, ord_ps = infer_order_meta(
        {
            "clientOrderId": "pt_fake_prefix",
            "side": "sell",
            "type": "market",
            "reduceOnly": False,
            "info": {"type": "STOP_MARKET", "ps": "LONG"},
        },
        known_bot_coids={"pt_real_bot_order"},
        hedged=True,
    )
    assert owner == "EXTERNAL"  # P0.4: pt_ prefix alone is NOT trusted!
    assert role == "SL"
    assert ro is True
    assert ord_ps == "LONG"


def test_p0_4_p0_6_p0_9_tp_only_repair_and_isolated_emergency_close(tmp_path: Path) -> None:
    gw = _StubGateway(hedged=False)
    with DBWriter(tmp_path / "execution.db") as writer:
        ensure_execution_schema(writer)

        def _exploding_p0(_msg: str) -> None:
            raise RuntimeError("P0 callback crash!")

        oms = OrderManagementSystem(writer=writer, gateway=gw, on_p0_alert=_exploding_p0)
        writer.execute("""INSERT INTO orders(client_order_id,
            exchange_order_id,account_id,plan_id,symbol,
        side,order_type,status,amount,filled,sl_price,tp_price,
            owner,role,created_at_ms,updated_at_ms)
        VALUES ('entry','oid','bingx_live','plan1','BTC/USDT:USDT',
            'BUY','LIMIT','FILLED',1,1,95,110,'BOT','ENTRY',1,1)""")
        record_fill(
            writer,
            fill_id="f",
            client_order_id="entry",
            exchange_order_id="oid",
            symbol="BTC/USDT:USDT",
            account_id="bingx_live",
            mode="LIVE",
            side="BUY",
            price=100,
            amount=1,
            fee=0,
            fee_currency="USDT",
            ts_ms=10,
        )
        # Register one BOT SL order and one EXTERNAL SL order
        oms.persist_queued_order(
            OrderState(
                client_order_id="pt_plan1_sl",
                exchange_order_id="ex_bot_sl",
                plan_id="plan1",
                symbol="BTC/USDT:USDT",
                side="SELL",
                order_type="STOP_MARKET",
                status=OrderStatus.WORKING,
                price=None,
                amount=1.0,
                filled=0.0,
                avg_price=None,
                sl_price=95.0,
                tp_price=None,
                created_at_ms=1000,
                updated_at_ms=1000,
                owner="BOT",
                role="SL",
                reduce_only=True,
                position_side="BOTH",
                account_id="bingx_live",
                mode="LIVE",
            )
        )
        gw.positions = [
            {
                "symbol": "BTC/USDT:USDT",
                "side": "both",
                "contracts": 1.0,
                "info": {"positionSide": "BOTH", "positionAmt": "1.0"},
            }
        ]
        # Valid BOT SL exists, EXTERNAL manual SL exists, TP is missing
        gw.open_orders = [
            {
                "id": "ex_bot_sl",
                "clientOrderId": "pt_plan1_sl",
                "symbol": "BTC/USDT:USDT",
                "side": "sell",
                "type": "market",
                "status": "open",
                "amount": 1.0,
                "remaining": 1.0,
                "stopLossPrice": 95.0,
                "reduceOnly": True,
                "info": {
                    "type": "STOP_MARKET",
                    "positionSide": "BOTH",
                    "reduceOnly": True,
                    "workingType": "MARK_PRICE",
                },
            },
            {
                "id": "ex_manual_sl",
                "clientOrderId": "manual_1",
                "symbol": "BTC/USDT:USDT",
                "side": "sell",
                "type": "market",
                "status": "open",
                "amount": 1.0,
                "remaining": 1.0,
                "stopLossPrice": 94.0,
                "reduceOnly": True,
                "info": {
                    "type": "STOP_MARKET",
                    "positionSide": "BOTH",
                    "reduceOnly": True,
                    "workingType": "MARK_PRICE",
                },
            },
        ]

        # F07: Valid BOT SL alongside an unlinked EXTERNAL SL must fail closed and cancel nothing!
        ok_foreign = asyncio.run(
            oms.verify_or_repair_protection(
                symbol="BTC/USDT:USDT",
                direction="LONG",
                expected_qty=1.0,
                sl_price=95.0,
                tp_price=110.0,
                plan_id="plan1",
            )
        )
        assert ok_foreign is False
        assert gw.cancelled == []
        assert gw.placed_prot == []

        # P0.6: Without foreign SL, valid BOT SL -> repair ONLY TP, never cancel BOT SL!
        gw.open_orders = [gw.open_orders[0]]
        ok = asyncio.run(
            oms.verify_or_repair_protection(
                symbol="BTC/USDT:USDT",
                direction="LONG",
                expected_qty=1.0,
                sl_price=95.0,
                tp_price=110.0,
                plan_id="plan1",
            )
        )
        assert ok is True  # Verified SL permits entries while only the TP retries.
        assert gw.cancelled == []
        assert len(gw.placed_prot) == 1
        assert gw.placed_prot[0][0] == "TAKE_PROFIT_MARKET"

        # P0.9: Now remove SL and force SL placement failure -> exploding P0 callback MUST NOT
        # stop emergency_close_position from executing!
        gw.open_orders = []
        gw.fail_sl_place = True
        ok2 = asyncio.run(
            oms.verify_or_repair_protection(
                symbol="BTC/USDT:USDT",
                direction="LONG",
                expected_qty=1.0,
                sl_price=95.0,
                tp_price=110.0,
                plan_id="plan1",
            )
        )
        assert ok2 is False
        assert gw.emergency_closed == [("BTC/USDT:USDT", "sell", 1.0)]


def test_p0_8_atomic_risk_reservation_holds_unreflected_fill(tmp_path: Path) -> None:
    gw = _StubGateway(hedged=False)
    with DBWriter(tmp_path / "execution.db") as writer:
        ensure_execution_schema(writer)
        oms = OrderManagementSystem(writer=writer, gateway=gw)
        now_ms = int(__import__("time").time() * 1000)
        # BOT ENTRY filled 2.0 @ 100.0, but `positions` table has NOT caught up yet!
        oms.persist_queued_order(
            OrderState(
                client_order_id="pt_filled_1",
                exchange_order_id="ex1",
                plan_id="p1",
                symbol="BTC/USDT:USDT",
                side="BUY",
                order_type="LIMIT",
                status=OrderStatus.FILLED,
                price=100.0,
                amount=2.0,
                filled=2.0,
                avg_price=100.0,
                sl_price=95.0,
                tp_price=110.0,
                created_at_ms=now_ms,
                updated_at_ms=now_ms,
                owner="BOT",
                role="ENTRY",
                position_side="BOTH",
                account_id="bingx_live",
                mode="LIVE",
            )
        )
        known, slots, exp, conflict = oms.compute_reserved_risk(
            symbol="BTC/USDT:USDT", target_pos_side="BOTH", quote_mark=100.0
        )
        assert known is True
        assert slots == 1
        assert exp == 200.0
        assert conflict is True


def test_fifo_pnl_excludes_external_fills(tmp_path: Path) -> None:
    gw = _StubGateway(hedged=False)
    with DBWriter(tmp_path / "execution.db") as writer:
        ensure_execution_schema(writer)
        oms = OrderManagementSystem(writer=writer, gateway=gw)
        oms.persist_queued_order(
            OrderState(
                client_order_id="pt_bot_e",
                exchange_order_id="ex_bot_e",
                plan_id="p_bot",
                symbol="ETH/USDT:USDT",
                side="BUY",
                order_type="LIMIT",
                status=OrderStatus.FILLED,
                price=2000.0,
                amount=1.0,
                filled=1.0,
                avg_price=2000.0,
                sl_price=1950.0,
                tp_price=2100.0,
                created_at_ms=1000,
                updated_at_ms=1000,
                owner="BOT",
                role="ENTRY",
                account_id="bingx_live",
                mode="LIVE",
            )
        )
        oms.persist_queued_order(
            OrderState(
                client_order_id="pt_bot_tp",
                exchange_order_id="ex_bot_tp",
                plan_id="p_bot",
                symbol="ETH/USDT:USDT",
                side="SELL",
                order_type="TAKE_PROFIT_MARKET",
                status=OrderStatus.FILLED,
                price=2100.0,
                amount=1.0,
                filled=1.0,
                avg_price=2100.0,
                sl_price=None,
                tp_price=None,
                created_at_ms=2000,
                updated_at_ms=2000,
                owner="BOT",
                role="TP",
                reduce_only=True,
                account_id="bingx_live",
                mode="LIVE",
            )
        )
        # BOT fills
        record_fill(
            writer,
            fill_id="f1",
            client_order_id="pt_bot_e",
            exchange_order_id="ex_bot_e",
            symbol="ETH/USDT:USDT",
            side="BUY",
            price=2000.0,
            amount=1.0,
            fee=0.4,
            fee_currency="USDT",
            ts_ms=1000,
            account_id="bingx_live",
            mode="LIVE",
        )
        record_fill(
            writer,
            fill_id="f2",
            client_order_id="pt_bot_tp",
            exchange_order_id="ex_bot_tp",
            symbol="ETH/USDT:USDT",
            side="SELL",
            price=2100.0,
            amount=1.0,
            fee=1.0,
            fee_currency="USDT",
            ts_ms=2000,
            account_id="bingx_live",
            mode="LIVE",
        )
        # EXTERNAL manual fills (must be excluded from bot trades_pnl!)
        record_fill(
            writer,
            fill_id="f_ext_1",
            client_order_id="manual_1",
            exchange_order_id="ex_m1",
            symbol="ETH/USDT:USDT",
            side="BUY",
            price=1900.0,
            amount=5.0,
            fee=1.0,
            fee_currency="USDT",
            ts_ms=3000,
            account_id="bingx_live",
            mode="LIVE",
        )
        record_fill(
            writer,
            fill_id="f_ext_2",
            client_order_id="manual_2",
            exchange_order_id="ex_m2",
            symbol="ETH/USDT:USDT",
            side="SELL",
            price=1800.0,
            amount=5.0,
            fee=1.0,
            fee_currency="USDT",
            ts_ms=4000,
            account_id="bingx_live",
            mode="LIVE",
        )

        written = reconstruct_trades_pnl_from_fills(
            writer, "ETH/USDT:USDT", account_id="bingx_live", mode="LIVE"
        )
        assert written == 1
        row = writer.fetchone("SELECT net_pnl, plan_id FROM trades_pnl;")
        assert row is not None
        assert float(row["net_pnl"]) == 98.6
        assert row["plan_id"] == "p_bot"


def test_execution_v1_to_v5_migration_and_order_guards(tmp_path: Path) -> None:
    """Verify initial execution.db upgrades cleanly to v5 and order guards reject bad fields."""
    import sqlite3

    from pt_platform.delivery.telegram import truncate_safe_html
    from pt_platform.storage.execution_store import infer_order_meta, position_direction_and_side
    from pt_platform.storage.schemas import EXECUTION_SCHEMA_SQL, migrate_execution_schema

    # 1. initial execution.db schema (missing position_side, opened_at_ms, owner, role, reduce_only)
    db_path = tmp_path / "exec_v1.db"
    conn = sqlite3.connect(str(db_path))
    conn.executescript(
        """
        PRAGMA user_version = 1;
        CREATE TABLE consumed_plans (plan_id TEXT PRIMARY KEY, status TEXT NOT NULL,
            reason TEXT NOT NULL DEFAULT '', ts_ms INTEGER NOT NULL);
        CREATE TABLE orders (client_order_id TEXT PRIMARY KEY, exchange_order_id TEXT,
            plan_id TEXT, symbol TEXT NOT NULL, side TEXT NOT NULL, order_type TEXT NOT NULL,
            status TEXT NOT NULL, price REAL, amount REAL NOT NULL, filled REAL NOT NULL DEFAULT 0,
            avg_price REAL, sl_price REAL, tp_price REAL, created_at_ms INTEGER NOT NULL,
            updated_at_ms INTEGER NOT NULL, raw_error TEXT NOT NULL DEFAULT '');
        CREATE TABLE positions (symbol TEXT PRIMARY KEY, side TEXT NOT NULL, amount REAL NOT NULL,
            entry_price REAL NOT NULL, mark_price REAL, unrealized_pnl REAL NOT NULL DEFAULT 0,
            leverage REAL NOT NULL DEFAULT 1, updated_at_ms INTEGER NOT NULL);
        CREATE TABLE fills (fill_id TEXT PRIMARY KEY, client_order_id TEXT, exchange_order_id TEXT,
            symbol TEXT NOT NULL, side TEXT NOT NULL, price REAL NOT NULL, amount REAL NOT NULL,
            fee REAL NOT NULL DEFAULT 0, fee_currency TEXT NOT NULL DEFAULT 'USDT',
            ts_ms INTEGER NOT NULL);
        CREATE TABLE fills_cursor (symbol TEXT PRIMARY KEY, last_ts_ms INTEGER NOT NULL,
            last_fill_id TEXT NOT NULL DEFAULT '', updated_at_ms INTEGER NOT NULL);
        CREATE TABLE trades_pnl (trade_id TEXT PRIMARY KEY, plan_id TEXT, symbol TEXT NOT NULL,
            side TEXT NOT NULL, entry_price REAL NOT NULL, exit_price REAL NOT NULL,
            amount REAL NOT NULL, gross_pnl REAL NOT NULL, fee_total REAL NOT NULL,
            net_pnl REAL NOT NULL, opened_at_ms INTEGER NOT NULL, closed_at_ms INTEGER NOT NULL);
        CREATE TABLE executor_heartbeat (id INTEGER PRIMARY KEY CHECK (id = 1),
            updated_at_ms INTEGER NOT NULL, mode TEXT NOT NULL, reconciled INTEGER NOT NULL,
            last_reconcile_ms INTEGER NOT NULL, ws_orders_ok INTEGER NOT NULL,
            ws_positions_ok INTEGER NOT NULL, position_mode_synced INTEGER NOT NULL,
            free_balance_usdt REAL NOT NULL, last_error TEXT NOT NULL DEFAULT '');
        CREATE TABLE oms_events (id INTEGER PRIMARY KEY AUTOINCREMENT, severity TEXT NOT NULL,
            event_type TEXT NOT NULL, symbol TEXT NOT NULL DEFAULT '', message TEXT NOT NULL,
            created_at_ms INTEGER NOT NULL);
        CREATE INDEX idx_orders_symbol_status ON orders (symbol, status);
        """
    )
    conn.close()

    with DBWriter(db_path) as writer:
        writer.init_schema(EXECUTION_SCHEMA_SQL, migrate_fn=migrate_execution_schema)
        idx_info = writer.fetchall("PRAGMA index_info(idx_orders_symbol_status);")
        assert idx_info and str(idx_info[0][2]) == "account_id"

    # 3. Position side fallback & string reduceOnly="false"
    direction, _ps, amt = position_direction_and_side(
        {"side": "short", "contracts": 2.0, "info": {}}, hedged=False
    )
    assert direction == "SHORT" and amt == 2.0
    _own, _role, ro, _ops = infer_order_meta(
        {"side": "buy", "info": {"reduceOnly": "false", "type": "LIMIT"}},
        known_bot_coids=set(),
        hedged=False,
    )
    assert ro is False

    # 4. Safe HTML truncation never cuts &amp; entity
    res_html = truncate_safe_html("Title", "A & B & C & D & E & F & G", max_len=45)
    assert "&amp" not in res_html.replace("&amp;", "")


def test_live_balance_ignores_virtual_funds() -> None:
    from pt_platform.config import ExecutionConfig
    from pt_platform.execution.bingx_gateway import BingXGateway

    gateway = BingXGateway(ExecutionConfig())
    assert gateway.balance_codes == ("USDT",)
    assert gateway.free_balance({"OTHER": {"free": 100000}, "USDT": {"free": 500}}) == 500
    assert gateway.free_balance({"free": {"OTHER": 100000}}) is None
    assert gateway.free_balance({"free": {"OTHER": 100000, "USDT": 0}}) == 0


def test_ws_missing_mark_fails_closed_for_other_symbol(tmp_path: Path) -> None:
    with DBWriter(tmp_path / "execution.db") as writer:
        ensure_execution_schema(writer)
        oms = OrderManagementSystem(writer=writer, gateway=_StubGateway())
        oms.handle_ws_positions([{
            "symbol": "ETH", "contracts": 2, "side": "long", "entryPrice": 2000, "markPrice": "",
        }])
        assert tuple(writer.fetchall("SELECT mark_price FROM positions")[0]) == (None,)
        # F10: missing mark on an open position fails closed instead of falling back to entry.
        assert oms.compute_reserved_risk(symbol="SOL", target_pos_side="BOTH", quote_mark=100) == (
            False, 1, 0.0, True,
        )
        assert oms.compute_reserved_risk(
            symbol="ETH", target_pos_side="BOTH", quote_mark=2050
        ) == (True, 1, 4100, True)


def test_tp1_timeout_retry_and_retraced_position_protection(tmp_path: Path) -> None:
    import ccxt
    import pytest

    from tests.test_wave4_oms_hardening import _seed_entry
    from tests.test_wave4_oms_hardening import _StubGateway as ProtectionGateway

    with DBWriter(tmp_path / "execution.db") as writer:
        ensure_execution_schema(writer)
        _seed_entry(writer)
        gateway = ProtectionGateway()
        oms = OrderManagementSystem(writer=writer, gateway=gateway, enable_tp1_breakeven=True)
        symbol = "ETH/USDT:USDT"
        gateway.positions = [{
            "symbol": symbol, "side": "long", "contracts": 1, "markPrice": 3200,
        }]
        oms.handle_ws_positions(gateway.positions)
        writer.execute("UPDATE orders SET tp1_price=3150, avg_price=3000, protection_pending=0")
        send = gateway.emergency_close_position

        async def timeout(**kwargs: Any) -> dict[str, Any]:
            raise TimeoutError(kwargs["client_order_id"])

        gateway.emergency_close_position = timeout
        with pytest.raises(TimeoutError, match="pt_plan_eth_1_tp1"):
            asyncio.run(oms.process_tp1())
        # Intent persisted BEFORE send: tp1_sent=1 and IN_FLIGHT TP1 row block blind resend.
        assert writer.fetchall("SELECT tp1_sent FROM orders WHERE role='ENTRY'")[0][0] == 1
        assert (
            writer.fetchall("SELECT status FROM orders WHERE role='TP1'")[0][0] == "IN_FLIGHT"
        )
        gateway.emergency_close_position = send
        # While exchange lookup says TP1 is open/uncertain, no second MARKET is sent.
        asyncio.run(oms.process_tp1())
        assert gateway.emergency_closed == []

        # Only once exchange confirms OrderNotFound + zero fills + full qty can TP1 retry.
        async def missing_tp1(coid: str, symbol: str) -> dict[str, Any]:
            _ = symbol
            raise ccxt.OrderNotFound(coid)

        orig_lookup = gateway.fetch_order_by_client_id
        gateway.fetch_order_by_client_id = missing_tp1
        asyncio.run(oms.process_tp1())
        gateway.fetch_order_by_client_id = orig_lookup
        assert gateway.emergency_closed == [(symbol, "sell", 0.5)]
        record_fill(
            writer, fill_id="tp1", client_order_id="pt_plan_eth_1_tp1", exchange_order_id="emg_1",
            symbol=symbol, account_id="test_acc", mode="LIVE", side="SELL", price=3200,
            amount=0.5, fee=0, fee_currency="USDT", ts_ms=20,
        )
        gateway.positions[0].update(contracts=0.5, markPrice=2999)
        asyncio.run(oms.process_tp1())
        assert sorted((o["amount"], o["stopPrice"]) for o in gateway.open_orders) == [
            (0.5, 2900), (0.5, 3300),
        ]
        gateway.positions[0]["markPrice"] = 3050
        asyncio.run(oms.process_tp1())
        assert len(gateway.emergency_closed) == 1
        assert sorted(o["stopPrice"] for o in gateway.open_orders) == [3009.0, 3300]


@pytest.mark.parametrize(
    (
        "direction", "side", "close_side", "avg_p", "tick_size",
        "sl_p", "tp1_p", "tp_p", "mark_p", "expected_be",
    ),
    [
        ("LONG", "BUY", "sell", 3000.0, 0.0, 2900.0, 3150.0, 3300.0, 3050.0, 3009.0),
        ("SHORT", "SELL", "buy", 3000.0, 0.0, 3100.0, 2850.0, 2700.0, 2950.0, 2991.0),
        ("LONG", "BUY", "sell", 0.00600, 0.00001, 0.00570, 0.00650, 0.00700, 0.00620, 0.00602),
        ("SHORT", "SELL", "buy", 0.00600, 0.00001, 0.00630, 0.00550, 0.00500, 0.00580, 0.00598),
        ("LONG", "BUY", "sell", 0.00400, 0.00001, 0.00380, 0.00440, 0.00480, 0.00420, 0.00402),
        ("SHORT", "SELL", "buy", 0.00400, 0.00001, 0.00420, 0.00360, 0.00320, 0.00380, 0.00398),
    ],
)
def test_tp1_breakeven_buffer_above_fee_floor_long_and_short(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    direction: Literal["LONG", "SHORT"],
    side: Literal["BUY", "SELL"],
    close_side: Literal["buy", "sell"],
    avg_p: float,
    tick_size: float,
    sl_p: float,
    tp1_p: float,
    tp_p: float,
    mark_p: float,
    expected_be: float,
) -> None:
    from tests.test_wave4_oms_hardening import _StubGateway as ProtectionGateway

    assert ExecutionConfig().enable_tp1_breakeven is True
    with DBWriter(tmp_path / "execution.db") as writer:
        ensure_execution_schema(writer)
        symbol = "ETH/USDT:USDT"
        plan_id = f"pt_plan_{direction.lower()}"
        now_ms = 10
        writer.execute(
            """
            INSERT INTO orders (
                client_order_id, exchange_order_id, plan_id, symbol, side, order_type, status,
                price, amount, filled, avg_price, sl_price, tp_price, tp1_price, tp1_sent,
                created_at_ms, updated_at_ms, owner, role, reduce_only, position_side,
                account_id, mode, protection_pending
            ) VALUES (?, ?, ?, ?, ?, 'LIMIT', 'FILLED',
                      ?, 1.0, 1.0, ?, ?, ?, ?, 0, ?, ?, 'BOT', 'ENTRY', 0, 'BOTH',
                      'test_acc', 'LIVE', 0)
            """,
            (
                f"pt_{plan_id}_entry",
                "ex_entry_1",
                plan_id,
                symbol,
                side,
                avg_p,
                avg_p,
                sl_p,
                tp_p,
                tp1_p,
                now_ms,
                now_ms,
            ),
        )
        gateway = ProtectionGateway()
        gateway.tick_size = tick_size
        be_calls: list[tuple[str, float, Literal["LONG", "SHORT"]]] = []
        orig_format_be = gateway.format_be_price

        def spy_format_be(
            sym: str, price: float, *, direction: Literal["LONG", "SHORT"]
        ) -> float:
            be_calls.append((sym, price, direction))
            return orig_format_be(sym, price, direction=direction)

        monkeypatch.setattr(gateway, "format_be_price", spy_format_be)
        record_fill(
            writer,
            fill_id="entry_fill",
            client_order_id=f"pt_{plan_id}_entry",
            exchange_order_id="ex_entry_1",
            symbol=symbol,
            account_id="test_acc",
            mode="LIVE",
            side=side,
            price=avg_p,
            amount=1.0,
            fee=0.0,
            fee_currency="USDT",
            ts_ms=10,
        )
        oms = OrderManagementSystem(writer=writer, gateway=gateway, enable_tp1_breakeven=True)
        gateway.positions = [{
            "symbol": symbol,
            "side": direction.lower(),
            "contracts": 1.0,
            "markPrice": tp1_p,
        }]
        oms.handle_ws_positions(gateway.positions)
        asyncio.run(oms.process_tp1())
        assert gateway.emergency_closed == [(symbol, close_side, 0.5)]
        record_fill(
            writer,
            fill_id="tp1_fill",
            client_order_id=make_client_order_id(plan_id, "tp1"),
            exchange_order_id="emg_1",
            symbol=symbol,
            account_id="test_acc",
            mode="LIVE",
            side=close_side.upper(),
            price=tp1_p,
            amount=0.5,
            fee=0.0,
            fee_currency="USDT",
            ts_ms=20,
        )
        gateway.positions[0].update(contracts=0.5, markPrice=mark_p)
        asyncio.run(oms.process_tp1())
        expected_raw = avg_p * (1.0030 if direction == "LONG" else 0.9970)
        assert be_calls == [
            (symbol, pytest.approx(expected_raw), direction),
            (symbol, pytest.approx(expected_be), direction),
        ]
        assert abs(expected_be - avg_p) / avg_p >= 0.0030
        assert sorted(o["stopPrice"] for o in gateway.open_orders) == sorted([expected_be, tp_p])
        row = writer.fetchone(
            "SELECT tp1_sent, sl_price FROM orders WHERE client_order_id=?",
            (f"pt_{plan_id}_entry",),
        )
        assert row is not None and tuple(row) == (2, expected_be)


def test_tp1_lost_response_resolves_existing_partial_exit(tmp_path: Path) -> None:
    from tests.test_wave4_oms_hardening import _seed_entry
    from tests.test_wave4_oms_hardening import _StubGateway as ProtectionGateway

    with DBWriter(tmp_path / "execution.db") as writer:
        ensure_execution_schema(writer)
        _seed_entry(writer)
        gateway = ProtectionGateway()
        oms = OrderManagementSystem(writer=writer, gateway=gateway, enable_tp1_breakeven=True)
        symbol = "ETH/USDT:USDT"
        gateway.positions = [{
            "symbol": symbol, "side": "long", "contracts": 0.5, "markPrice": 2999,
        }]
        oms.handle_ws_positions(gateway.positions)
        writer.execute("UPDATE orders SET tp1_price=3150, avg_price=3000, protection_pending=0")
        record_fill(
            writer, fill_id="tp1", client_order_id="pt_plan_eth_1_tp1", exchange_order_id="close",
            symbol=symbol, account_id="test_acc", mode="LIVE", side="SELL", price=3200,
            amount=0.5, fee=0, fee_currency="USDT", ts_ms=20,
        )
        asyncio.run(oms.process_tp1())
        assert not gateway.emergency_closed
        assert writer.fetchone(
            "SELECT 1 FROM orders WHERE role='TP1' AND exchange_order_id='close'"
        )


def test_tp1_incomplete_ack_does_not_mark_sent_without_order_id(tmp_path: Path) -> None:
    import pytest

    from tests.test_wave4_oms_hardening import _seed_entry
    from tests.test_wave4_oms_hardening import _StubGateway as ProtectionGateway

    with DBWriter(tmp_path / "execution.db") as writer:
        ensure_execution_schema(writer)
        _seed_entry(writer)
        gateway = ProtectionGateway()
        oms = OrderManagementSystem(writer=writer, gateway=gateway, enable_tp1_breakeven=True)
        symbol = "ETH/USDT:USDT"
        gateway.positions = [{
            "symbol": symbol, "side": "long", "contracts": 1, "markPrice": 3200,
        }]
        oms.handle_ws_positions(gateway.positions)
        writer.execute("UPDATE orders SET tp1_price=3150, avg_price=3000, protection_pending=0")

        async def incomplete(**kwargs: Any) -> dict[str, Any]:
            return {"status": "closed"}

        gateway.emergency_close_position = incomplete
        with pytest.raises(ValueError, match="Missing"):
            asyncio.run(oms.process_tp1())
        # Incomplete ack keeps IN_FLIGHT intent (tp1_sent=1, exchange_order_id=NULL) for reconcile.
        assert writer.fetchall("SELECT tp1_sent FROM orders WHERE role='ENTRY'")[0][0] == 1
        tp1_rows = writer.fetchall(
            "SELECT status, exchange_order_id FROM orders WHERE role='TP1'"
        )
        assert [tuple(r) for r in tp1_rows] == [("IN_FLIGHT", None)]


def test_repair_uses_format_sl_and_format_be_instead_of_nearest_round(tmp_path: Path) -> None:
    from tests.test_wave4_oms_hardening import _StubGateway as ProtectionGateway

    with DBWriter(tmp_path / "execution.db") as writer:
        ensure_execution_schema(writer)
        symbol = "ETH/USDT:USDT"
        writer.execute(
            """INSERT INTO orders(client_order_id,exchange_order_id,account_id,mode,plan_id,
               symbol,side,order_type,status,price,amount,filled,avg_price,sl_price,tp_price,
               owner,role,created_at_ms,updated_at_ms,protection_pending)
               VALUES ('entry','oid','test_acc','LIVE','p_round',?,'BUY','LIMIT','FILLED',
                       100.0,1.0,1.0,100.0,99.006,110.0,'BOT','ENTRY',1,1,1)""",
            (symbol,),
        )
        record_fill(
            writer, fill_id="f1", client_order_id="entry", exchange_order_id="oid",
            symbol=symbol, account_id="test_acc", mode="LIVE", side="BUY",
            price=100.0, amount=1.0, fee=0.0, fee_currency="USDT", ts_ms=10,
        )
        gateway = ProtectionGateway()
        gateway.tick_size = 0.01
        gateway.positions = [{"symbol": symbol, "side": "long", "contracts": 1.0}]
        oms = OrderManagementSystem(writer=writer, gateway=gateway)
        assert asyncio.run(
            oms.verify_or_repair_protection(
                symbol=symbol,
                direction="LONG",
                expected_qty=1.0,
                sl_price=99.006,
                tp_price=110.0,
                plan_id="p_round",
                entry_coid="entry",
            )
        )
        # Normal SL uses outward floor (99.00), not nearest-round (99.01).
        sl_order = next(o for o in gateway.open_orders if o["info"]["type"] == "STOP_MARKET")
        assert sl_order["stopPrice"] == 99.00

        # BE stop above avg_price uses format_be_price ceil (100.31), not nearest-round (100.30).
        assert asyncio.run(
            oms.verify_or_repair_protection(
                symbol=symbol,
                direction="LONG",
                expected_qty=1.0,
                sl_price=100.304,
                tp_price=110.0,
                plan_id="p_round",
                entry_coid="entry",
            )
        )
        be_order = next(o for o in gateway.open_orders if o["info"]["type"] == "STOP_MARKET")
        assert be_order["stopPrice"] == 100.31


def test_process_tp1_cancels_partially_filled_entry_before_partial_close(tmp_path: Path) -> None:
    from tests.test_wave4_oms_hardening import _StubGateway as ProtectionGateway

    with DBWriter(tmp_path / "execution.db") as writer:
        ensure_execution_schema(writer)
        symbol = "ETH/USDT:USDT"
        plan_id = "p_partial"
        coid = make_client_order_id(plan_id, "entry")
        writer.execute(
            """INSERT INTO orders(client_order_id,exchange_order_id,account_id,mode,plan_id,
               symbol,side,order_type,status,price,amount,filled,avg_price,sl_price,tp_price,
               tp1_price,tp1_sent,owner,role,created_at_ms,updated_at_ms,protection_pending)
               VALUES (?,'oid_p','test_acc','LIVE',?,?,'BUY','LIMIT','PARTIALLY_FILLED',
                       3000.0,2.0,1.0,3000.0,2900.0,3300.0,3150.0,0,'BOT','ENTRY',1,1,0)""",
            (coid, plan_id, symbol),
        )
        record_fill(
            writer, fill_id="f_part", client_order_id=coid, exchange_order_id="oid_p",
            symbol=symbol, account_id="test_acc", mode="LIVE", side="BUY",
            price=3000.0, amount=1.0, fee=0.0, fee_currency="USDT", ts_ms=10,
        )
        gateway = ProtectionGateway()
        gateway.positions = [
            {"symbol": symbol, "side": "long", "contracts": 1.0, "markPrice": 3050.0}
        ]
        oms = OrderManagementSystem(writer=writer, gateway=gateway, enable_tp1_breakeven=True)
        oms.handle_ws_positions(gateway.positions)

        # Before tp1_price hits: keep remaining entry resting, do not submit TP1.
        asyncio.run(oms.process_tp1())
        assert gateway.cancelled == []
        assert gateway.emergency_closed == []

        # If cancel leaves order open in exchange snapshot, abort TP1 safely.
        gateway.positions[0]["markPrice"] = 3200.0

        async def still_open(order_id: str, symbol: str) -> dict[str, Any]:
            return {
                "id": order_id, "clientOrderId": coid, "symbol": symbol,
                "side": "buy", "status": "open", "amount": 2.0, "filled": 1.0,
            }

        gateway.fetch_order = still_open
        asyncio.run(oms.process_tp1())
        assert gateway.cancelled == ["oid_p"]
        assert gateway.emergency_closed == []

        # Once cancelled cleanly on exchange, submit TP1 for half of filled qty (0.5).
        async def cancelled_order(order_id: str, symbol: str) -> dict[str, Any]:
            return {
                "id": order_id, "clientOrderId": coid, "symbol": symbol,
                "side": "buy", "status": "canceled", "amount": 2.0, "filled": 1.0,
            }

        gateway.fetch_order = cancelled_order
        asyncio.run(oms.process_tp1())
        assert gateway.emergency_closed == [(symbol, "sell", 0.5)]
        record_fill(
            writer, fill_id="f_tp1", client_order_id=make_client_order_id(plan_id, "tp1"),
            exchange_order_id="emg_1", symbol=symbol, account_id="test_acc", mode="LIVE",
            side="SELL", price=3200.0, amount=0.5, fee=0.0, fee_currency="USDT", ts_ms=20,
        )
        gateway.positions[0].update(contracts=0.5, markPrice=3050.0)
        asyncio.run(oms.process_tp1())
        assert sorted(o["stopPrice"] for o in gateway.open_orders) == [3009.0, 3300.0]
        row = writer.fetchone(
            "SELECT status, tp1_sent, sl_price FROM orders WHERE client_order_id=?", (coid,)
        )
        assert row is not None and tuple(row) == ("CANCELLED", 2, 3009.0)


def test_incomplete_owned_sl_emergency_closes_while_foreign_untouched(tmp_path: Path) -> None:
    from tests.test_wave4_oms_hardening import _seed_entry
    from tests.test_wave4_oms_hardening import _StubGateway as ProtectionGateway

    with DBWriter(tmp_path / "execution.db") as writer:
        ensure_execution_schema(writer)
        _seed_entry(writer)
        gateway = ProtectionGateway()
        gateway.positions = [{"symbol": "ETH/USDT:USDT", "side": "long", "contracts": 1.0}]
        # Owned incomplete SL (qty=0.25 vs position=1.0)
        gateway.open_orders = [
            {
                "id": "ex_owned_partial_sl",
                "symbol": "ETH/USDT:USDT",
                "side": "sell",
                "type": "stop_market",
                "status": "open",
                "amount": 0.25,
                "remaining": 0.25,
                "stopPrice": 2900.0,
                "reduceOnly": True,
                "info": {
                    "orderId": "ex_owned_partial_sl",
                    "triggerOrderId": "oid",
                    "type": "STOP_MARKET",
                    "stopPrice": "2900.0",
                    "positionSide": "BOTH",
                    "reduceOnly": True,
                    "workingType": "MARK_PRICE",
                },
            }
        ]
        gateway.fail_sl = True
        oms = OrderManagementSystem(writer=writer, gateway=gateway)
        ok = asyncio.run(
            oms.verify_or_repair_protection(
                symbol="ETH/USDT:USDT",
                direction="LONG",
                expected_qty=1.0,
                sl_price=2900.0,
                tp_price=3300.0,
                plan_id="plan_eth_1",
                entry_coid="entry",
            )
        )
        assert ok is False
        assert "ex_owned_partial_sl" in gateway.cancelled
        assert gateway.emergency_closed == [("ETH/USDT:USDT", "sell", 1.0)]

        # Foreign SL order must NEVER be cancelled or touched
        gateway2 = ProtectionGateway()
        gateway2.positions = [{"symbol": "ETH/USDT:USDT", "side": "long", "contracts": 1.0}]
        gateway2.open_orders = [
            {
                "id": "ex_foreign_sl",
                "symbol": "ETH/USDT:USDT",
                "side": "sell",
                "type": "stop_market",
                "status": "open",
                "amount": 0.25,
                "remaining": 0.25,
                "stopPrice": 2900.0,
                "reduceOnly": True,
                "info": {
                    "orderId": "ex_foreign_sl",
                    "type": "STOP_MARKET",
                    "stopPrice": "2900.0",
                    "positionSide": "BOTH",
                    "reduceOnly": True,
                },
            }
        ]
        oms2 = OrderManagementSystem(writer=writer, gateway=gateway2)
        ok2 = asyncio.run(
            oms2.verify_or_repair_protection(
                symbol="ETH/USDT:USDT",
                direction="LONG",
                expected_qty=1.0,
                sl_price=2900.0,
                tp_price=3300.0,
                plan_id="plan_eth_1",
                entry_coid="entry",
            )
        )
        assert ok2 is False
        assert gateway2.cancelled == []
        assert gateway2.emergency_closed == []


def test_manual_unfilled_order_reserves_full_notional_in_exposure(tmp_path: Path) -> None:
    from pt_platform.storage.execution_store import upsert_order_conn

    with DBWriter(tmp_path / "execution.db") as writer:
        ensure_execution_schema(writer)
        with writer.transaction() as conn:
            upsert_order_conn(
                conn,
                {
                    "id": "manual_open_1",
                    "symbol": "SOL/USDT:USDT",
                    "side": "buy",
                    "type": "limit",
                    "status": "open",
                    "amount": 10.0,
                    "filled": 0.0,
                    "remaining": None,
                    "price": 100.0,
                },
                account_id="bingx_live",
                mode="LIVE",
                now_ms=1_000,
            )
        oms = OrderManagementSystem(writer=writer, gateway=_StubGateway())
        known, slots, exp, conflict = oms.compute_reserved_risk(
            symbol="BTC/USDT:USDT", target_pos_side="BOTH", quote_mark=50_000.0
        )
        assert (known, slots, exp, conflict) == (True, 1, 1000.0, False)


def test_corrupt_nan_position_payload_preserves_position_and_blocks_admission(
    tmp_path: Path,
) -> None:
    with DBWriter(tmp_path / "execution.db") as writer:
        ensure_execution_schema(writer)
        gw = _StubGateway()
        oms = OrderManagementSystem(writer=writer, gateway=gw)
        oms.reconciled = True
        oms.handle_ws_positions(
            [
                {
                    "symbol": "BTC/USDT:USDT",
                    "side": "long",
                    "contracts": 1.0,
                    "entryPrice": 50_000.0,
                    "markPrice": 50_100.0,
                    "timestamp": 1_000,
                }
            ]
        )
        # Corrupt/NaN WS payload must NOT delete position or write close watermark
        oms.handle_ws_positions(
            [
                {
                    "symbol": "BTC/USDT:USDT",
                    "side": "long",
                    "contracts": "NaN",
                    "timestamp": 2_000,
                }
            ]
        )
        row = writer.fetchone("SELECT amount FROM positions WHERE symbol='BTC/USDT:USDT'")
        assert row is not None and float(row["amount"]) == 1.0
        assert oms.reconciled is False

        # Corrupt REST position during startup_reconciliation must preserve existing position
        gw.positions = [{"symbol": "BTC/USDT:USDT", "side": "long", "contracts": None}]
        assert asyncio.run(oms.startup_reconciliation()) is False
        row2 = writer.fetchone("SELECT amount FROM positions WHERE symbol='BTC/USDT:USDT'")
        assert row2 is not None and float(row2["amount"]) == 1.0
        assert oms.reconciled is False


def test_fresh_position_marks_immediately_reflected_in_exposure(tmp_path: Path) -> None:
    import time

    from pt_platform.execution.position_sampling import record_snapshot
    from pt_platform.storage.trade_journal import record_position_mark

    base_ms = int(time.time() * 1000) - 5_000
    with DBWriter(tmp_path / "execution.db") as writer:
        ensure_execution_schema(writer)
        oms = OrderManagementSystem(writer=writer, gateway=_StubGateway())
        oms.handle_ws_positions(
            [
                {
                    "symbol": "ETH/USDT:USDT",
                    "side": "long",
                    "contracts": 2.0,
                    "entryPrice": 100.0,
                    "markPrice": 100.0,
                    "timestamp": base_ms,
                }
            ]
        )
        assert oms.compute_reserved_risk(
            symbol="SOL/USDT:USDT", target_pos_side="BOTH", quote_mark=50.0
        )[2] == 200.0

        writer.execute("UPDATE positions SET opened_at_ms=?", (base_ms,))
        with writer.transaction() as conn:
            record_position_mark(
                conn, "bingx_live", "LIVE", "ETH/USDT:USDT", "BOTH", "LONG", base_ms + 1_000, 150.0
            )
        assert oms.compute_reserved_risk(
            symbol="SOL/USDT:USDT", target_pos_side="BOTH", quote_mark=50.0
        )[2] == 300.0

        record_snapshot(
            writer,
            [{"symbol": "ETH/USDT:USDT", "side": "long", "contracts": 2.0, "markPrice": 160.0}],
            account_id="bingx_live",
            mode="LIVE",
            hedged=False,
            request_started_ms=base_ms + 1_500,
            observed_at_ms=base_ms + 2_000,
        )
        assert oms.compute_reserved_risk(
            symbol="SOL/USDT:USDT", target_pos_side="BOTH", quote_mark=50.0
        )[2] == 320.0
        writer.execute("UPDATE positions SET event_ts_ms=?", (base_ms + 3_000,))
        record_snapshot(
            writer,
            [{"symbol": "ETH/USDT:USDT", "side": "long", "contracts": 2.0, "markPrice": 1.0}],
            account_id="bingx_live", mode="LIVE", hedged=False,
            request_started_ms=base_ms + 2_500, observed_at_ms=base_ms + 4_000,
        )
        assert oms.compute_reserved_risk(
            symbol="SOL/USDT:USDT", target_pos_side="BOTH", quote_mark=50.0
        )[2] == 320.0


def test_order_status_never_regresses_from_filled_to_stale_cancelled(tmp_path: Path) -> None:
    from pt_platform.storage.execution_store import upsert_order_conn

    with DBWriter(tmp_path / "execution.db") as writer:
        ensure_execution_schema(writer)
        with writer.transaction() as conn:
            upsert_order_conn(
                conn,
                {
                    "id": "ord_mono",
                    "clientOrderId": "c_mono",
                    "symbol": "BTC/USDT:USDT",
                    "side": "buy",
                    "status": "closed",
                    "amount": 1.0,
                    "filled": 1.0,
                    "timestamp": 200,
                },
                account_id="bingx_live",
                mode="LIVE",
                now_ms=200,
            )
            upsert_order_conn(
                conn,
                {
                    "id": "ord_mono",
                    "clientOrderId": "c_mono",
                    "symbol": "BTC/USDT:USDT",
                    "side": "buy",
                    "status": "canceled",
                    "amount": 1.0,
                    "filled": 0.0,
                    "timestamp": 100,
                },
                account_id="bingx_live",
                mode="LIVE",
                now_ms=300,
            )
        row = writer.fetchone(
            "SELECT status, filled FROM orders WHERE exchange_order_id='ord_mono'"
        )
        assert row is not None and tuple(row) == ("FILLED", 1.0)


def test_unknown_fee_none_and_subsequent_enrichment_without_duplicate_volume(
    tmp_path: Path,
) -> None:
    from tests.test_wave4_oms_hardening import _seed_entry

    with DBWriter(tmp_path / "execution.db") as writer:
        ensure_execution_schema(writer)
        _seed_entry(writer)
        gw = _StubGateway()
        gw.account_id = "test_acc"
        sym = "ETH/USDT:USDT"
        # First event has no fee -> stored as NULL, fee_incomplete=1
        trades: list[dict[str, Any]] = [
            {
                "id": "t_close_1",
                "symbol": sym,
                "order": "oid_tp",
                "side": "sell",
                "timestamp": 20,
                "price": 3100.0,
                "amount": 1.0,
                "fee": {},
            }
        ]

        async def fetch_trades(
            symbol: str, *, since: int | None = None, limit: int = 100
        ) -> list[dict[str, Any]]:
            _ = (symbol, since, limit)
            return list(trades)

        gw.fetch_my_trades = fetch_trades
        oms = OrderManagementSystem(writer=writer, gateway=gw)
        assert asyncio.run(oms.sync_recent_fills(sym)) == 1
        f_row = writer.fetchone("SELECT fee, amount FROM fills WHERE fill_id='t_close_1'")
        assert f_row is not None and f_row["fee"] is None and f_row["amount"] == 1.0
        pnl1 = writer.fetchone("SELECT fee_incomplete, fee_total FROM trades_pnl")
        assert pnl1 is not None and tuple(pnl1) == (1, 0.0)

        # Later event on same trade_id supplies fee=0.12 -> updates fee, no volume duplication!
        trades[0]["fee"] = {"cost": 0.12, "currency": "USDT"}
        assert asyncio.run(oms.sync_recent_fills(sym)) == 1
        f_row2 = writer.fetchone("SELECT fee, amount FROM fills WHERE fill_id='t_close_1'")
        assert f_row2 is not None and f_row2["fee"] == pytest.approx(0.12)
        tot_amt = writer.fetchone("SELECT SUM(amount) FROM fills WHERE fill_id='t_close_1'")
        assert tot_amt is not None and tot_amt[0] == 1.0
        pnl2 = writer.fetchone("SELECT fee_incomplete, fee_total, net_pnl FROM trades_pnl")
        assert pnl2 is not None and pnl2["fee_incomplete"] == 0
        assert pnl2["fee_total"] == pytest.approx(0.12)
        assert pnl2["net_pnl"] == pytest.approx(99.88)


def test_late_bot_order_binding_automatically_updates_pnl(tmp_path: Path) -> None:
    with DBWriter(tmp_path / "execution.db") as writer:
        ensure_execution_schema(writer)
        gw = _StubGateway()
        oms = OrderManagementSystem(writer=writer, gateway=gw)
        sym = "SOL/USDT:USDT"
        # BOT entry order initially IN_FLIGHT with exchange_order_id=NULL
        oms.persist_queued_order(
            OrderState(
                client_order_id="pt_late_entry",
                exchange_order_id=None,
                plan_id="p_late",
                symbol=sym,
                side="BUY",
                order_type="LIMIT",
                status=OrderStatus.IN_FLIGHT,
                price=100.0,
                amount=1.0,
                filled=0.0,
                avg_price=None,
                sl_price=95.0,
                tp_price=110.0,
                created_at_ms=1_000,
                updated_at_ms=1_000,
                owner="BOT",
                role="ENTRY",
                account_id="bingx_live",
                mode="LIVE",
            )
        )
        # Fills arrive first with exchange_order_id='ex_late' (not yet linked to pt_late_entry)
        record_fill(
            writer,
            fill_id="f_late_in",
            client_order_id=None,
            exchange_order_id="ex_late",
            symbol=sym,
            side="BUY",
            price=100.0,
            amount=1.0,
            fee=0.1,
            fee_currency="USDT",
            ts_ms=1_100,
            account_id="bingx_live",
            mode="LIVE",
        )
        record_fill(
            writer,
            fill_id="f_late_out",
            client_order_id=None,
            exchange_order_id="ex_late_tp",
            symbol=sym,
            side="SELL",
            price=110.0,
            amount=1.0,
            fee=0.1,
            fee_currency="USDT",
            ts_ms=1_200,
            account_id="bingx_live",
            mode="LIVE",
        )
        reconstruct_trades_pnl_from_fills(writer, sym, account_id="bingx_live", mode="LIVE")
        assert writer.fetchone("SELECT net_pnl FROM trades_pnl") is None

        # Later resolve_non_terminal_orders binds exchange_order_id -> +9.8 USDT appears!
        async def fetch_by_coid(coid: str, symbol: str) -> dict[str, Any]:
            return {
                "id": "ex_late",
                "clientOrderId": coid,
                "symbol": symbol,
                "side": "buy",
                "type": "limit",
                "status": "closed",
                "amount": 1.0,
                "filled": 1.0,
                "average": 100.0,
            }

        gw.fetch_order_by_client_id = fetch_by_coid
        asyncio.run(oms.resolve_non_terminal_orders())
        pnl_row = writer.fetchone("SELECT plan_id, net_pnl FROM trades_pnl")
        assert pnl_row is not None
        assert pnl_row["plan_id"] == "p_late"
        assert float(pnl_row["net_pnl"]) == pytest.approx(9.8)


def test_tp1_invalid_after_tick_rounding_is_discarded(tmp_path: Path) -> None:
    from unittest.mock import AsyncMock

    from pt_platform.core.types import TradePlan
    from pt_platform.strategies.common import round_tick
    from tests.test_wave4_oms_hardening import _StubGateway as ProtectionGateway

    with DBWriter(tmp_path / "execution.db") as writer:
        ensure_execution_schema(writer)
        gw = ProtectionGateway()
        gw.tick_size = 0.1
        gw.format_price = lambda symbol, price: round_tick(price, 0.1, mode="nearest")
        gw.create_entry_order = AsyncMock(
            return_value={"id": "ex_1", "status": "open", "amount": 1.0, "filled": 0.0}
        )
        oms = OrderManagementSystem(writer=writer, gateway=gw, enable_tp1_breakeven=True)
        plan = TradePlan(
            plan_id="p_tp1_round",
            symbol="SOL/USDT:USDT",
            tf="1h",
            strategy="profile_strategy",
            strategy_bar_ts=1,
            direction="LONG",
            entry_mode="POST_ONLY",
            entry_price=100.0,
            sl_price=95.0,
            tp_price=110.0,
            created_at_ms=10,
            expires_at_ms=9_000_000_000_000,
            risk_scale=0.5,
            reason="test",
            meta_json=(
                '{"policy_version":"profile-2026","setup_type":"PURE_BASE",'
                '"setup_class":"AUTO_LIMIT","entry_origin":"FRVP_POC",'
                '"target_source":"SAME_TF_POC","risk_scale":0.5,"tp1_price":100.04}'
            ),
        )
        status = asyncio.run(
            oms.execute_plan(plan=plan, recheck_before_send=AsyncMock(return_value=(1.0, "OK")))
        )
        assert status == OrderStatus.WORKING
        row = writer.fetchone("SELECT tp1_price FROM orders WHERE plan_id='p_tp1_round'")
        assert row is not None and row["tp1_price"] is None


def test_tp1_timeout_persists_intent_and_second_cycle_never_double_sends(tmp_path: Path) -> None:
    from tests.test_wave4_oms_hardening import _seed_entry
    from tests.test_wave4_oms_hardening import _StubGateway as ProtectionGateway

    with DBWriter(tmp_path / "execution.db") as writer:
        ensure_execution_schema(writer)
        _seed_entry(writer)
        gateway = ProtectionGateway()
        oms = OrderManagementSystem(writer=writer, gateway=gateway, enable_tp1_breakeven=True)
        symbol = "ETH/USDT:USDT"
        gateway.positions = [
            {"symbol": symbol, "side": "long", "contracts": 1.0, "markPrice": 3200.0}
        ]
        oms.handle_ws_positions(gateway.positions)
        writer.execute("UPDATE orders SET tp1_price=3150, avg_price=3000, protection_pending=0")

        calls = 0

        async def timeout_once(**_kw: Any) -> dict[str, Any]:
            nonlocal calls
            calls += 1
            raise TimeoutError("network uncertain")

        async def timeout_lookup(coid: str, symbol: str) -> dict[str, Any]:
            _ = (coid, symbol)
            raise TimeoutError("lookup timeout")

        gateway.emergency_close_position = timeout_once
        gateway.fetch_order_by_client_id = timeout_lookup
        with pytest.raises(TimeoutError):
            asyncio.run(oms.process_tp1())
        assert calls == 1

        # Second cycle must NOT send a second MARKET 50% order while exchange state is uncertain!
        asyncio.run(oms.process_tp1())
        assert calls == 1


def test_emergency_close_timeout_persists_in_flight_and_blocks_duplicate_post_until_reconciled(
    tmp_path: Path,
) -> None:
    import ccxt

    from tests.test_wave4_oms_hardening import _seed_entry
    from tests.test_wave4_oms_hardening import _StubGateway as ProtectionGateway

    with DBWriter(tmp_path / "execution.db") as writer:
        ensure_execution_schema(writer)
        _seed_entry(writer)
        gateway = ProtectionGateway()
        symbol = "ETH/USDT:USDT"
        gateway.positions = [
            {"symbol": symbol, "side": "long", "contracts": 1.0, "markPrice": 3000.0}
        ]
        gateway.fail_sl = True
        oms = OrderManagementSystem(writer=writer, gateway=gateway)

        emg_calls = 0

        async def emergency_send(**kw: Any) -> dict[str, Any]:
            nonlocal emg_calls
            emg_calls += 1
            if emg_calls == 1:
                raise ccxt.RequestTimeout("emergency close timeout")
            return {
                "id": "emg_ex_2",
                "clientOrderId": kw["client_order_id"],
                "symbol": kw["symbol"],
                "side": kw["close_side"],
                "type": "market",
                "status": "closed",
                "amount": kw["amount"],
                "filled": kw["amount"],
                "reduceOnly": True,
                "positionSide": "BOTH",
            }

        lookup_calls = 0

        async def lookup_order(coid: str, symbol: str) -> dict[str, Any]:
            nonlocal lookup_calls
            lookup_calls += 1
            _ = (coid, symbol)
            if lookup_calls == 1:
                raise ccxt.RequestTimeout("lookup uncertain")
            raise ccxt.OrderNotFound("verified absent")

        gateway.emergency_close_position = emergency_send
        gateway.fetch_order_by_client_id = lookup_order

        # 1st attempt: IN_FLIGHT row persisted before POST; POST raises RequestTimeout.
        ok1 = asyncio.run(
            oms.verify_or_repair_protection(
                symbol=symbol,
                direction="LONG",
                expected_qty=1.0,
                sl_price=2900.0,
                tp_price=3300.0,
                plan_id="plan_eth_1",
                entry_coid="entry",
            )
        )
        assert ok1 is False
        assert emg_calls == 1
        row = writer.fetchone(
            "SELECT status, owner, role, client_order_id FROM orders WHERE role='EMERGENCY'"
        )
        assert row is not None
        assert (str(row["status"]), str(row["owner"]), str(row["role"])) == (
            "IN_FLIGHT",
            "BOT",
            "EMERGENCY",
        )
        coid_emg = str(row["client_order_id"])

        # 2nd attempt: uncertain lookup MUST block duplicate POST.
        ok2 = asyncio.run(
            oms.verify_or_repair_protection(
                symbol=symbol,
                direction="LONG",
                expected_qty=1.0,
                sl_price=2900.0,
                tp_price=3300.0,
                plan_id="plan_eth_1",
                entry_coid="entry",
            )
        )
        assert ok2 is False
        assert emg_calls == 1

        # 3rd attempt: OrderNotFound + zero fills + full qty intact reconciles #1 -> REJECTED
        # and allocates a FRESH sequenced client_order_id (#2 -> FILLED).
        ok3 = asyncio.run(
            oms.verify_or_repair_protection(
                symbol=symbol,
                direction="LONG",
                expected_qty=1.0,
                sl_price=2900.0,
                tp_price=3300.0,
                plan_id="plan_eth_1",
                entry_coid="entry",
            )
        )
        assert ok3 is False
        assert emg_calls == 2
        all_emg = writer.fetchall(
            """SELECT client_order_id, status, exchange_order_id FROM orders
               WHERE role='EMERGENCY' ORDER BY created_at_ms ASC, client_order_id ASC"""
        )
        assert len(all_emg) == 2
        assert str(all_emg[0]["client_order_id"]) == coid_emg
        assert str(all_emg[0]["status"]) == "REJECTED"
        assert str(all_emg[1]["client_order_id"]) != coid_emg
        assert str(all_emg[1]["status"]) == "FILLED"
        assert str(all_emg[1]["exchange_order_id"]) == "emg_ex_2"


def test_emergency_close_empty_position_snapshot_and_working_row_block_retry(
    tmp_path: Path,
) -> None:
    from unittest.mock import AsyncMock

    import ccxt

    from tests.test_wave4_oms_hardening import _seed_entry
    from tests.test_wave4_oms_hardening import _StubGateway as ProtectionGateway

    with DBWriter(tmp_path / "execution.db") as writer:
        ensure_execution_schema(writer)
        _seed_entry(writer)
        gateway = ProtectionGateway()
        symbol = "ETH/USDT:USDT"
        gateway.positions = [
            {"symbol": symbol, "side": "long", "contracts": 1.0, "markPrice": 3000.0}
        ]
        gateway.fail_sl = True
        oms = OrderManagementSystem(writer=writer, gateway=gateway)

        # Seed an IN_FLIGHT EMERGENCY row
        writer.execute(
            """INSERT INTO orders (
                client_order_id, account_id, mode, exchange_order_id,
                plan_id, symbol, side, order_type, owner, role,
                reduce_only, position_side, status, price, amount, filled,
                created_at_ms, updated_at_ms, raw_error
            ) VALUES ('pt_emg_1', ?, ?, NULL, 'plan_eth_1', ?, 'SELL', 'MARKET',
                      'BOT', 'EMERGENCY', 1, 'BOTH', 'IN_FLIGHT', NULL, 1.0, 0.0, 1, 1, '')""",
            (oms.account_id, oms.mode, symbol),
        )
        gateway.fetch_order_by_client_id = AsyncMock(side_effect=ccxt.OrderNotFound("missing"))
        orig_fetch_positions = gateway.fetch_positions
        pos_calls = 0

        async def flaky_positions(symbols: list[str] | None = None) -> list[dict[str, Any]]:
            nonlocal pos_calls
            pos_calls += 1
            # Call 1 is repair() initial qty, call 2 is current_qty(), call 3 is inside
            # _reconcile_emergency_in_flight() after OrderNotFound.
            if pos_calls == 3:
                return []
            return await orig_fetch_positions(symbols)

        emg_calls = 0

        async def count_emg(**_kw: Any) -> dict[str, Any]:
            nonlocal emg_calls
            emg_calls += 1
            return {}

        gateway.fetch_positions = flaky_positions
        gateway.emergency_close_position = count_emg
        ok = asyncio.run(
            oms.verify_or_repair_protection(
                symbol=symbol,
                direction="LONG",
                expected_qty=1.0,
                sl_price=2900.0,
                tp_price=3300.0,
                plan_id="plan_eth_1",
                entry_coid="entry",
            )
        )
        assert ok is False
        assert emg_calls == 0
        assert pos_calls >= 3
        gateway.fetch_order_by_client_id.assert_awaited_once()
        row = writer.fetchone("SELECT status FROM orders WHERE client_order_id='pt_emg_1'")
        assert row is not None and str(row["status"]) == "IN_FLIGHT"

        # Transitioning prior EMERGENCY to WORKING must ALSO block duplicate POST.
        writer.execute("UPDATE orders SET status='WORKING' WHERE client_order_id='pt_emg_1'")
        gateway.fetch_positions = orig_fetch_positions
        ok_w = asyncio.run(
            oms.verify_or_repair_protection(
                symbol=symbol,
                direction="LONG",
                expected_qty=1.0,
                sl_price=2900.0,
                tp_price=3300.0,
                plan_id="plan_eth_1",
                entry_coid="entry",
            )
        )
        assert ok_w is False
        assert emg_calls == 0


def test_compute_portfolio_risk_preserves_filled_risk_before_position_snapshot(
    tmp_path: Path,
) -> None:
    from tests.test_wave4_oms_hardening import _StubGateway as ProtectionGateway

    with DBWriter(tmp_path / "execution.db") as writer:
        ensure_execution_schema(writer)
        oms = OrderManagementSystem(writer=writer, gateway=ProtectionGateway())
        # amount=10, entry=100, sl=99 -> total risk = 10.0 USDT even before positions arrives.
        writer.execute(
            """INSERT INTO orders (
                client_order_id, account_id, mode, plan_id, symbol, side, order_type,
                owner, role, position_side, status, price, sl_price, amount, filled,
                created_at_ms, updated_at_ms
            ) VALUES ('e_pf', ?, ?, 'plan_pf', 'ETH/USDT:USDT', 'BUY', 'LIMIT',
                      'BOT', 'ENTRY', 'BOTH', 'PARTIALLY_FILLED', 100.0, 99.0, 10.0, 6.0, 1, 1)""",
            (oms.account_id, oms.mode),
        )
        risk_partial, _ = oms.compute_portfolio_risk(now_ms=10_000)
        assert risk_partial == pytest.approx(10.0)

        writer.execute(
            "UPDATE orders SET status='FILLED', filled=10.0 WHERE client_order_id='e_pf'"
        )
        risk_filled_no_pos, _ = oms.compute_portfolio_risk(now_ms=10_000)
        assert risk_filled_no_pos == pytest.approx(10.0)

        # A cached SL without linked protection leaves the full position at risk.
        writer.execute(
            """INSERT INTO positions (
                account_id, mode, symbol, position_side, side, amount, entry_price, sl_price,
                origin, event_ts_ms, updated_at_ms
            ) VALUES (?, ?, 'ETH/USDT:USDT', 'BOTH', 'LONG', 10.0, 100.0, 99.0, 'BOT', 2, 2)""",
            (oms.account_id, oms.mode),
        )
        risk_with_pos, _ = oms.compute_portfolio_risk(now_ms=10_000)
        assert risk_with_pos == pytest.approx(1000.0)

        # Once position is closed via trades_pnl, risk drops to 0.0.
        writer.execute("UPDATE positions SET amount=0.0 WHERE symbol='ETH/USDT:USDT'")
        writer.execute(
            """INSERT INTO trades_pnl (
                trade_id, account_id, mode, plan_id, symbol, position_side, side,
                entry_price, exit_price, amount, gross_pnl, fee_total, net_pnl, fee_currency,
                opened_at_ms, closed_at_ms
            ) VALUES ('t_pf', ?, ?, 'plan_pf', 'ETH/USDT:USDT', 'BOTH', 'LONG',
                      100.0, 101.0, 10.0, 10.0, 0.0, 10.0, 'USDT', 1, 5_000)""",
            (oms.account_id, oms.mode),
        )
        risk_closed, _ = oms.compute_portfolio_risk(now_ms=10_000)
        assert risk_closed == pytest.approx(0.0)


def test_sl_in_flight_before_post_and_no_fallback_on_network_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Durable IN_FLIGHT written before SL POST; no fallback POST on NetworkError."""
    import ccxt

    from tests.test_wave4_oms_hardening import _seed_entry
    from tests.test_wave4_oms_hardening import _StubGateway as ProtectionGateway

    symbol = "ETH/USDT:USDT"
    with DBWriter(tmp_path / "exec.db") as writer:
        ensure_execution_schema(writer)
        _seed_entry(writer)
        gw = ProtectionGateway()
        gw.positions = [{"symbol": symbol, "side": "long", "contracts": 1.0}]
        oms = OrderManagementSystem(writer=writer, gateway=gw)
        attempts: list[float] = []
        in_flight_seen_during_post = False
        reconcile_calls = 0
        orig_fetch = gw.fetch_open_orders

        async def tracked_fetch(sym: str) -> list[dict[str, Any]]:
            nonlocal reconcile_calls
            reconcile_calls += 1
            return await orig_fetch(sym)

        async def timeout_on_sl(**kwargs: Any) -> dict[str, Any]:
            nonlocal in_flight_seen_during_post
            if kwargs["kind"] == "STOP_MARKET":
                attempts.append(kwargs["trigger_price"])
                row = writer.fetchone(
                    "SELECT status FROM orders WHERE client_order_id=? AND role='SL'",
                    (kwargs["client_order_id"],),
                )
                in_flight_seen_during_post = row is not None and row["status"] == "IN_FLIGHT"
                raise ccxt.RequestTimeout("simulated timeout")
            return {
                "id": "tp_1",
                "clientOrderId": kwargs["client_order_id"],
                "symbol": kwargs["symbol"],
                "side": kwargs["close_side"],
                "type": kwargs["kind"],
                "status": "open",
                "amount": kwargs["amount"],
                "filled": 0.0,
                "remaining": kwargs["amount"],
                "stopPrice": kwargs["trigger_price"],
                "triggerPrice": kwargs["trigger_price"],
                "info": {"positionSide": "BOTH", "type": kwargs["kind"]},
            }

        monkeypatch.setattr(gw, "fetch_open_orders", tracked_fetch)
        monkeypatch.setattr(gw, "place_protection_order", timeout_on_sl)
        ok = asyncio.run(
            oms.verify_or_repair_protection(
                symbol=symbol,
                direction="LONG",
                expected_qty=1.0,
                sl_price=2900.0,
                tp_price=3300.0,
                plan_id="plan_eth_1",
                entry_coid="entry",
                fallback_sl_price=2950.0,
            )
        )
        assert ok is False
        assert in_flight_seen_during_post is True
        assert attempts == [2900.0]
        assert reconcile_calls >= 2

    with DBWriter(tmp_path / "exec_rej.db") as writer2:
        ensure_execution_schema(writer2)
        _seed_entry(writer2)
        gw2 = ProtectionGateway()
        gw2.positions = [{"symbol": symbol, "side": "long", "contracts": 1.0}]
        oms2 = OrderManagementSystem(writer=writer2, gateway=gw2)
        rej_attempts: list[float] = []
        fb_in_flight = False

        async def reject_first_sl(**kwargs: Any) -> dict[str, Any]:
            nonlocal fb_in_flight
            if kwargs["kind"] == "STOP_MARKET":
                rej_attempts.append(kwargs["trigger_price"])
                row = writer2.fetchone(
                    "SELECT status FROM orders WHERE client_order_id=? AND role='SL'",
                    (kwargs["client_order_id"],),
                )
                if len(rej_attempts) == 1:
                    assert row is not None and row["status"] == "IN_FLIGHT"
                    raise ccxt.InvalidOrder("would trigger immediately")
                fb_in_flight = row is not None and row["status"] == "IN_FLIGHT"
            oid = f"prot_{len(rej_attempts)}_{kwargs['kind']}"
            ord_obj = {
                "id": oid,
                "clientOrderId": kwargs["client_order_id"],
                "symbol": kwargs["symbol"],
                "side": kwargs["close_side"],
                "type": kwargs["kind"].lower(),
                "status": "open",
                "amount": kwargs["amount"],
                "filled": 0.0,
                "remaining": kwargs["amount"],
                "stopPrice": kwargs["trigger_price"],
                "triggerPrice": kwargs["trigger_price"],
                "reduceOnly": True,
                "info": {
                    "orderId": oid,
                    "positionSide": "BOTH",
                    "type": kwargs["kind"],
                    "workingType": "MARK_PRICE",
                    "stopPrice": str(kwargs["trigger_price"]),
                    "reduceOnly": True,
                },
            }
            gw2.open_orders.append(ord_obj)
            return ord_obj

        monkeypatch.setattr(gw2, "place_protection_order", reject_first_sl)
        ok2 = asyncio.run(
            oms2.verify_or_repair_protection(
                symbol=symbol,
                direction="LONG",
                expected_qty=1.0,
                sl_price=2900.0,
                tp_price=3300.0,
                plan_id="plan_eth_1",
                entry_coid="entry",
                fallback_sl_price=2950.0,
            )
        )
        assert ok2 is True
        assert rej_attempts == [2900.0, 2950.0]
        assert fb_in_flight is True
        orphan_sl = writer2.fetchone(
            "SELECT COUNT(*) FROM orders WHERE status='IN_FLIGHT' AND role='SL'"
        )
        assert orphan_sl is not None and int(orphan_sl[0]) == 0


def test_r46_stop_risk_blocks_widening_and_allows_tightening(tmp_path: Path) -> None:
    from decimal import Decimal

    from pt_platform.execution.protection import StopRisk, load_stop_risk

    with DBWriter(tmp_path / "exec.db") as writer:
        ensure_execution_schema(writer)
        now_ms = 1_700_000_000_000
        with writer.transaction() as conn:
            conn.execute(
                """INSERT INTO orders (
                    client_order_id, account_id, mode, plan_id, symbol, side, order_type,
                    owner, role, reduce_only, position_side, status, price, amount, filled,
                    sl_price, confirmed_money_risk, created_at_ms, updated_at_ms
                ) VALUES (
                    'coid_r46', 'acct', 'LIVE', 'p_r46', 'BTC/USDT:USDT', 'BUY', 'LIMIT',
                    'BOT', 'ENTRY', 0, 'BOTH', 'PARTIALLY_FILLED', 100.0, 2.0, 1.0,
                    95.0, NULL, ?, ?
                )""",
                (now_ms, now_ms),
            )
        scope = ("acct", "LIVE", "BTC/USDT:USDT", "BOTH", "p_r46")
        writer.execute(
            """INSERT INTO fills (fill_id, account_id, mode, client_order_id, symbol,
               position_side, side, price, amount, fee, fee_currency, ts_ms)
               VALUES ('fill', 'acct', 'LIVE', 'coid_r46', 'BTC/USDT:USDT',
                       'BOTH', 'BUY', 100, 1, 0, 'USDT', ?)""", (now_ms,)
        )

        def load(qty: float) -> StopRisk:
            return load_stop_risk(writer, scope, 100.0, qty, 1, lambda price, _: price)

        load(1.0).confirm(95.0)
        writer.execute("UPDATE fills SET amount=2")
        writer.execute("UPDATE orders SET filled=2, status='FILLED'")
        guard = load(2.0)
        guard.confirm(95.0)
        assert guard.money(90.0) == Decimal("20.0")
        with pytest.raises(ValueError, match="R-46"):
            guard.confirm(94.0)
        guard.confirm(97.0)
        reduced = load(0.5)
        with pytest.raises(ValueError, match="R-46"):
            reduced.confirm(95.0)
        reduced.confirm(100.2)
        restored = load(0.5)
        with pytest.raises(ValueError, match="R-46"):
            restored.confirm(100.1)


def test_cancel_entry_does_not_clobber_raced_fill_or_missing_ex_id_and_rejects_nan_scale(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from dataclasses import replace
    from unittest.mock import AsyncMock

    import ccxt

    from pt_platform.core.json_codec import dumps_str
    from pt_platform.execution.entry_policy import profile_rejection
    from tests.test_profile_execution import _plan
    from tests.test_wave4_oms_hardening import _StubGateway as ProtectionGateway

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
    assert profile_rejection(
        replace(_plan("1h"), risk_scale=float("nan"), meta_json=nan_meta)
    ) == "INVALID_PROFILE_RISK_SCALE"

    with DBWriter(tmp_path / "exec_race.db") as writer:
        ensure_execution_schema(writer)
        gw = ProtectionGateway()
        monkeypatch.setattr(gw, "cancel_order", AsyncMock(side_effect=ccxt.OrderNotFound("gone")))
        monkeypatch.setattr(
            gw,
            "fetch_order",
            AsyncMock(
                return_value={
                    "id": "ex_e1",
                    "clientOrderId": "pt_e1",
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
                    'pt_e1', ?, ?, 'ex_e1', 'p_race', 'BTC/USDT:USDT',
                    'BUY', 'LIMIT', 'BOT', 'ENTRY', 0, 'BOTH', 'WORKING',
                    98.0, 1.0, 0.0, 95.0, 110.0, ?, ?
                ), (
                    'pt_inflight', ?, ?, '', 'p_race2', 'BTC/USDT:USDT',
                    'BUY', 'LIMIT', 'BOT', 'ENTRY', 0, 'BOTH', 'SUBMITTED',
                    97.0, 1.0, 0.0, 95.0, 110.0, ?, ?
                )""",
                (
                    oms.account_id, oms.mode, now_ms, now_ms,
                    oms.account_id, oms.mode, now_ms, now_ms,
                ),
            )
        cancelled_race = asyncio.run(
            oms._cancel_entry_row_locked(
                sym="BTC/USDT:USDT",
                ps="BOTH",
                coid="pt_e1",
                event_type="TEST_CANCEL",
                log_reason="race",
            )
        )
        cancelled_blank = asyncio.run(
            oms._cancel_entry_row_locked(
                sym="BTC/USDT:USDT",
                ps="BOTH",
                coid="pt_inflight",
                event_type="TEST_CANCEL",
                log_reason="blank",
            )
        )
        assert cancelled_race is False and cancelled_blank is False
        row_e1 = writer.fetchone(
            "SELECT status, filled FROM orders WHERE client_order_id='pt_e1'"
        )
        assert row_e1 is not None and row_e1["status"] == "FILLED" and row_e1["filled"] == 1.0
        row_inf = writer.fetchone(
            "SELECT status FROM orders WHERE client_order_id='pt_inflight'"
        )
        assert row_inf is not None and row_inf["status"] == "SUBMITTED"


def test_f07_foreign_protection_invalidates_coverage_and_blocks_repair() -> None:
    from pt_platform.execution.protection import inspect_coverage

    orders = [
        {
            "id": "bot_sl",
            "symbol": "BTC/USDT:USDT",
            "side": "sell",
            "type": "market",
            "status": "open",
            "amount": 1.0,
            "remaining": 1.0,
            "stopLossPrice": 95.0,
            "reduceOnly": True,
            "info": {
                "type": "STOP_MARKET",
                "positionSide": "BOTH",
                "reduceOnly": True,
                "workingType": "MARK_PRICE",
            },
        },
        {
            "id": "manual_sl",
            "symbol": "BTC/USDT:USDT",
            "side": "sell",
            "type": "market",
            "status": "open",
            "amount": 1.0,
            "remaining": 1.0,
            "stopLossPrice": 94.0,
            "reduceOnly": True,
            "info": {
                "type": "STOP_MARKET",
                "positionSide": "BOTH",
                "reduceOnly": True,
                "workingType": "MARK_PRICE",
            },
        },
    ]
    cov = inspect_coverage(
        orders,
        symbol="BTC/USDT:USDT",
        position_side="BOTH",
        close_side="sell",
        kind="STOP_MARKET",
        price=95.0,
        qty=1.0,
        known_ids={"bot_sl"},
        entry_ids=set(),
    )
    assert cov.foreign is True
    assert cov.valid is False
    assert cov.owned == ("bot_sl",)


def test_f10_stale_mark_fails_closed_and_portfolio_risk_skips_inflight_sl_fallback(
    tmp_path: Path,
) -> None:
    import time

    stale_ms = int(time.time() * 1000) - 200_000
    with DBWriter(tmp_path / "execution.db") as writer:
        ensure_execution_schema(writer)
        oms = OrderManagementSystem(writer=writer, gateway=_StubGateway())
        oms.handle_ws_positions(
            [
                {
                    "symbol": "ETH/USDT:USDT",
                    "side": "long",
                    "contracts": 2.0,
                    "entryPrice": 100.0,
                    "markPrice": 105.0,
                    "timestamp": stale_ms,
                }
            ]
        )
        known, slots, _, conflict = oms.compute_reserved_risk(
            symbol="SOL/USDT:USDT", target_pos_side="BOTH", quote_mark=50.0
        )
        assert known is False and slots == 1 and conflict is True

        # Unlinked IN_FLIGHT SL must NOT be used as fallback SL -> full notional counted.
        writer.execute(
            """INSERT INTO orders (
                client_order_id, account_id, mode, plan_id, symbol, side, order_type,
                owner, role, position_side, status, price, amount, filled,
                created_at_ms, updated_at_ms
            ) VALUES ('sl_inf', ?, ?, 'p_inf', 'ETH/USDT:USDT', 'SELL', 'STOP_MARKET',
                      'BOT', 'SL', 'BOTH', 'IN_FLIGHT', 99.0, 2.0, 0.0, ?, ?)""",
            (oms.account_id, oms.mode, stale_ms, stale_ms),
        )
        open_risk, _ = oms.compute_portfolio_risk(now_ms=stale_ms + 200_000)
        assert open_risk == pytest.approx(200.0)


def test_f15_recovery_trigger_gap_fails_closed_and_unverified_tp_keeps_flag_zero(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from unittest.mock import AsyncMock

    from pt_platform.core.types import TF_MS
    from pt_platform.storage.recovery import recovery_trigger
    from pt_platform.storage.schemas import MARKET_SCHEMA_SQL
    from tests.test_wave4_oms_hardening import _seed_entry
    from tests.test_wave4_oms_hardening import _StubGateway as ProtectionGateway

    step = TF_MS["1h"]
    t0 = 1_700_000_000_000 // step * step
    meta = '{"zone_val": 100.0, "zone_vah": 105.0}'
    with DBWriter(tmp_path / "market.db") as market:
        market.init_schema(MARKET_SCHEMA_SQL)
        # Missing bar t0 + step between fill (t0 + 1000) and breakdown bars t0 + 2*step, 3*step
        for idx, (op, cl, lo, hi) in [
            (0, (101.0, 102.0, 99.0, 103.0)),
            (2, (99.0, 97.0, 96.0, 99.5)),
            (3, (97.0, 96.0, 95.5, 98.0)),
        ]:
            ts = t0 + idx * step
            market.execute(
                "INSERT INTO candles VALUES ('BTC','1h',?,?,?,?,?,?,?,1.0,1.0,1)",
                (ts, ts + step - 1, op, hi, lo, cl, 10.0),
            )
        trig = recovery_trigger(
            market,
            symbol="BTC",
            tf="1h",
            meta_json=meta,
            filled_at_ms=t0 + 1000,
            as_of_ms=t0 + 4 * step,
            is_long=True,
            stop=90.0,
        )
        assert trig is None

    with DBWriter(tmp_path / "exec_rec.db") as writer:
        ensure_execution_schema(writer)
        _seed_entry(writer)
        writer.execute(
            """UPDATE orders SET status='FILLED', filled=1.0, avg_price=3000.0,
               sl_price=2900.0, tp_price=3300.0, tp1_sent=0, recovery_be_sent=0,
               protection_pending=0 WHERE client_order_id='entry'"""
        )
        writer.execute(
            """INSERT INTO positions (
                account_id, mode, symbol, position_side, side, amount, entry_price,
                mark_price, origin, event_ts_ms, updated_at_ms
            ) VALUES ('test_acc', 'LIVE', 'ETH/USDT:USDT', 'BOTH', 'LONG', 1.0, 3000.0,
                      2950.0, 'BOT', 1000, 1000)"""
        )
        gw = ProtectionGateway()
        gw.positions = [
            {
                "symbol": "ETH/USDT:USDT",
                "side": "long",
                "contracts": 1.0,
                "markPrice": 2950.0,
                "info": {"positionSide": "BOTH"},
            }
        ]
        monkeypatch.setattr(
            gw,
            "format_be_price",
            lambda symbol, price, *, direction: round(price, 2),
        )
        oms = OrderManagementSystem(writer=writer, gateway=gw)
        verify_mock = AsyncMock(return_value=False)
        monkeypatch.setattr(oms, "verify_or_repair_protection", verify_mock)
        monkeypatch.setattr(oms, "sync_recent_fills", AsyncMock())
        actions = asyncio.run(oms.process_recovery_be({"plan_eth_1"}))
        assert actions == 0
        verify_mock.assert_awaited_once()
        assert verify_mock.call_args.kwargs["require_tp_verified"] is True
        row = writer.fetchone(
            "SELECT recovery_be_sent, tp_price FROM orders WHERE client_order_id='entry'"
        )
        assert row is not None and row["recovery_be_sent"] == 0 and row["tp_price"] == 3300.0


def test_ws_position_without_mark_does_not_refresh_mark_ttl_and_migration(tmp_path: Path) -> None:
    import time

    from pt_platform.storage.schemas import EXECUTION_SCHEMA_SQL, migrate_execution_schema

    now_ms = int(time.time() * 1000)
    old_ts = now_ms - 300_000
    with DBWriter(tmp_path / "execution.db") as writer:
        ensure_execution_schema(writer)
        oms = OrderManagementSystem(writer=writer, gateway=_StubGateway())
        oms.handle_ws_positions([
            {
                "symbol": "ETH/USDT:USDT",
                "side": "long",
                "contracts": 2.0,
                "entryPrice": 100.0,
                "markPrice": 105.0,
                "timestamp": old_ts,
            }
        ])
        # Fresh WS update without markPrice must NOT make stale 105.0 mark look fresh.
        oms.handle_ws_positions([
            {
                "symbol": "ETH/USDT:USDT",
                "side": "long",
                "contracts": 2.0,
                "entryPrice": 100.0,
                "markPrice": None,
                "timestamp": now_ms,
            }
        ])
        known, slots, _, _ = oms.compute_reserved_risk(
            symbol="SOL/USDT:USDT", target_pos_side="BOTH", quote_mark=50.0
        )
        assert known is False and slots == 1
        row = writer.fetchone(
            "SELECT mark_price, mark_updated_at_ms, event_ts_ms FROM positions"
        )
        assert row is not None and row[0] == 105.0 and row[1] == old_ts and row[2] == now_ms

        # Subsequent WS update with fresh markPrice=150 restores known exposure.
        oms.handle_ws_positions([
            {
                "symbol": "ETH/USDT:USDT",
                "side": "long",
                "contracts": 2.0,
                "entryPrice": 100.0,
                "markPrice": 150.0,
                "timestamp": now_ms + 1_000,
            }
        ])
        known2, slots2, exp2, conflict2 = oms.compute_reserved_risk(
            symbol="SOL/USDT:USDT", target_pos_side="BOTH", quote_mark=50.0
        )
        assert known2 is True and slots2 == 1 and exp2 == pytest.approx(300.0)
        assert conflict2 is False

    # Idempotent migration adds mark_updated_at_ms to an existing v5 positions table.
    mig_path = tmp_path / "exec_v5.db"
    with DBWriter(mig_path) as writer:
        writer.init_schema(EXECUTION_SCHEMA_SQL)
        writer.execute("ALTER TABLE positions DROP COLUMN mark_updated_at_ms")
        writer.execute(
            """INSERT INTO positions (symbol, side, amount, entry_price, mark_price,
                                      event_ts_ms, updated_at_ms)
               VALUES ('ETH/USDT:USDT', 'LONG', 2, 100, 105, ?, ?)""",
            (now_ms, now_ms),
        )
        writer.execute("PRAGMA user_version = 5")
        writer.init_schema(EXECUTION_SCHEMA_SQL, migrate_fn=migrate_execution_schema)
        writer.init_schema(EXECUTION_SCHEMA_SQL, migrate_fn=migrate_execution_schema)
        cols = {str(r[1]) for r in writer.fetchall("PRAGMA table_info(positions)")}
        assert "mark_updated_at_ms" in cols
        migrated = writer.fetchone("SELECT mark_price, mark_updated_at_ms FROM positions")
        assert migrated is not None and tuple(migrated) == (105.0, 0)


def test_compute_portfolio_risk_strict_sl_ownership_side_and_coverage(tmp_path: Path) -> None:
    now_ms = 1_700_000_000_000
    with DBWriter(tmp_path / "execution.db") as writer:
        ensure_execution_schema(writer)
        oms = OrderManagementSystem(writer=writer, gateway=_StubGateway())
        with writer.transaction() as conn:
            conn.execute(
                """INSERT INTO positions (
                    account_id, mode, symbol, position_side, side, amount, entry_price,
                    sl_price, origin, event_ts_ms, updated_at_ms
                ) VALUES (?, ?, 'ETH/USDT:USDT', 'BOTH', 'LONG', 2.0, 100.0, NULL,
                          'INTERNAL', ?, ?)""",
                (oms.account_id, oms.mode, now_ms, now_ms),
            )
            conn.execute(
                """INSERT INTO orders (
                    client_order_id, account_id, mode, exchange_order_id, plan_id, symbol,
                    side, order_type, owner, role, reduce_only, position_side, status,
                    price, amount, filled, sl_price, tp_price, created_at_ms, updated_at_ms
                ) VALUES (
                    'e_a', ?, ?, 'ex_e_a', 'plan_a', 'ETH/USDT:USDT',
                    'BUY', 'LIMIT', 'BOT', 'ENTRY', 0, 'BOTH', 'FILLED',
                    100.0, 2.0, 2.0, 95.0, 120.0, ?, ?
                )""",
                (oms.account_id, oms.mode, now_ms, now_ms),
            )
            conn.execute(
                """INSERT INTO fills (
                    fill_id, account_id, mode, client_order_id, exchange_order_id, symbol,
                    position_side, side, price, amount, fee, fee_currency, ts_ms
                ) VALUES (
                    'f_a', ?, ?, 'e_a', 'ex_e_a', 'ETH/USDT:USDT',
                    'BOTH', 'BUY', 100.0, 2.0, 0.0, 'USDT', ?
                )""",
                (oms.account_id, oms.mode, now_ms),
            )
            # Foreign / wrong-side / wrong-plan WORKING SL order must NOT reduce risk to 0.
            conn.execute(
                """INSERT INTO orders (
                    client_order_id, account_id, mode, plan_id, symbol, side, order_type,
                    owner, role, reduce_only, position_side, status, price, amount, filled,
                    created_at_ms, updated_at_ms
                ) VALUES (
                    'sl_foreign', ?, ?, 'plan_b', 'ETH/USDT:USDT', 'BUY', 'STOP_MARKET',
                    'EXTERNAL', 'SL', 0, 'BOTH', 'WORKING', 101.0, 0.1, 0.0, ?, ?
                )""",
                (oms.account_id, oms.mode, now_ms + 100, now_ms + 100),
            )
        for owner, side, plan, reduce_only in (
            ("EXTERNAL", "SELL", "plan_a", 1),
            ("BOT", "BUY", "plan_a", 1),
            ("BOT", "SELL", "plan_b", 1),
            ("BOT", "SELL", "plan_a", 0),
        ):
            writer.execute(
                """UPDATE orders SET owner=?, side=?, plan_id=?, reduce_only=?
                   WHERE client_order_id='sl_foreign'""",
                (owner, side, plan, reduce_only),
            )
            open_risk_bad, _ = oms.compute_portfolio_risk(now_ms=now_ms + 1_000)
            assert open_risk_bad == pytest.approx(200.0), (owner, side, plan, reduce_only)

        # Partial valid closing BOT SL covers 0.5 at BE; remaining 1.5 stays full notional (150.0).
        writer.execute(
            """INSERT INTO orders (
                client_order_id, account_id, mode, plan_id, symbol, side, order_type,
                owner, role, reduce_only, position_side, status, price, amount, filled,
                created_at_ms, updated_at_ms
            ) VALUES (
                'sl_valid', ?, ?, 'plan_a', 'ETH/USDT:USDT', 'SELL', 'STOP_MARKET',
                'BOT', 'SL', 1, 'BOTH', 'WORKING', 101.0, 0.75, 0.25, ?, ?
            )""",
            (oms.account_id, oms.mode, now_ms + 200, now_ms + 200),
        )
        assert oms.compute_portfolio_risk(now_ms=now_ms)[0] == 200.0
        writer.execute(
            "UPDATE orders SET exchange_order_id='protected' WHERE client_order_id='sl_valid'"
        )
        open_risk_partial, _ = oms.compute_portfolio_risk(now_ms=now_ms + 1_000)
        assert open_risk_partial == pytest.approx(150.0)

        # Full closing BOT SL for same plan_a at BE reduces open risk to 0.0.
        writer.execute(
            "UPDATE orders SET amount=2.25, updated_at_ms=? WHERE client_order_id='sl_valid'",
            (now_ms + 300,),
        )
        open_risk_ok, _ = oms.compute_portfolio_risk(now_ms=now_ms + 1_000)
        assert open_risk_ok == pytest.approx(0.0)
        writer.execute("UPDATE positions SET entry_price=0")
        assert oms.compute_portfolio_risk(now_ms=now_ms)[0] == float("inf")
