"""Journal evidence survives migration, position closure and FIFO rebuilds."""

from pathlib import Path

import pytest

from pt_platform.config import DatabasePaths, PlatformConfig
from pt_platform.core.types import TradePlan
from pt_platform.delivery.runtime import DeliveryRuntime
from pt_platform.execution.fifo import reconstruct_trades_pnl_from_fills
from pt_platform.storage.db import DBWriter
from pt_platform.storage.execution_store import ensure_execution_schema, write_executor_heartbeat
from pt_platform.storage.schemas import MARKET_SCHEMA_SQL

SYMBOL = "SOL/USDT:USDT"


def test_migrate_closed_trade_without_inventing_observations(tmp_path: Path) -> None:
    with DBWriter(tmp_path / "execution.db") as writer:
        writer.execute("PRAGMA user_version=3")
        writer.execute("""CREATE TABLE trades_pnl (
            trade_id TEXT PRIMARY KEY, symbol TEXT, side TEXT, entry_price REAL, exit_price REAL,
            amount REAL, gross_pnl REAL, fee_total REAL, net_pnl REAL, opened_at_ms INTEGER,
            closed_at_ms INTEGER)""")
        writer.execute("""INSERT INTO trades_pnl VALUES
            ('t', 'SOL', 'LONG', 100, 102, 1, 2, 0, 2, 10, 20)""")
        ensure_execution_schema(writer)
        ensure_execution_schema(writer)
        row = writer.fetchone("SELECT * FROM trades_pnl WHERE trade_id='t'")
        assert row and row["net_pnl"] == 2
        assert row["mfe_pct"] is row["mae_pct"] is row["tf"] is None
        assert row["excursion_samples"] == 0


@pytest.mark.parametrize(("side", "mfe", "mae"), [("LONG", 6, -3), ("SHORT", 3, -6)])
def test_journal_is_scoped_to_lot_and_survives_rebuild(
    tmp_path: Path, side: str, mfe: float, mae: float
) -> None:
    from pt_platform.storage.trade_journal import record_entry_plan, record_position_mark

    dbs = DatabasePaths(tmp_path / "market.db", tmp_path / "execution.db", tmp_path / "delivery.db")
    with DBWriter(dbs.market_db) as market:
        market.init_schema(MARKET_SCHEMA_SQL)
    with DBWriter(dbs.execution_db) as writer:
        ensure_execution_schema(writer)
        plan = TradePlan(
            "p",
            SYMBOL,
            "15m",
            "strategy",
            1,
            "LONG" if side == "LONG" else "SHORT",
            "LIMIT",
            100,
            95,
            110,
            1,
            1000,
            1,
            "",
            '{"setup_type":"bounce","target_source":"zone","entry_origin":"retest",'
            '"policy_version":"profile-2026"}',
        )
        record_entry_plan(writer, plan, account_id="A", mode="VST")
        entry, close = ("BUY", "SELL") if side == "LONG" else ("SELL", "BUY")
        writer.execute(
            """INSERT INTO orders(client_order_id,account_id,plan_id,symbol,side,
            order_type,owner,role,status,amount,created_at_ms,updated_at_ms)
            VALUES ('e','A','p',?,?,'LIMIT','BOT','ENTRY','FILLED',2,1,10)""",
            (SYMBOL, entry),
        )
        for ts, direction, qty in [(10, entry, 2), (20, close, 1), (30, close, 1)]:
            writer.execute(
                """INSERT INTO fills(fill_id,account_id,client_order_id,symbol,
                side,price,amount,fee,ts_ms) VALUES (?,'A',?,?,?,100,?,0,?)""",
                (str(ts), "e" if ts == 10 else None, SYMBOL, direction, qty, ts),
            )
        with writer.transaction() as conn:
            for ts, price in [(9, 80), (21, 106), (25, 97), (31, 150), (25, 97), (15, None)]:
                record_position_mark(conn, "A", "VST", SYMBOL, "BOTH", side, ts, price)
            for account, mode, ps in [
                ("B", "VST", "BOTH"),
                ("A", "LIVE", "BOTH"),
                ("A", "VST", "LONG"),
            ]:
                record_position_mark(conn, account, mode, SYMBOL, ps, side, 15, 130)
        for _ in range(2):
            assert reconstruct_trades_pnl_from_fills(writer, SYMBOL, account_id="A") == 2
        write_executor_heartbeat(
            writer,
            account_id="A",
            mode="VST",
            updated_at_ms=30,
            reconciled=True,
            last_reconcile_ms=30,
            ws_orders_ok=True,
            ws_positions_ok=True,
            position_mode_synced=True,
            free_balance_usdt=1,
        )
    runtime = DeliveryRuntime(PlatformConfig(base_dir=tmp_path, dbs=dbs))
    try:
        assert runtime.execution_pool is not None
        fifo_rows = runtime.execution_pool.fetchall(
            "SELECT * FROM trades_pnl ORDER BY closed_at_ms DESC"
        )
        assert len(fifo_rows) == 2
        latest_fifo, earlier_fifo = fifo_rows
        assert latest_fifo["excursion_samples"] == 2
        assert latest_fifo["mfe_pct"] == pytest.approx(mfe)
        assert latest_fifo["mae_pct"] == pytest.approx(mae)
        assert earlier_fifo["mfe_pct"] is earlier_fifo["mae_pct"] is None
        assert earlier_fifo["excursion_samples"] == 0

        summary = runtime.load_trades_summary()
        assert summary.total_trades == 1
        (trade,) = summary.trades
        assert trade.tf == "15m" and trade.setup_type == "bounce"
        assert trade.target_source == "zone" and trade.entry_origin == "retest"
        assert trade.policy_version == "profile-2026"
        assert trade.opened_at_ms == 10 and trade.excursion_samples == 2
        assert trade.mfe_pct == pytest.approx(mfe)
        assert trade.mae_pct == pytest.approx(mae)
    finally:
        runtime.close()


def test_snapshot_uses_receipt_time_and_skips_zero_or_ambiguous_positions(tmp_path: Path) -> None:
    from pt_platform.execution.position_sampling import record_snapshot

    with DBWriter(tmp_path / "execution.db") as writer:
        ensure_execution_schema(writer)
        record_snapshot(
            writer,
            [
                {"symbol": SYMBOL, "contracts": 0, "side": "long", "markPrice": 90},
                {"symbol": SYMBOL, "contracts": 1, "markPrice": 101},
                {"symbol": SYMBOL, "contracts": 1, "side": "long", "markPrice": None},
                {"symbol": SYMBOL, "contracts": 1, "side": "long", "markPrice": ""},
                {
                    "symbol": SYMBOL,
                    "info": {"positionAmt": "-2"},
                    "markPrice": 97,
                    "lastUpdateTimestamp": 10,
                },
            ],
            account_id="A",
            mode="VST",
            hedged=False,
            observed_at_ms=42,
        )
        assert [tuple(r) for r in writer.fetchall("SELECT * FROM position_marks")] == [
            ("A", "VST", SYMBOL, "BOTH", "SHORT", 42, 97)
        ]


def test_trades_summary_aggregates_fifo_fragments_per_cycle_without_splitting_metrics(
    tmp_path: Path,
) -> None:
    dbs = DatabasePaths(tmp_path / "market.db", tmp_path / "execution.db", tmp_path / "delivery.db")
    with DBWriter(dbs.market_db) as market:
        market.init_schema(MARKET_SCHEMA_SQL)
    with DBWriter(dbs.execution_db) as writer:
        ensure_execution_schema(writer)
        writer.execute(
            """INSERT INTO orders(client_order_id,account_id,mode,plan_id,symbol,side,
               order_type,owner,role,status,amount,created_at_ms,updated_at_ms)
               VALUES ('e_cyc','A','VST','p_cyc',?,'BUY','LIMIT','BOT','ENTRY','FILLED',
                       2.0,1,10)""",
            (SYMBOL,),
        )
        # One trade cycle with two exit fragments: -5.0 and +10.0 => net +5.0!
        for fid, direction, px, qty, ts in [
            ("f_in", "BUY", 100.0, 2.0, 10),
            ("f_out_1", "SELL", 95.0, 1.0, 20),
            ("f_out_2", "SELL", 110.0, 1.0, 30),
        ]:
            writer.execute(
                """INSERT INTO fills(fill_id,account_id,mode,client_order_id,symbol,
                   side,price,amount,fee,fee_currency,ts_ms)
                   VALUES (?,'A','VST',?,?, ?,?,?,0.0,'USDT',?)""",
                (fid, "e_cyc" if fid == "f_in" else None, SYMBOL, direction, px, qty, ts),
            )
        assert reconstruct_trades_pnl_from_fills(writer, SYMBOL, account_id="A", mode="VST") == 2
        write_executor_heartbeat(
            writer,
            account_id="A",
            mode="VST",
            updated_at_ms=30,
            reconciled=True,
            last_reconcile_ms=30,
            ws_orders_ok=True,
            ws_positions_ok=True,
            position_mode_synced=True,
            free_balance_usdt=100.0,
        )

    runtime = DeliveryRuntime(PlatformConfig(base_dir=tmp_path, dbs=dbs))
    try:
        summary = runtime.load_trades_summary()
        assert summary.total_trades == 1
        assert summary.winrate_pct == 100.0
        assert summary.profit_factor is None
        assert summary.net_pnl_usdt == 5.0
        assert len(summary.trades) == 1
        assert summary.trades[0].net_pnl == 5.0
        assert summary.trades[0].amount == 2.0
    finally:
        runtime.close()
