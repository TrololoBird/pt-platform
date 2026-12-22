"""Unit tests for Stage 0 scaffold: config, codec, types, and 3-DB SQLite WAL storage."""

from __future__ import annotations

import sqlite3
from pathlib import Path

import numpy as np
import pytest

from pt_platform.config import DatabasePaths, load_config
from pt_platform.core.json_codec import dumps_bytes, dumps_str, loads
from pt_platform.core.types import TradePlan
from pt_platform.storage.db import DBWriter, ReadOnlyPool
from pt_platform.storage.schemas import (
    DELIVERY_SCHEMA_SQL,
    EXECUTION_SCHEMA_SQL,
    MARKET_SCHEMA_SQL,
)


def _init_all_test_dbs(dbs: DatabasePaths) -> None:
    for path, sql in (
        (dbs.market_db, MARKET_SCHEMA_SQL),
        (dbs.execution_db, EXECUTION_SCHEMA_SQL),
        (dbs.delivery_db, DELIVERY_SCHEMA_SQL),
    ):
        with DBWriter(path) as writer:
            writer.init_schema(sql)


def _make_dbs(tmp_path: Path) -> DatabasePaths:
    return DatabasePaths(
        market_db=tmp_path / "market.db",
        execution_db=tmp_path / "execution.db",
        delivery_db=tmp_path / "delivery.db",
    )


def _list_tables(pool: ReadOnlyPool) -> set[str]:
    rows = pool.fetchall(
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%';"
    )
    return {str(row["name"]) for row in rows}


def test_init_all_three_databases_and_wal_mode(tmp_path: Path) -> None:
    dbs = _make_dbs(tmp_path)
    _init_all_test_dbs(dbs)

    expected = {
        dbs.market_db: {
            "instruments",
            "candles",
            "market_context",
            "force_orders",
            "collector_health",
            "alerts",
            "trade_plans",
            "signal_outcomes",
        },
        dbs.execution_db: {
            "consumed_plans",
            "orders",
            "positions",
            "fills",
            "fills_cursor",
            "trades_pnl",
            "executor_heartbeat",
            "oms_events",
        },
        dbs.delivery_db: {
            "tg_outbox",
            "tg_state",
            "ui_focus",
        },
    }

    for db_path, expected_tables in expected.items():
        with ReadOnlyPool(db_path, pool_size=2) as pool:
            assert expected_tables.issubset(_list_tables(pool))
            jm = pool.fetchone("PRAGMA journal_mode;")
            assert jm is not None
            assert str(jm[0]).lower() == "wal"
            qo = pool.fetchone("PRAGMA query_only;")
            assert qo is not None
            assert int(qo[0]) == 1


def test_consumed_plans_idempotency(tmp_path: Path) -> None:
    dbs = _make_dbs(tmp_path)
    _init_all_test_dbs(dbs)

    plan_id = TradePlan.make_plan_id(
        symbol="BTC/USDT:USDT",
        tf="15m",
        strategy="profile_strategy",
        strategy_bar_ts=1_700_000_000_000,
        direction="LONG",
    )
    assert plan_id == TradePlan.make_plan_id(
        symbol="BTC/USDT:USDT",
        tf="15m",
        strategy="profile_strategy",
        strategy_bar_ts=1_700_000_000_000,
        direction="LONG",
    )

    with DBWriter(dbs.execution_db) as writer:
        first = writer.try_consume_plan(
            plan_id=plan_id,
            status="ACCEPTED",
            ts_ms=1_700_000_001_000,
        )
        second = writer.try_consume_plan(
            plan_id=plan_id,
            status="ACCEPTED",
            ts_ms=1_700_000_002_000,
        )
        assert first is True
        assert second is False

        with pytest.raises(sqlite3.IntegrityError), writer.transaction() as conn:
            conn.execute(
                "INSERT INTO consumed_plans (plan_id, status, reason, ts_ms) VALUES (?, ?, ?, ?);",
                (plan_id, "DUPLICATE", "", 1_700_000_003_000),
            )

        row = writer.fetchone(
            "SELECT COUNT(*) AS cnt FROM consumed_plans WHERE plan_id = ?;",
            (plan_id,),
        )
        assert row is not None
        assert int(row["cnt"]) == 1


def test_read_only_pool_strictly_blocks_writes(tmp_path: Path) -> None:
    dbs = _make_dbs(tmp_path)
    _init_all_test_dbs(dbs)

    with DBWriter(dbs.market_db) as writer, writer.transaction() as conn:
        conn.execute(
            """
            INSERT INTO instruments (
                symbol, exchange_id, base, quote, tick_size, step_size,
                min_qty, min_notional, price_precision, amount_precision,
                volume_24h_usdt, tradable_on_bingx, is_active, updated_at_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
            """,
            (
                "BTC/USDT:USDT",
                "BTCUSDT",
                "BTC",
                "USDT",
                0.1,
                0.001,
                0.001,
                5.0,
                1,
                3,
                1_000_000_000.0,
                1,
                1,
                1_700_000_000_000,
            ),
        )

    with ReadOnlyPool(dbs.market_db, pool_size=2) as pool:
        row = pool.fetchone("SELECT symbol FROM instruments WHERE symbol = ?;", ("BTC/USDT:USDT",))
        assert row is not None
        assert row["symbol"] == "BTC/USDT:USDT"
        assert pool.data_version() >= 1

        with pytest.raises(sqlite3.OperationalError):
            pool.fetchall(
                "UPDATE instruments SET is_active = 0 WHERE symbol = ?;",
                ("BTC/USDT:USDT",),
            )

        with pytest.raises(sqlite3.OperationalError):
            pool.fetchall("DELETE FROM instruments;")

        with pytest.raises(sqlite3.OperationalError):
            pool.fetchall("CREATE TABLE forbidden_write (id INTEGER PRIMARY KEY);")


def test_config_bar_limits_and_json_codec(tmp_path: Path) -> None:
    cfg = load_config(base_dir=tmp_path, env_path=None)
    assert cfg.bar_limits == {
        "1m": 300,
        "5m": 600,
        "15m": 500,
        "30m": 400,
        "1h": 600,
        "4h": 500,
        "1d": 500,
    }
    assert cfg.dbs.market_db == tmp_path / "data" / "market.db"
    assert cfg.dbs.execution_db == tmp_path / "data" / "execution.db"
    assert cfg.dbs.delivery_db == tmp_path / "data" / "delivery.db"

    payload = {"arr": np.array([1.5, 2.5]), "ok": True}
    raw = dumps_bytes(payload, sort_keys=True)
    assert isinstance(raw, bytes)
    assert loads(raw) == {"arr": [1.5, 2.5], "ok": True}
    assert loads(dumps_str({"x": 42})) == {"x": 42}


def test_decision_trace_atomic_with_plan_and_spot_1d_isolation(tmp_path: Path) -> None:
    """DecisionTrace persists atomically with TradePlan; Spot 1D never reads Futures candles."""
    from pt_platform.core.types import Candle, DecisionTraceRecord, SpotInstrument
    from pt_platform.storage.market_store import (
        load_decision_trace_by_plan_id,
        load_latest_decision_trace,
        load_spot_market_snapshot,
        write_candles,
        write_spot_candles_1d,
        write_spot_instruments,
        write_trade_plan_and_alert,
    )

    dbs = _make_dbs(tmp_path)
    _init_all_test_dbs(dbs)

    bar_open = 1_700_000_000_000
    bar_close = bar_open + 900_000 - 1
    plan = TradePlan(
        plan_id="plan_atomic_001",
        symbol="BTC/USDT:USDT",
        tf="15m",
        strategy="profile_strategy",
        strategy_bar_ts=bar_open,
        direction="LONG",
        entry_mode="POST_ONLY",
        entry_price=50000.0,
        sl_price=49500.0,
        tp_price=51200.0,
        created_at_ms=bar_close + 1000,
        expires_at_ms=bar_close + 1_200_000,
        risk_scale=1.0,
        reason="FIRST_TOUCH/BASE/PURE_BASE/ACTIVE net_rr=2.10",
    )
    trace = DecisionTraceRecord(
        trace_id=DecisionTraceRecord.make_trace_id(
            symbol=plan.symbol, market="futures", tf="15m", bar_open_ts=bar_open
        ),
        symbol=plan.symbol,
        market="futures",
        tf="15m",
        bar_open_ts=bar_open,
        bar_close_ts=bar_close,
        evaluated_at_ms=bar_close + 1000,
        verdict="PLAN_FORMED",
        plan_id=plan.plan_id,
        expires_at_ms=plan.expires_at_ms,
        observations_json="[]",
        reasons_json="[]",
        metrics_json='{"disbalance": -61.2}',
        calc_window=500,
    )

    with DBWriter(dbs.market_db) as writer:
        p_ok, a_ok = write_trade_plan_and_alert(
            writer,
            plan,
            alert_id="alert_atomic_001",
            module="signals",
            severity="P1",
            title="Profile LONG | BTC",
            body="test",
            payload_json=dumps_str(plan),
            bar_ts=bar_open,
            created_at_ms=bar_close + 1000,
            trace=trace,
        )
        assert p_ok is True
        assert a_ok is True
        outcome = writer.fetchone(
            "SELECT status FROM signal_outcomes WHERE plan_id=?", (plan.plan_id,)
        )
        assert outcome is not None and outcome["status"] == "PENDING"

        # Write a futures 1d candle for ETH, but NO spot 1d candle -> spot loader must return None
        write_candles(
            writer,
            [
                Candle(
                    symbol="ETH/USDT:USDT",
                    tf="1d",
                    open_ts=bar_open,
                    close_ts=bar_open + 86_400_000 - 1,
                    open=2000.0,
                    high=2100.0,
                    low=1950.0,
                    close=2050.0,
                    volume=100.0,
                    quote_volume=200_000.0,
                    taker_buy_quote_volume=110_000.0,
                    trades_count=100,
                )
            ],
        )
        write_spot_instruments(
            writer,
            [
                SpotInstrument(
                    symbol="BTC/USDT",
                    exchange_id="BTCUSDT",
                    base="BTC",
                    quote="USDT",
                    futures_symbol="BTC/USDT:USDT",
                    is_active=True,
                    updated_at_ms=bar_close,
                )
            ],
        )
        write_spot_candles_1d(
            writer,
            [
                Candle(
                    symbol="BTC/USDT",
                    tf="1d",
                    open_ts=bar_open,
                    close_ts=bar_open + 86_400_000 - 1,
                    open=49000.0,
                    high=50500.0,
                    low=48500.0,
                    close=50000.0,
                    volume=500.0,
                    quote_volume=25_000_000.0,
                    taker_buy_quote_volume=13_000_000.0,
                    trades_count=5000,
                )
            ],
        )

    with ReadOnlyPool(dbs.market_db, pool_size=2) as pool:
        row_by_plan = load_decision_trace_by_plan_id(pool, plan.plan_id)
        assert row_by_plan is not None
        assert row_by_plan["verdict"] == "PLAN_FORMED"
        assert int(row_by_plan["expires_at_ms"]) == plan.expires_at_ms
        row_latest = load_latest_decision_trace(pool, plan.symbol, "futures", "15m")
        assert row_latest is not None
        assert row_latest["plan_id"] == plan.plan_id

        # Spot 1D snapshot resolves futures symbol -> BTC/USDT spot table
        btc_spot = load_spot_market_snapshot(pool, "BTC/USDT:USDT")
        assert btc_spot is not None
        assert btc_spot.symbol == "BTC/USDT"
        assert float(btc_spot.close[0]) == 50000.0
        # ETH has only futures 1d candle -> spot loader must NOT fall back to futures
        assert load_spot_market_snapshot(pool, "ETH/USDT:USDT") is None


def test_defer_checkpoint_only_during_one_commit(tmp_path: Path) -> None:
    with DBWriter(tmp_path / "market.db") as writer:
        writer.execute("PRAGMA wal_autocheckpoint=37")
        with writer.transaction(defer_checkpoint=True) as conn:
            assert conn.execute("PRAGMA wal_autocheckpoint").fetchone()[0] == 0
            conn.execute("CREATE TABLE example (n INTEGER)")
        assert writer.execute("PRAGMA wal_autocheckpoint").fetchone()[0] == 37
        with pytest.raises(ValueError), writer.transaction(defer_checkpoint=True) as conn:
            conn.execute("INSERT INTO example VALUES(1)")
            raise ValueError
        assert writer.execute("SELECT COUNT(*) FROM example").fetchone()[0] == 0
        assert writer.execute("PRAGMA wal_autocheckpoint").fetchone()[0] == 37


def test_alert_expiry_backfill_is_only_for_legacy_versions(tmp_path: Path) -> None:
    from pt_platform.storage.schemas import migrate_market_schema

    with DBWriter(tmp_path / "market.db") as writer:
        writer.init_schema(MARKET_SCHEMA_SQL, migrate_fn=migrate_market_schema)
        writer.execute(
            """INSERT INTO alerts (alert_id, symbol, tf, module, severity, title, body,
                                   payload_json, bar_ts, created_at_ms)
               VALUES ('id', 'BTC', '15m', 'signals', 'P1', '', '', '{}', 1, 2)"""
        )
        writer.init_schema(MARKET_SCHEMA_SQL, migrate_fn=migrate_market_schema)
        row = writer.fetchone("SELECT expires_at_ms FROM alerts")
        assert row and row[0] == 0
        writer.execute("PRAGMA user_version=6")
        writer.init_schema(MARKET_SCHEMA_SQL, migrate_fn=migrate_market_schema)
        row = writer.fetchone("SELECT expires_at_ms FROM alerts")
        assert row and row[0] == 3_600_002
