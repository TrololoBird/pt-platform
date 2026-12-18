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
        "5m": 400,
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
