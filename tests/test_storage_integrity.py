"""Migration, SQL plan and aggregation contracts on isolated SQLite files."""

from pathlib import Path

import pytest

from pt_platform.config import DatabasePaths, PlatformConfig
from pt_platform.delivery.runtime import DeliveryRuntime
from pt_platform.delivery.signal_stats import load_signal_stats
from pt_platform.execution.entry_policy import intraday_occupied
from pt_platform.storage.db import DBWriter, ReadOnlyPool
from pt_platform.storage.market_store import seed_signal_outcomes
from pt_platform.storage.outcome_context import engine_cohort, liquidity_class
from pt_platform.storage.schemas import (
    DELIVERY_SCHEMA_SQL,
    EXECUTION_SCHEMA_SQL,
    MARKET_SCHEMA_SQL,
    migrate_delivery_schema,
    migrate_execution_schema,
    migrate_market_schema,
)


def _check_integrity(db: DBWriter, version: int) -> None:
    assert db.execute("PRAGMA user_version").fetchone()[0] == version
    assert [r[0] for r in db.fetchall("PRAGMA integrity_check")] == ["ok"]
    assert db.fetchall("PRAGMA foreign_key_check") == []
    assert db.execute("PRAGMA foreign_keys").fetchone()[0] == 1


def test_readonly_pool_releases_wal_for_truncate_and_spot_gaps_active_only(
    tmp_path: Path,
) -> None:
    from pt_platform.core.types import Candle, ForceOrderEvent, SpotInstrument
    from pt_platform.storage.market_store import (
        get_spot_1d_gaps,
        write_candles,
        write_spot_candles_1d,
        write_spot_instruments,
    )

    db_path = tmp_path / "market.db"
    with DBWriter(db_path) as db:
        db.init_schema(MARKET_SCHEMA_SQL, migrate_fn=migrate_market_schema)
        bar = Candle("BTC/USDT:USDT", "1h", 0, 3_599_999, 100, 105, 95, 102, 10, 1000, 500, 5, True)
        fo = ForceOrderEvent("BTC/USDT:USDT", 1000, "SELL", 100, 1, 100, "FILLED")
        # Duplicate force_order must be ignored idempotently
        assert write_candles(db, [bar], force_orders=[fo, fo]) == 1
        fo_cnt = db.fetchone("SELECT COUNT(*) FROM force_orders")
        assert fo_cnt is not None and fo_cnt[0] == 1
        # Invalid OHLCV bars must be rejected
        bad_high = Candle(
            "BTC/USDT:USDT", "1h", 3_600_000, 7_199_999, 100, 99, 95, 102, 10, 1000, 500, 5, True
        )
        bad_taker = Candle(
            "BTC/USDT:USDT", "1h", 3_600_000, 7_199_999, 100, 105, 95, 102, 10, 1000, 1500, 5, True
        )
        assert write_candles(db, [bad_high, bad_taker]) == 0
        # Archived delisted spot pair with gap must NOT pollute active get_spot_1d_gaps
        day = 86_400_000
        write_spot_instruments(
            db,
            [
                SpotInstrument("BTC/USDT", "BTCUSDT", "BTC", "USDT", "BTC/USDT:USDT", True, 1),
                SpotInstrument("OLD/USDT", "OLDUSDT", "OLD", "USDT", None, False, 1),
            ],
        )
        write_spot_candles_1d(
            db,
            [
                Candle("BTC/USDT", "1d", 0, day - 1, 10, 12, 9, 11, 1, 10, 5, 1, True),
                Candle("BTC/USDT", "1d", day, 2 * day - 1, 11, 13, 10, 12, 1, 10, 5, 1, True),
                Candle("OLD/USDT", "1d", 0, day - 1, 1, 2, 1, 1, 1, 10, 5, 1, True),
                Candle("OLD/USDT", "1d", 2 * day, 3 * day - 1, 1, 2, 1, 1, 1, 10, 5, 1, True),
            ],
        )
        assert get_spot_1d_gaps(db, 2 * day, 3) == set()
        # Explicit ReadOnlyPool transaction must rollback on exit so TRUNCATE succeeds
        pool = ReadOnlyPool(db_path, pool_size=1)
        try:
            with pool.connection() as conn:
                conn.execute("BEGIN;")
                conn.execute("SELECT COUNT(*) FROM candles;").fetchone()
            busy, _log, _ckpt = db.execute("PRAGMA wal_checkpoint(TRUNCATE);").fetchone()
            assert busy == 0
        finally:
            pool.close()


def _indexed(db: DBWriter, sql: str, *params: str | int) -> None:
    steps = [row["detail"] for row in db.fetchall("EXPLAIN QUERY PLAN " + sql, params)]
    assert any(step.startswith("SEARCH ") for step in steps), steps
    assert not any(step.startswith("SCAN ") for step in steps), steps


def _plan(db: DBWriter, meta: str) -> None:
    db.execute(
        """INSERT INTO trade_plans VALUES
           ('p','ALT/USDT','1h','profile_strategy',1,'LONG','POST_ONLY',
            100,90,130,1,2,0.5,'reason',?)""",
        (meta,),
    )


@pytest.mark.parametrize("has_live_outcome", [False, True])
def test_market_removes_demo_columns_without_promoting_demo_eligibility(
    tmp_path: Path, has_live_outcome: bool,
) -> None:
    with DBWriter(tmp_path / "market.db") as db:
        db.init_schema(MARKET_SCHEMA_SQL)
        _plan(db, "{}")
        with db.transaction() as conn:
            assert seed_signal_outcomes(conn, 1) == 1
        db.execute(
            """INSERT INTO instruments (
                symbol, exchange_id, base, quote, tick_size, step_size, min_qty, min_notional,
                price_precision, amount_precision, tradable_on_bingx, tradable_on_bingx_live,
                updated_at_ms
            ) VALUES ('ALT/USDT','ALTUSDT','ALT','USDT',1,1,1,1,0,0,1,1,42)"""
        )
        db.execute(
            """INSERT INTO collector_health (
                id, updated_at_ms, symbols_total, symbols_bingx, ws_shards_connected,
                ws_shards_total, candles_written, force_orders_written, oi_points_written,
                cpu_pct, loop_lag_p95_ms, backfill_complete
            ) VALUES (1,42,5,3,1,1,0,0,0,0,0,1)"""
        )
        obsolete = {
            "instruments": "tradable_on_bingx_vst",
            "collector_health": "symbols_bingx_vst",
            "signal_outcomes": "tradable_on_bingx_vst",
        }
        for table, column in obsolete.items():
            db.execute(f"ALTER TABLE {table} ADD COLUMN {column} INTEGER NOT NULL DEFAULT 1")
        if has_live_outcome:
            db.execute("UPDATE signal_outcomes SET tradable_on_bingx=1, tradable_on_bingx_vst=0")
        else:
            db.execute("ALTER TABLE signal_outcomes DROP COLUMN tradable_on_bingx")
        for _ in range(2):
            db.init_schema(MARKET_SCHEMA_SQL, migrate_fn=migrate_market_schema)
            _check_integrity(db, 8)
            outcome = db.execute(
                "SELECT plan_id, tradable_on_bingx FROM signal_outcomes"
            ).fetchone()
            assert tuple(outcome) == ("p", int(has_live_outcome))
            for table, column in obsolete.items():
                assert column not in {r[1] for r in db.fetchall(f"PRAGMA table_info({table})")}
            instrument = db.execute(
                "SELECT tradable_on_bingx, tradable_on_bingx_live, updated_at_ms FROM instruments"
            ).fetchone()
            assert tuple(instrument) == (1, 1, 42)
            health = db.execute(
                "SELECT symbols_bingx, updated_at_ms FROM collector_health"
            ).fetchone()
            assert tuple(health) == (3, 42)


def test_market_preserves_stored_statistics_when_renaming_units(tmp_path: Path) -> None:
    schema = MARKET_SCHEMA_SQL.replace("'unclassified'", "'legacy'").replace(
        "'price_risk'", "'price_risk_v2'"
    )
    with DBWriter(tmp_path / "market.db") as db:
        db.init_schema(schema)
        for pid, cohort, formula in (
            ("a", "legacy", "legacy_fee_denom"),
            ("b", "profile_2026", "price_risk_v2"),
        ):
            db.execute(
                """INSERT INTO trade_plans VALUES
                   (?,?,'1h','profile_strategy',1,'LONG','POST_ONLY',
                    100,90,130,1,2,0.5,'reason','{}')""",
                (pid, pid),
            )
            db.execute(
                """INSERT INTO signal_outcomes(
                    plan_id, symbol, tf, direction, strategy, structure_type, entry_price,
                    sl_price, tp_price, created_at_ms, expires_at_ms, updated_at_ms,
                    engine_cohort, excursion_formula, mfe_r, mae_r, result_r
                ) VALUES (?,?,'1h','LONG','profile_strategy','POC',100,90,130,1,2,1,?,?,2,1,0.5)""",
                (pid, pid, cohort, formula),
            )
        for _ in range(2):
            db.init_schema(MARKET_SCHEMA_SQL, migrate_fn=migrate_market_schema)
            _check_integrity(db, 8)
            rows = db.fetchall(
                """SELECT plan_id, engine_cohort, excursion_formula, mfe_r, mae_r, result_r
                   FROM signal_outcomes ORDER BY plan_id"""
            )
            assert [tuple(row) for row in rows] == [
                ("a", "unclassified", "fee_denom", 2, 1, 0.5),
                ("b", "profile_2026", "price_risk", 2, 1, 0.5),
            ]


def test_market_migrates_outcome_context(tmp_path: Path) -> None:
    with DBWriter(tmp_path / "market.db") as db:
        db.init_schema(MARKET_SCHEMA_SQL.replace("'CANCELLED_BEFORE_FILL',", ""))
        _plan(db, '{"policy_version":"profile-2026","volume_24h_usdt":25000000}')
        with db.transaction() as conn:
            assert seed_signal_outcomes(conn, 1) == 1
        db.execute("UPDATE signal_outcomes SET filled_at_ms=599999,filled_bar_ts=300000")
        for column in (
            "engine_cohort",
            "resolution_tf",
            "liquidity_class",
            "cancel_reason",
            "entry_mode",
        ):
            db.execute(f"ALTER TABLE signal_outcomes DROP COLUMN {column}")
        db.execute("PRAGMA user_version=4")
        for _ in range(2):
            db.init_schema(MARKET_SCHEMA_SQL, migrate_fn=migrate_market_schema)
            _check_integrity(db, 8)
            row = db.execute(
                "SELECT plan_id,engine_cohort,liquidity_class,resolution_tf FROM signal_outcomes"
            ).fetchone()
            assert tuple(row) == ("p", "profile_2026", "25-100M", "5m")
        _indexed(
            db,
            "SELECT * FROM candles WHERE symbol=? AND tf=? ORDER BY open_ts DESC LIMIT 500",
            "ALT/USDT",
            "1h",
        )
        _indexed(db, "SELECT * FROM market_context WHERE symbol=?", "ALT/USDT")
        _indexed(
            db,
            "SELECT * FROM signal_outcomes WHERE status=? ORDER BY created_at_ms DESC",
            "PENDING",
        )


def test_execution_migrates_account_keys(tmp_path: Path) -> None:
    with DBWriter(tmp_path / "execution.db") as db:
        db.init_schema("""
            PRAGMA user_version=1;
            CREATE TABLE consumed_plans(plan_id TEXT PRIMARY KEY,status TEXT,ts_ms INTEGER);
            INSERT INTO consumed_plans VALUES ('plan','SKIPPED',5);
            CREATE TABLE orders(client_order_id TEXT PRIMARY KEY, symbol TEXT, side TEXT,
                order_type TEXT,status TEXT,amount REAL,created_at_ms INT,updated_at_ms INT);
            INSERT INTO orders VALUES ('abc','ALT','BUY','LIMIT','FILLED',1,10,20);
        """)
        for _ in range(2):
            db.init_schema(EXECUTION_SCHEMA_SQL, migrate_fn=migrate_execution_schema)
            _check_integrity(db, 5)
            assert not db.try_consume_plan(plan_id="plan", status="NEW", ts_ms=7)
            assert tuple(
                db.execute("SELECT client_order_id, account_id, mode FROM orders").fetchone()
            ) == ("abc", "default", "LIVE")
        _indexed(
            db,
            "SELECT * FROM orders WHERE account_id=? AND mode=? AND symbol=? AND status=?",
            "default",
            "LIVE",
            "ALT",
            "FILLED",
        )
        _indexed(
            db,
            "SELECT * FROM fills WHERE account_id=? AND mode=? AND symbol=? ORDER BY ts_ms DESC",
            "default",
            "LIVE",
            "ALT",
        )
        _indexed(
            db,
            "SELECT * FROM trades_pnl WHERE account_id=? AND mode=? "
            "ORDER BY closed_at_ms DESC LIMIT 50",
            "default",
            "LIVE",
        )
        assert not intraday_occupied(db, account_id="default", mode="LIVE")
        db.execute("UPDATE orders SET owner='BOT'")
        assert intraday_occupied(db, account_id="default", mode="LIVE")


def test_delivery_migrates_missing_columns(tmp_path: Path) -> None:
    with DBWriter(tmp_path / "delivery.db") as db:
        db.init_schema(DELIVERY_SCHEMA_SQL)
        db.execute("ALTER TABLE tg_outbox DROP COLUMN expires_at_ms")
        db.execute("PRAGMA user_version=1")
        db.execute("INSERT INTO tg_outbox(topic,text,created_at_ms) VALUES ('t','test',1)")
        for _ in range(2):
            db.init_schema(DELIVERY_SCHEMA_SQL, migrate_fn=migrate_delivery_schema)
            _check_integrity(db, 2)
            assert tuple(db.execute("SELECT text,expires_at_ms FROM tg_outbox").fetchone()) == (
                "test",
                0,
            )


def test_future_versions_are_preserved(tmp_path: Path) -> None:
    for name, schema, migrate in (
        ("delivery", DELIVERY_SCHEMA_SQL, migrate_delivery_schema),
        ("market", MARKET_SCHEMA_SQL, migrate_market_schema),
        ("execution", EXECUTION_SCHEMA_SQL, migrate_execution_schema),
    ):
        with DBWriter(tmp_path / name) as db:
            db.execute("PRAGMA user_version=99")
            with pytest.raises(RuntimeError, match="Unsupported"):
                db.init_schema(schema, migrate_fn=migrate)
            _check_integrity(db, 99)
            assert db.fetchall("SELECT name FROM sqlite_master") == []


def test_empty_and_null_aggregates(tmp_path: Path) -> None:
    paths = DatabasePaths(tmp_path / "market.db", tmp_path / "exec.db", tmp_path / "delivery.db")
    with DBWriter(paths.market_db) as db:
        db.init_schema(MARKET_SCHEMA_SQL, migrate_fn=migrate_market_schema)
        runtime = DeliveryRuntime(PlatformConfig(base_dir=tmp_path, dbs=paths))
        try:
            assert runtime.load_telegram_queue_counts() == (0, 0)
            empty = load_signal_stats(
                runtime.market_pool, since_ms=0, tf="all", bingx_only=False, limit=10
            )
            assert empty.summary.total_signals == 0
            assert empty.summary.avg_net_r is None
            assert empty.summary.profit_factor_r is None
            _plan(db, '{"volume_24h_usdt":null}')
            with db.transaction() as conn:
                assert seed_signal_outcomes(conn, 1, "p") == 1
                assert seed_signal_outcomes(conn, 1) == 0
            db.execute("UPDATE signal_outcomes SET status='EXPIRED_OPEN'")
            stats = load_signal_stats(
                runtime.market_pool, since_ms=0, tf="all", bingx_only=False, limit=10
            )
            assert stats.summary.closed_count == 1
            assert stats.summary.total_net_r == stats.summary.avg_net_r == 0
            assert stats.summary.avg_mfe_r is stats.summary.avg_mae_r is None
            assert stats.items[0].mfe_r is stats.items[0].mae_r is None
            assert stats.items[0].liquidity_class == "unknown"
            assert stats.items[0].result_r == 0
        finally:
            runtime.close()


def test_readonly_pool_rolls_back_lingering_transaction_so_wal_truncates(tmp_path: Path) -> None:
    db_path = tmp_path / "wal_test.db"
    with DBWriter(db_path) as writer:
        writer.init_schema(DELIVERY_SCHEMA_SQL)
        writer.execute("INSERT INTO tg_outbox(topic, text, created_at_ms) VALUES ('t', 'a', 1)")
        with ReadOnlyPool(db_path, pool_size=1) as pool:
            with pool.connection() as conn:
                conn.execute("BEGIN")
                assert conn.execute("SELECT COUNT(*) FROM tg_outbox").fetchone()[0] == 1
                assert conn.in_transaction
            with pool.connection() as conn2:
                assert not conn2.in_transaction
            writer.execute(
                "INSERT INTO tg_outbox(topic, text, created_at_ms) VALUES ('t', 'b', 2)"
            )
            ckpt_row = writer.fetchone("PRAGMA wal_checkpoint(TRUNCATE);")
            assert ckpt_row is not None
            busy, log_frames, ckpt_frames = int(ckpt_row[0]), int(ckpt_row[1]), int(ckpt_row[2])
            assert busy == 0
            assert log_frames == ckpt_frames
            wal_path = Path(f"{db_path}-wal")
            assert not wal_path.exists() or wal_path.stat().st_size == 0


def test_publication_context_boundaries() -> None:
    assert engine_cohort("profile_strategy", "profile-2026") == "profile_2026"
    assert engine_cohort("profile_strategy", None) == "unclassified"
    assert engine_cohort("other", "profile-2026") == "unclassified"
    for value in (None, 0.0, -1.0, float("inf"), float("nan"), "", True):
        assert liquidity_class("BTC/USDT", value) == "unknown"
    assert liquidity_class("BTC/USDT", 1.0) == "major"
    assert liquidity_class("ALT/USDT", 24_999_999.0) == "<25M"
    assert liquidity_class("ALT/USDT", 25_000_000.0) == "25-100M"
    assert liquidity_class("ALT/USDT", 99_999_999.0) == "25-100M"
    assert liquidity_class("ALT/USDT", 100_000_000.0) == "100M+"


def test_read_only_uri_escapes_filename(tmp_path: Path) -> None:
    with DBWriter(tmp_path / "market?#.db") as db:
        db.execute("CREATE TABLE proof (id INT)")
        with ReadOnlyPool(db.path) as pool:
            assert pool.fetchall("SELECT * FROM proof") == []


def test_covering_force_order_index_and_nested_savepoints(tmp_path: Path) -> None:
    from pt_platform.storage.market_store import load_force_order_points

    with DBWriter(tmp_path / "market.db") as db:
        db.init_schema(MARKET_SCHEMA_SQL, migrate_fn=migrate_market_schema)
        # Simulate an older 3-column index and verify migration upgrades it to 4 columns
        db.execute("DROP INDEX idx_force_orders_symbol_ts_price_side")
        db.execute(
            "CREATE INDEX idx_force_orders_symbol_ts_price ON force_orders (symbol, ts_ms, price)"
        )
        db.init_schema(MARKET_SCHEMA_SQL, migrate_fn=migrate_market_schema)

        old_cols = [
            str(r[2]) for r in db.fetchall("PRAGMA index_info('idx_force_orders_symbol_ts_price')")
        ]
        assert old_cols == []
        idx_cols = [
            str(r[2])
            for r in db.fetchall("PRAGMA index_info('idx_force_orders_symbol_ts_price_side')")
        ]
        assert idx_cols == ["symbol", "ts_ms", "price", "side"]

        plan_rows = db.fetchall(
            "EXPLAIN QUERY PLAN SELECT ts_ms, price, side FROM force_orders "
            "WHERE symbol=? AND ts_ms>=? AND ts_ms<=? ORDER BY ts_ms ASC",
            ("BTC/USDT:USDT", 100, 300),
        )
        plan_text = " ".join(str(r[3]) for r in plan_rows)
        assert "COVERING INDEX idx_force_orders_symbol_ts_price_side" in plan_text

        with db.transaction() as conn:
            conn.execute(
                "INSERT INTO force_orders VALUES "
                "(NULL, 'BTC/USDT:USDT', 150, 'BUY', 100.5, 1, 100.5, 'FILLED')"
            )
            with pytest.raises(RuntimeError, match="boom"), db.transaction() as inner:
                inner.execute(
                    "INSERT INTO force_orders VALUES "
                    "(NULL, 'BTC/USDT:USDT', 200, 'SELL', 99.5, 1, 99.5, 'FILLED')"
                )
                raise RuntimeError("boom")
            with db.transaction() as inner_ok:
                inner_ok.execute(
                    "INSERT INTO force_orders VALUES "
                    "(NULL, 'BTC/USDT:USDT', 250, 'BUY', 101.0, 1, 101.0, 'FILLED')"
                )
        assert load_force_order_points(db, "BTC/USDT:USDT", 100, 300) == [
            (150, 100.5, "BUY"),
            (250, 101.0, "BUY"),
        ]
