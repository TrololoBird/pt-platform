"""Excursion migration and statistics use one causal price-risk unit."""

from pathlib import Path

import pytest

from pt_platform.collector.signal_tracker import track_signals
from pt_platform.core.types import TF_MS, Candle, Timeframe
from pt_platform.delivery.signal_stats import load_signal_stats
from pt_platform.storage.db import DBWriter, ReadOnlyPool
from pt_platform.storage.market_store import seed_signal_outcomes, write_candles
from pt_platform.storage.outcome_context import price_excursions
from pt_platform.storage.schemas import MARKET_SCHEMA_SQL, migrate_market_schema
from pt_platform.strategies.common import StrategyPolicy

M = TF_MS["5m"]


def _plan(db: DBWriter, pid: str, direction: str = "LONG") -> None:
    sl, tp = (98, 108) if direction == "LONG" else (102, 92)
    db.execute(
        """INSERT INTO trade_plans VALUES
           (?,?,'15m','profile_strategy',0,?,'POST_ONLY',
            100,?,?,?,0,1,'reason','{}')""",
        (pid, pid, direction, sl, tp, M - 1),
    )
    with db.transaction() as conn:
        seed_signal_outcomes(conn, M - 1, pid)


def _bar(symbol: str, start: int, low: float, high: float, close: float,
         tf: Timeframe = "5m") -> Candle:
    return Candle(
        symbol, tf, start, start + TF_MS[tf] - 1, close, high, low, close,
        1, 1, 1, 1, True,
    )


def _old_schema(db: DBWriter) -> None:
    # Simulate a v7 legacy table on a temporary DB; production files are never accessed.
    if any(r[1] == "excursion_formula" for r in db.fetchall("PRAGMA table_info(signal_outcomes)")):
        db.execute("ALTER TABLE signal_outcomes DROP COLUMN excursion_formula")
    db.execute("PRAGMA user_version=7")


def _set_outcome(
    db: DBWriter, pid: str, *, start: int, fill: int, end: int,
    resolution: str = "5m", status: str = "HIT_SL",
) -> None:
    db.execute(
        """UPDATE signal_outcomes
           SET status=?,filled_bar_ts=?,filled_at_ms=?,last_checked_ts=?,resolution_tf=?,
               resolved_at_ms=?,resolved_price=98,result_r=-1,mfe_r=0.4,mae_r=0.96
           WHERE plan_id=?""",
        (status, start, fill, end, resolution, None if status == "ACTIVE" else end, pid),
    )


def test_migration_reconstructs_complete_history_once_and_excludes_legacy(tmp_path: Path) -> None:
    path = tmp_path / "market.db"
    with DBWriter(path) as db:
        db.init_schema(MARKET_SCHEMA_SQL)
        _plan(db, "COMPLETE")
        _plan(db, "PRUNED")
        _plan(db, "GAP")
        _plan(db, "ACTIVE")
        _set_outcome(db, "COMPLETE", start=M, fill=2*M-1, end=3*M-1)
        _set_outcome(db, "PRUNED", start=M, fill=2*M-1, end=3*M-1)
        _set_outcome(db, "GAP", start=M, fill=2*M-1, end=4*M-1)
        _set_outcome(db, "ACTIVE", start=M, fill=2*M-1, end=2*M-1, status="ACTIVE")
        write_candles(db, [
            _bar("COMPLETE", M, 99, 106, 101),
            _bar("COMPLETE", 2*M, 97, 104, 100),
            _bar("PRUNED", 2*M, 97, 104, 100),
            _bar("GAP", M, 99, 106, 101),
            _bar("GAP", 3*M, 97, 104, 100),
            _bar("ACTIVE", M, 99, 107, 101),
        ])
        _old_schema(db)
        immutable = (
            "SELECT plan_id,status,resolved_price,result_r FROM signal_outcomes ORDER BY plan_id"
        )
        original = db.fetchall(immutable)
        for _ in range(2):
            db.init_schema(MARKET_SCHEMA_SQL, migrate_fn=migrate_market_schema)
            result = db.fetchall(
                """SELECT plan_id,excursion_formula,mfe_r,mae_r
                   FROM signal_outcomes ORDER BY plan_id"""
            )
            assert [tuple(r) for r in result] == [
                ("ACTIVE", "price_risk_v2", 0.5, 0.5),
                ("COMPLETE", "price_risk_v2", 2.0, 1.5),
                ("GAP", "legacy_fee_denom", 0.4, 0.96),
                ("PRUNED", "legacy_fee_denom", 0.4, 0.96),
            ]
            assert [tuple(r) for r in db.fetchall(immutable)] == [tuple(r) for r in original]
            integrity = db.fetchone("PRAGMA integrity_check")
            assert integrity and integrity[0] == "ok"
    with ReadOnlyPool(path) as pool:
        stats = load_signal_stats(pool, since_ms=0, tf="all", bingx_only=False, limit=10)
        assert (stats.summary.closed_count, stats.summary.avg_mfe_r, stats.summary.avg_mae_r) == (
            3, 2.0, 1.5,
        )
        assert stats.summary.excursion_count == 1
        assert stats.summary.legacy_excursion_count == 2
        assert stats.by_tf[0].avg_mfe_r == 2
        assert {item.excursion_formula for item in stats.items} == {
            "price_risk_v2", "legacy_fee_denom",
        }


def test_native_fill_short_and_mixed_resolution_migration(tmp_path: Path) -> None:
    with DBWriter(tmp_path / "market.db") as db:
        db.init_schema(MARKET_SCHEMA_SQL)
        _plan(db, "SHORT", "SHORT")
        _set_outcome(db, "SHORT", start=3*M, fill=6*M-1, end=7*M-1, resolution="15m")
        write_candles(db, [
            _bar("SHORT", 3*M, 93, 101, 98, "15m"),
            _bar("SHORT", 6*M, 94, 103, 99),
        ])
        _old_schema(db)
        db.init_schema(MARKET_SCHEMA_SQL, migrate_fn=migrate_market_schema)
        row = db.fetchone("SELECT excursion_formula,mfe_r,mae_r FROM signal_outcomes")
        assert row and tuple(row) == ("price_risk_v2", 3.0, 1.5)


def test_active_without_history_never_mixes_old_and_new_units(tmp_path: Path) -> None:
    with DBWriter(tmp_path / "market.db") as db:
        db.init_schema(MARKET_SCHEMA_SQL)
        _plan(db, "ACTIVE")
        _set_outcome(db, "ACTIVE", start=M, fill=2*M-1, end=2*M-1, status="ACTIVE")
        _old_schema(db)
        db.init_schema(MARKET_SCHEMA_SQL, migrate_fn=migrate_market_schema)
        write_candles(db, [_bar("ACTIVE", 2*M, 97, 105, 100)])
        track_signals(db, StrategyPolicy(), now_ms=3*M)
        row = db.fetchone(
            "SELECT status,excursion_formula,mfe_r,mae_r FROM signal_outcomes"
        )
        assert row and tuple(row) == ("HIT_SL", "legacy_fee_denom", 0.4, 0.96)


def test_price_risk_has_no_absolute_epsilon_floor() -> None:
    gross = price_excursions(1e-13, 9e-14, "LONG", 1.2e-13, 8e-14)
    assert gross == pytest.approx((2.0, 2.0))
    assert price_excursions(1.0, 1.0, "LONG", 2.0, 0.5) is None
    assert price_excursions(1.0, 0.5, "LONG", float("inf"), 0.5) is None
