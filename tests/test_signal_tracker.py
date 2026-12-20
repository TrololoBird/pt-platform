"""Forward tracking of published signals against closed market candles."""

from collections.abc import Iterator
from pathlib import Path

import pytest

from pt_platform.collector.signal_tracker import track_signals
from pt_platform.core.types import TF_MS, Candle, Timeframe
from pt_platform.storage.db import DBWriter
from pt_platform.storage.market_store import prune_auxiliary_tables, write_candles
from pt_platform.storage.schemas import MARKET_SCHEMA_SQL, migrate_market_schema
from pt_platform.strategies.common import StrategyPolicy

M = TF_MS["5m"]
DAY = TF_MS["1d"]
POLICY = StrategyPolicy()


@pytest.fixture
def db(tmp_path: Path) -> Iterator[DBWriter]:
    with DBWriter(tmp_path / "market.db") as writer:
        writer.init_schema(MARKET_SCHEMA_SQL)
        writer.execute("DROP TABLE signal_outcomes")
        writer.execute("PRAGMA user_version=4")
        writer.execute("""
            INSERT INTO trade_plans VALUES (
                'plan','BTC','15m','profile',-900000,'LONG','POST_ONLY',100,98,106,
                1,900000,1,'base','{"setup_type":"PP","entry_origin":"FRVP_POC",
                "tp_source":"BASE","tp1_price":103,"net_rr":2.8}')
        """)
        writer.init_schema(MARKET_SCHEMA_SQL, migrate_fn=migrate_market_schema)
        yield writer


def bar(
    i: int, low: float, high: float, close: float, tf: Timeframe = "5m", *, closed: bool = True
) -> Candle:
    return Candle(
        "BTC", tf, i * M, i * M + TF_MS[tf] - 1, close, high, low, close, 1, 1, 1, 1, closed
    )


def check(db: DBWriter, now: int, *bars: Candle, catch_up: bool = False):
    write_candles(db, bars)
    track_signals(db, POLICY, now_ms=now, catch_up=catch_up)
    row = db.fetchone("SELECT * FROM signal_outcomes WHERE plan_id='plan'")
    assert row is not None
    return row


def test_migration_causality_expiry_and_pruning(db: DBWriter) -> None:
    row = check(
        db,
        3 * M,
        bar(0, 97, 107, 102),
        bar(1, 101, 104, 102),
        bar(2, 99, 107, 101, closed=False),
        catch_up=True,
    )
    assert row["status"] == "PENDING"
    assert row["structure_type"] == "PP" and row["entry_source"] == "FRVP_POC"
    assert row["tp_source"] == "BASE" and row["planned_net_rr"] == 2.8
    row = check(db, 4 * M, bar(3, 101, 107, 102))
    assert row["status"] == "EXPIRED_NO_FILL" and row["result_r"] is None
    prune_auxiliary_tables(db, 15 * DAY)
    assert db.fetchone("SELECT 1 FROM signal_outcomes") is None


def test_five_minute_order_net_r_and_restart(db: DBWriter) -> None:
    row = check(db, 4 * M, bar(3, 99, 102, 101), catch_up=True)
    assert row["status"] == "ACTIVE" and row["filled_bar_ts"] == 3 * M
    risk = 2 + 100 * 0.0004 + 98 * 0.0005
    assert row["result_r"] == pytest.approx((1 - 100 * 0.0004 - 101 * 0.0005) / risk)
    assert row["mfe_r"] == pytest.approx(2 / risk)
    assert row["mae_r"] == pytest.approx(1 / risk)
    row = check(db, 6 * M, bar(3, 97, 107, 100, "15m"), bar(4, 101, 107, 106), bar(5, 97, 103, 99))
    assert row["status"] == "HIT_TP" and row["same_bar_conflict"] == 0
    assert row["tp1_hit"] and row["tp1_hit_at_ms"] == 5 * M - 1
    assert row["result_r"] == pytest.approx((6 - 100 * 0.0004 - 106 * 0.0005) / risk)
    assert dict(check(db, 7 * M, catch_up=True)) == dict(row)


@pytest.mark.parametrize(("entry_stop", "both"), [(True, False), (False, True), (False, False)])
def test_short_stop_precedence(db: DBWriter, entry_stop: bool, both: bool) -> None:
    db.execute("""UPDATE trade_plans SET direction='SHORT',sl_price=102,tp_price=94,
                  meta_json='{"tp1_price":97}'""")
    row = check(
        db,
        3 * M,
        bar(1, 99, 103 if entry_stop else 101, 101),
        bar(2, 93 if both else 96, 103, 101),
        catch_up=True,
    )
    assert row["status"] == "HIT_SL" and row["resolved_price"] == 102
    assert row["result_r"] == pytest.approx(-1)
    assert row["same_bar_conflict"] == (entry_stop or both)
    assert not row["tp1_hit"]


def test_pruned_history_then_five_minute_resume_and_timeout(db: DBWriter) -> None:
    row = check(db, 7 * M, bar(3, 99, 102, 101, "15m"), bar(6, 101, 104, 102), catch_up=True)
    assert row["status"] == "ACTIVE" and row["filled_bar_ts"] == 3 * M
    assert row["tp1_hit"] and row["tp1_hit_at_ms"] == 7 * M - 1
    row = check(db, 3 * DAY + 7 * M, bar(3 * DAY // M + 6, 99, 104, 103))
    assert row["status"] == "EXPIRED_OPEN" and row["resolved_price"] == 103


def test_restart_before_buffered_last_eligible_close(db: DBWriter) -> None:
    row = check(db, 4 * M + 1, bar(1, 101, 105, 102), bar(2, 101, 105, 103), catch_up=True)
    assert row["status"] == "PENDING"
    row = check(db, 4 * M + 2, bar(3, 99, 102, 101))
    assert row["status"] == "ACTIVE"


def test_fine_history_wins_on_partially_pruned_native_bar(db: DBWriter) -> None:
    db.execute("UPDATE trade_plans SET created_at_ms=?,expires_at_ms=?", (3 * M, 6 * M))
    row = check(
        db,
        6 * M,
        bar(3, 97, 107, 102, "15m"),
        bar(4, 99, 102, 101),
        bar(5, 101, 107, 106),
        catch_up=True,
    )
    assert row["status"] == "HIT_TP"
    assert row["filled_bar_ts"] == 4 * M


def test_legacy_plan_retains_published_rr_and_structure(db: DBWriter) -> None:
    db.execute("""UPDATE trade_plans SET reason='BASE/BASE_PLUS_BASE/ACTIVE net_rr=4.21',
                  meta_json='{}'""")
    row = check(db, M, catch_up=True)
    assert row["structure_type"] == "BASE_PLUS_BASE" and row["planned_net_rr"] == 4.21
