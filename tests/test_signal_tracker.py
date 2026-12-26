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
    row = check(db, 4 * M, bar(3, 101, 105, 102))
    assert row["status"] == "PENDING" and row["result_r"] is None
    prune_auxiliary_tables(db, 15 * DAY)
    assert db.fetchone("SELECT 1 FROM signal_outcomes") is not None


def test_five_minute_order_net_r_and_restart(db: DBWriter) -> None:
    db.execute("UPDATE trade_plans SET created_at_ms=?", (3 * M - 1,))
    row = check(db, 4 * M, bar(3, 99, 102, 101), catch_up=True)
    assert row["status"] == "ACTIVE" and row["filled_bar_ts"] == 3 * M
    risk = 2 + 100 * 0.0004 + 98 * 0.0005
    assert row["result_r"] == pytest.approx((1 - 100 * 0.0004 - 101 * 0.0005) / risk)
    assert row["mfe_r"] == 0.5
    assert row["mae_r"] == 0.5
    row = check(db, 6 * M, bar(3, 97, 107, 100, "15m"), bar(4, 101, 107, 106), bar(5, 97, 103, 99))
    assert row["status"] == "HIT_TP" and row["same_bar_conflict"] == 0
    assert row["tp1_hit"] and row["tp1_hit_at_ms"] == 5 * M - 1
    assert row["result_r"] == pytest.approx((6 - 100 * 0.0004 - 106 * 0.0005) / risk)
    assert dict(check(db, 7 * M, catch_up=True)) == dict(row)


@pytest.mark.parametrize(
    ("entry_stop", "both", "expected_conflict"),
    [(True, False, 0), (True, True, 1), (False, True, 1), (False, False, 0)],
)
def test_short_stop_precedence(
    db: DBWriter, entry_stop: bool, both: bool, expected_conflict: int
) -> None:
    db.execute("""UPDATE trade_plans SET direction='SHORT',sl_price=102,tp_price=94,
                  meta_json='{"tp1_price":97}'""")
    bar1_low = 93 if (entry_stop and both) else 99
    row = check(
        db,
        3 * M,
        bar(1, bar1_low, 103 if entry_stop else 101, 101),
        bar(2, 93 if both else 96, 103, 101),
        catch_up=True,
    )
    assert row["status"] == "HIT_SL" and row["resolved_price"] == 102
    assert row["result_r"] == pytest.approx(-1)
    assert row["same_bar_conflict"] == expected_conflict
    assert row["mae_r"] >= 1
    if entry_stop:
        assert row["mfe_r"] == 0
    assert not row["tp1_hit"]


def test_pruned_history_then_five_minute_resume_and_timeout(db: DBWriter) -> None:
    row = check(db, 7 * M, bar(3, 99, 102, 101, "15m"), bar(6, 101, 104, 102), catch_up=True)
    assert row["status"] == "ACTIVE" and row["filled_bar_ts"] == 3 * M
    assert row["tp1_hit"] and row["tp1_hit_at_ms"] == 7 * M - 1
    row = check(db, 3 * DAY + 7 * M, bar(3 * DAY // M + 6, 99, 104, 103))
    assert row["status"] == "ACTIVE" and row["resolved_price"] is None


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


def test_profile_progress_survives_prune_and_restart(db: DBWriter) -> None:
    db.execute("""UPDATE trade_plans SET strategy='profile_strategy',
                  meta_json='{"policy_version":"profile-2026"}'""")
    row = check(db, 2 * M, bar(1, 99, 102, 101), catch_up=True)
    assert row["engine_cohort"] == "profile_2026" and row["resolution_tf"] == "5m"
    db.execute("DELETE FROM candles")
    row = check(db, 3 * M, bar(2, 101, 107, 106), catch_up=True)
    assert row["status"] == "HIT_TP" and row["resolution_tf"] == "5m"


def test_migration_reconstructs_native_fill(db: DBWriter) -> None:
    row = check(db, 7 * M, bar(3, 99, 102, 101, "15m"), bar(6, 101, 104, 102), catch_up=True)
    assert row["resolution_tf"] == "15m"
    for field in ("resolution_tf", "engine_cohort", "liquidity_class"):
        db.execute(f"ALTER TABLE signal_outcomes DROP COLUMN {field}")
    db.init_schema(MARKET_SCHEMA_SQL, migrate_fn=migrate_market_schema)
    db.init_schema(MARKET_SCHEMA_SQL, migrate_fn=migrate_market_schema)
    assert dict(check(db, 7 * M)) == dict(row)
    assert row["engine_cohort"] == "unclassified"


def test_backfill_uses_publication_volume(db: DBWriter) -> None:
    db.execute(
        """UPDATE trade_plans SET strategy='profile_strategy',
        created_at_ms=?, expires_at_ms=?,
        meta_json='{"policy_version":"profile-2026","volume_24h_usdt":20000000}',
        symbol='ALT/USDT:USDT'""",
        (7 * DAY, 9 * DAY),
    )
    row = check(db, 7 * DAY, catch_up=True)
    assert row["liquidity_class"] == "<25M"
    for field in ("resolution_tf", "engine_cohort", "liquidity_class"):
        db.execute(f"ALTER TABLE signal_outcomes DROP COLUMN {field}")
    db.init_schema(MARKET_SCHEMA_SQL, migrate_fn=migrate_market_schema)
    assert dict(check(db, 7 * DAY)) == dict(row)
    assert row["engine_cohort"] == "profile_2026"


def test_active_daily_plan_survives_publication_retention(db: DBWriter) -> None:
    db.execute(
        "UPDATE trade_plans SET tf='1d', created_at_ms=?, expires_at_ms=?",
        (DAY - 1, 4 * DAY),
    )
    row = check(db, 2 * DAY, bar(288, 99, 102, 101), catch_up=True)
    assert row["status"] == "ACTIVE"
    prune_auxiliary_tables(db, 14 * DAY + 1000)
    assert db.fetchone("SELECT 1 FROM signal_outcomes")


def test_v6_migration_preserves_existing_limit(db: DBWriter) -> None:
    original = check(db, 2 * M, bar(1, 99, 102, 101), catch_up=True)
    db.execute("ALTER TABLE signal_outcomes DROP COLUMN entry_mode")
    db.execute("PRAGMA user_version=6")
    db.init_schema(MARKET_SCHEMA_SQL, migrate_fn=migrate_market_schema)
    db.init_schema(MARKET_SCHEMA_SQL, migrate_fn=migrate_market_schema)
    assert dict(check(db, 2 * M)) == dict(original)


def test_tp_before_fill_cancels_permanently(db: DBWriter) -> None:
    row = check(db, 2 * M, bar(1, 101, 106, 102), catch_up=True)
    assert row["status"] == "CANCELLED_BEFORE_FILL"
    assert check(db, 3 * M, bar(2, 99, 101, 100))["filled_at_ms"] is None
    assert row["cancel_reason"] == "TP_BEFORE_FILL"


def test_zone_gone_before_fill(db: DBWriter) -> None:
    db.execute("""UPDATE trade_plans SET expires_at_ms=1800000,
        meta_json='{"zone_id":"gone"}'""")
    row = check(
        db,
        4 * M,
        bar(0, 101, 104, 102, "15m"),
        bar(2, 101, 104, 102),
        bar(3, 99, 101, 100),
        catch_up=True,
    )
    assert row["status"] == "CANCELLED_BEFORE_FILL"
    assert row["resolved_at_ms"] == 3 * M - 1


def test_migrate_status_constraint_without_losing_plan(db: DBWriter) -> None:
    db.execute("DROP TABLE signal_outcomes")
    db.init_schema(MARKET_SCHEMA_SQL.replace("'CANCELLED_BEFORE_FILL',", ""))
    original = check(db, M, catch_up=True)
    db.init_schema(MARKET_SCHEMA_SQL, migrate_fn=migrate_market_schema)
    assert dict(check(db, M)) == dict(original)
    assert check(db, 2 * M, bar(1, 101, 107, 104))["status"] == "CANCELLED_BEFORE_FILL"


def test_late_native_close_retires_pending_after_five_minute_progress(db: DBWriter) -> None:
    db.execute("""UPDATE trade_plans SET created_at_ms=?, expires_at_ms=1800000,
                  meta_json='{"zone_id":"gone"}'""", (2 * M - 1,))
    assert check(db, 3 * M, bar(2, 101, 104, 102), catch_up=True)["status"] == "PENDING"
    row = check(db, 3 * M, bar(0, 101, 104, 102, "15m"))
    assert row["status"] == "CANCELLED_BEFORE_FILL" and row["filled_at_ms"] is None


def test_source_left_window(db: DBWriter) -> None:
    db.execute("""UPDATE trade_plans SET expires_at_ms=0,
                  meta_json='{"zone_id":"futures:BTC:15m:BASE:0:1"}'""")
    row = check(db, 6 * M, bar(3, 101, 104, 102, "15m"), bar(5, 101, 104, 102), catch_up=True)
    assert row["status"] == "CANCELLED_BEFORE_FILL" and row["cancel_reason"] == "WINDOW_EXPIRED"


@pytest.mark.parametrize("reason", ["MITIGATED", "CHOPPED", "INVALIDATED"])
def test_retirement_on_native_close_and_immediate_api_status(db: DBWriter, reason: str) -> None:
    from pt_platform.core.json_codec import dumps_str
    from pt_platform.delivery.decision_trace import plan_row_to_dto
    from tests.test_structures import BASE, BREAK, Bar

    step = TF_MS["15m"]
    series: list[Bar] = [*BASE, BREAK]
    if reason == "MITIGATED":
        later: list[Bar] = [(100.5, 104, 100.1, 103.5)]
    elif reason == "CHOPPED":
        later = [(100.5, 100.7, 100.1, 100.4)] * 3
    else:
        later = [(97, 97.5, 96, 97)]
    created = len(series) * step - 1
    zone_id = f"futures:BTC:15m:BASE:0:{20 * step}"
    db.execute(
        "UPDATE trade_plans SET created_at_ms=?, expires_at_ms=0,meta_json=?",
        (created, dumps_str({"zone_id": zone_id, "policy_version": "profile-2026"})),
    )
    native = [
        Candle("BTC", "15m", i * step, (i + 1) * step - 1, o, h, low, c, 1, 1, 1, 1, True)
        for i, (o, h, low, c) in enumerate(series + later)
    ]
    end = native[-1].close_ts
    row = check(db, end, *native, catch_up=True)
    assert row["status"] == "CANCELLED_BEFORE_FILL" and row["cancel_reason"] == reason
    assert row["resolved_at_ms"] == row["updated_at_ms"] == end
    joined = db.fetchone("""SELECT p.*,o.status outcome_status,o.cancel_reason
      FROM trade_plans p JOIN signal_outcomes o USING(plan_id)""")
    assert joined
    dto, status = plan_row_to_dto(joined)
    assert not dto.is_active and status == "CANCELLED_BEFORE_FILL" and dto.cancel_reason == reason


def test_native_check_once_per_boundary_outside_write_transaction(
    db: DBWriter,
) -> None:
    from unittest.mock import patch

    from pt_platform.collector import signal_tracker as tracker
    from tests.test_structures import BASE, BREAK

    step = TF_MS["15m"]
    series = [*BASE, BREAK, (103, 104, 102, 103)]
    created = (len(series) - 1) * step - 1
    zone_id = f"futures:BTC:15m:BASE:0:{20 * step}"
    db.execute("""UPDATE trade_plans SET created_at_ms=?, expires_at_ms=0,
               meta_json=json_object('zone_id',?)""",
               (created, zone_id))
    db.execute("""INSERT INTO trade_plans SELECT 'second',symbol,tf,strategy,1,direction,
        entry_mode,entry_price,sl_price,tp_price,created_at_ms,0,1,reason,'{"zone_id":"gone"}'
        FROM trade_plans""")
    native = [
        Candle("BTC", "15m", i * step, (i + 1) * step - 1, o, h, low, c, 1, 1, 1, 1, True)
        for i, (o, h, low, c) in enumerate(series)
    ]
    end = native[-1].close_ts
    compute = tracker.compute_liquidity_detector

    def unlocked(*args, **kwargs):
        assert not db.execute("SELECT 1").connection.in_transaction
        return compute(*args, **kwargs)

    with patch.object(tracker, "_zone_retired", wraps=tracker._zone_retired) as retired, \
         patch.object(tracker, "compute_liquidity_detector", side_effect=unlocked) as detector:
        assert check(db, end, *native, catch_up=True)["status"] == "PENDING"
        assert retired.call_count == 2 and detector.call_count == 1
        check(db, end + M, bar(len(series) * 3, 102, 104, 103))
        assert retired.call_count == 2


def test_null_publication_volume_and_native_recovery(db: DBWriter) -> None:
    from pt_platform.storage.market_store import seed_signal_outcomes
    from pt_platform.storage.outcome_context import backfill_outcomes

    db.execute("""UPDATE trade_plans SET expires_at_ms=1800000,
                  meta_json='{"zone_id":"gone","volume_24h_usdt":null}'""")
    with db.transaction() as conn:
        conn.execute("DELETE FROM signal_outcomes")
        seed_signal_outcomes(conn, 1)
        query = "SELECT liquidity_class FROM signal_outcomes"
        assert conn.execute(query).fetchone()[0] == "unknown"
        conn.execute("UPDATE signal_outcomes SET liquidity_class='major'")
        backfill_outcomes(conn)
        assert conn.execute(query).fetchone()[0] == "unknown"
    write_candles(db, [bar(0, 101, 104, 102, "15m")])
    track_signals(db, POLICY, now_ms=3*M, symbols={"BTC"}, catch_up=True)
    row = db.fetchone("SELECT status FROM signal_outcomes")
    assert row and row[0] == "CANCELLED_BEFORE_FILL"


def test_pending_plan_survives_left_window_shift_with_saved_geometry(db: DBWriter) -> None:
    from pt_platform.core.json_codec import dumps_str
    from tests.test_structures import BASE, BREAK

    step = TF_MS["15m"]
    series = [*BASE, BREAK]
    created = len(series) * step - 1
    # Zone formed at bars 0..5, then window shifts past bar 5 so zone_id drops from calc
    zone_id = f"futures:BTC:15m:BASE:0:{5 * step}"
    meta = {
        "zone_id": zone_id,
        "policy_version": "profile-2026",
        "zone_kind": "BASE",
        "zone_bottom": 99.0,
        "zone_top": 101.0,
        "zone_poc": 100.0,
        "zone_val": 99.5,
        "zone_vah": 100.5,
    }
    db.execute(
        "UPDATE trade_plans SET created_at_ms=?, expires_at_ms=0, meta_json=?",
        (created, dumps_str(meta)),
    )
    # Write bars 0..6 (bars after created stay above zone [99, 101])
    initial = [
        Candle("BTC", "15m", i * step, (i + 1) * step - 1, o, h, low, c, 1, 1, 1, 1, True)
        for i, (o, h, low, c) in enumerate(series)
    ]
    later_safe = [
        Candle("BTC", "15m", i * step, (i + 1) * step - 1, 103.0, 104.0, 102.5, 103.5, 1, 1, 1, 1)
        for i in range(len(series), len(series) + 4)
    ]
    write_candles(db, initial + later_safe)
    # Delete bars 0..3 so snapshot starts at bar 4 (> zone start_ts=0), dropping zone_id
    db.execute("DELETE FROM candles WHERE symbol='BTC' AND tf='15m' AND open_ts < ?", (4 * step,))

    row = check(db, later_safe[-1].close_ts, catch_up=True)
    assert row["status"] == "PENDING"

    # Now a closed native candle breaks below the saved zone -> retires as INVALIDATED
    break_bar = Candle(
        "BTC",
        "15m",
        (len(series) + 4) * step,
        (len(series) + 5) * step - 1,
        98.5,
        98.8,
        96.0,
        97.0,
        1,
        1,
        1,
        1,
        True,
    )
    row = check(db, break_bar.close_ts, break_bar)
    assert row["status"] == "CANCELLED_BEFORE_FILL"
    assert row["cancel_reason"] == "INVALIDATED"


def test_trap_flip_and_stale_cancel_do_not_mark_untested_zone_mitigated(db: DBWriter) -> None:
    from pt_platform.collector.signal_tracker import zone_remains_fresh
    from pt_platform.core.json_codec import dumps_str
    from pt_platform.storage.market_store import registered_zones
    from tests.test_structures import BASE, BREAK

    step = TF_MS["15m"]
    series = [*BASE, BREAK]
    created = len(series) * step - 1
    zone_id = f"futures:BTC:15m:BASE:0:{20 * step}"
    db.execute(
        "UPDATE trade_plans SET entry_price=99.1, sl_price=97.0, created_at_ms=?, expires_at_ms=0, "
        "meta_json=? WHERE plan_id='plan'",
        (created, dumps_str({"zone_id": zone_id, "policy_version": "profile-2026"})),
    )
    db.execute("UPDATE signal_outcomes SET entry_price=99.1, sl_price=97.0 WHERE plan_id='plan'")
    # Bar 1 enters zone above entry=99.1 (deepest_contact <= val, prev_c <= val);
    # Bar 2 closes < val with high < entry=99.1 -> triggers TRAP flip (BEAR) before fill!
    touch_bar = (102.5, 102.6, 99.2, 99.3)
    trap_bar = (98.8, 99.05, 97.5, 98.0)
    native = [
        Candle("BTC", "15m", i * step, (i + 1) * step - 1, o, h, low, c, 1, 1, 1, 1, True)
        for i, (o, h, low, c) in enumerate([*series, touch_bar, trap_bar])
    ]
    end = native[-1].close_ts
    row = check(db, end, *native, catch_up=True)
    assert row["status"] == "CANCELLED_BEFORE_FILL"
    assert row["cancel_reason"] == "TRAP_FLIPPED"
    assert zone_remains_fresh(row["cancel_reason"]) is True

    # A plan cancelled for STALE_ORDER / CONTEXT_CHANGED frees both registered_zones and
    # idx_profile_zone so write_trade_plan_and_alert persists a fresh plan on the same zone.
    db.execute("UPDATE signal_outcomes SET cancel_reason='STALE_ORDER'")
    assert (zone_id, "LONG") not in registered_zones(db, "BTC", "15m")
    from pt_platform.core.types import DecisionTraceRecord, TradePlan
    from pt_platform.storage.market_store import write_trade_plan_and_alert

    reentry_plan = TradePlan(
        plan_id="plan-reentry",
        symbol="BTC",
        tf="15m",
        strategy="profile",
        strategy_bar_ts=end + 1,
        direction="LONG",
        entry_mode="POST_ONLY",
        entry_price=99.1,
        sl_price=97.0,
        tp_price=106.0,
        created_at_ms=end + 1,
        expires_at_ms=0,
        risk_scale=1.0,
        reason="reentry",
        meta_json=dumps_str({"zone_id": zone_id, "policy_version": "profile-2026"}),
    )
    reentry_trace = DecisionTraceRecord(
        trace_id=DecisionTraceRecord.make_trace_id(
            symbol="BTC", market="futures", tf="15m", bar_open_ts=end + 1
        ),
        symbol="BTC",
        market="futures",
        tf="15m",
        bar_open_ts=end + 1,
        bar_close_ts=end + step,
        evaluated_at_ms=end + step,
        verdict="PLAN_FORMED",
        plan_id="plan-reentry",
        expires_at_ms=0,
        observations_json="[]",
        reasons_json="[]",
        metrics_json="{}",
    )
    assert write_trade_plan_and_alert(
        db,
        reentry_plan,
        alert_id="alert-reentry",
        module="signals",
        severity="INFO",
        title="reentry",
        body="reentry",
        payload_json="{}",
        bar_ts=end + 1,
        created_at_ms=end + 1,
        trace=reentry_trace,
    ) == (True, True)
    assert zone_remains_fresh("MITIGATED") is False
    assert zone_remains_fresh("CHOPPED") is False
    assert zone_remains_fresh("INVALIDATED") is False


def test_signal_tracker_stops_strictly_before_5m_gap_and_resumes_after_heal(db: DBWriter) -> None:
    # Fill entry on bar 1 (last_checked_ts = 2*M - 1)
    row = check(db, 2 * M, bar(1, 99, 102, 101), catch_up=True)
    assert row["status"] == "ACTIVE" and row["last_checked_ts"] == 2 * M - 1

    # Bar 2 is missing while bar 3 (which would hit SL=98) arrives -> must stop at 2*M - 1
    row = check(db, 4 * M, bar(3, 95, 101, 96))
    assert row["status"] == "ACTIVE"
    assert row["last_checked_ts"] == 2 * M - 1

    # Once missing bar 2 (hitting TP=106) is healed, tracker processes bar 2 before bar 3
    row = check(db, 4 * M, bar(2, 100.5, 107, 106.5))
    assert row["status"] == "HIT_TP"
    assert row["resolved_at_ms"] == 3 * M - 1


def test_signal_tracker_stops_before_missing_first_5m_bar_when_last_checked_is_none(
    db: DBWriter,
) -> None:
    from pt_platform.storage.market_store import seed_signal_outcomes

    # Plan published at close of bar 0 -> first eligible 5m bar is bar 1 (open_ts == M).
    created = M - 1
    db.execute("UPDATE trade_plans SET created_at_ms=?, expires_at_ms=?", (created, 10 * M))
    with db.transaction() as conn:
        seed_signal_outcomes(conn, created)
    # Skip first bar (bar 1); bar 2 arrives first (would fill + hit SL if processed out of order).
    row = check(db, 3 * M, bar(2, 97, 101, 97.5))
    assert row["status"] == "PENDING"
    assert row["last_checked_ts"] is None

    # Healing bar 1 lets tracker fill on bar 1 first, then resolve SL on bar 2.
    row = check(db, 3 * M, bar(1, 99.5, 102, 101))
    assert row["status"] == "HIT_SL"
    assert row["filled_bar_ts"] == M
    assert row["resolved_at_ms"] == 3 * M - 1


def test_signal_tracker_catch_up_stops_before_missing_first_bar_with_prior_history(
    db: DBWriter,
) -> None:
    created = 2 * M - 1
    db.execute("UPDATE trade_plans SET created_at_ms=?, expires_at_ms=?", (created, 10 * M))
    # Earlier 5m history (bars 0..1) exists; bar 2 (first after created) is missing.
    row = check(
        db,
        4 * M,
        bar(0, 102, 104, 103),
        bar(1, 102, 104, 103),
        bar(3, 97, 101, 97.5),
        catch_up=True,
    )
    assert row["status"] == "PENDING"
    assert row["last_checked_ts"] is None

    # Once bar 2 heals, catch-up fills on bar 2 first and resolves SL on bar 3.
    row = check(db, 4 * M, bar(2, 99.5, 102, 101), catch_up=True)
    assert row["status"] == "HIT_SL"
    assert row["filled_bar_ts"] == 2 * M
    assert row["resolved_at_ms"] == 4 * M - 1


def test_signal_tracker_oms_tp1_be_parity(db: DBWriter) -> None:
    entry = 100.0
    sl = 98.0
    tp1 = 103.0
    tp = 106.0
    cost = entry * (POLICY.maker_fee_rate + POLICY.spread_cost_rate)
    risk = abs(entry - sl) + cost + sl * POLICY.taker_fee_rate
    be_stop = entry * (1.0 + POLICY.fee_floor + 0.0012)
    r_tp1 = ((tp1 - entry) - cost - tp1 * POLICY.taker_fee_rate) / risk
    r_be = ((be_stop - entry) - cost - be_stop * POLICY.taker_fee_rate) / risk
    r_tp = ((tp - entry) - cost - tp * POLICY.taker_fee_rate) / risk

    # Bar 3 fills at entry=100; bar 4 reaches tp1=103 (close=102.5, high=103.5);
    # bar 5 drops through be_stop=100.30 (low=100.0); bar 6 hits original sl=98.
    db.execute("UPDATE trade_plans SET created_at_ms=?", (3 * M - 1,))
    row = check(db, 4 * M, bar(3, 99.5, 101.0, 100.5), catch_up=True)
    assert row["status"] == "ACTIVE"
    row = check(db, 5 * M, bar(4, 100.5, 103.5, 102.5))
    assert row["tp1_hit"] == 1
    assert row["oms_be_hit"] == 0
    row = check(db, 6 * M, bar(5, 100.0, 102.5, 100.2))
    assert row["status"] == "ACTIVE"
    assert row["oms_be_hit"] == 1
    assert row["oms_result_r"] == pytest.approx(0.5 * r_tp1 + 0.5 * r_be)
    row = check(db, 7 * M, bar(6, 97.5, 100.5, 98.0))
    assert row["status"] == "HIT_SL"
    assert row["result_r"] < 0
    assert row["oms_be_hit"] == 1
    assert row["oms_result_r"] == pytest.approx(0.5 * r_tp1 + 0.5 * r_be)
    assert row["oms_result_r"] > 0

    # When price hits TP1 then TP without hitting BE, OMS matches 50% TP1 + 50% TP.
    db.execute(
        "UPDATE signal_outcomes SET status='PENDING', tp1_hit=0, tp1_hit_at_ms=NULL, "
        "filled_at_ms=NULL, filled_bar_ts=NULL, resolved_at_ms=NULL, resolved_price=NULL, "
        "result_r=NULL, oms_result_r=NULL, oms_be_hit=0, last_checked_ts=NULL"
    )
    db.execute("DELETE FROM candles")
    row_tp = check(
        db,
        7 * M,
        bar(3, 99.5, 101.0, 100.5),
        bar(4, 100.8, 103.5, 103.0),
        bar(5, 102.5, 106.5, 106.0),
        catch_up=True,
    )
    assert row_tp["status"] == "HIT_TP"
    assert row_tp["oms_be_hit"] == 0
    assert row_tp["oms_result_r"] == pytest.approx(0.5 * r_tp1 + 0.5 * r_tp)


def test_missing_prefix_marks_incomplete_d2_13(db: DBWriter) -> None:
    # Plan created at ts=1 (expects bar(1)), but earliest bar in DB is bar(5) -> INCOMPLETE
    row = check(db, 6 * M, bar(5, 97, 107, 102), catch_up=True)
    assert row["status"] == "INCOMPLETE"
    assert row["cancel_reason"] == "MISSING_PREFIX_BARS"
    assert row["filled_at_ms"] is None
    assert row["result_r"] is None


def test_zone_retired_passes_tick_size_and_lower_tf_volume_bars(
    db: DBWriter, monkeypatch: pytest.MonkeyPatch
) -> None:
    import numpy as np

    import pt_platform.collector.signal_tracker as st_mod
    from pt_platform.core.types import TF_MS
    from pt_platform.indicators.common import OHLCVArrays
    from pt_platform.indicators.liquidity_detector import LiquidityDetectorResult

    step = TF_MS["1h"]
    ts_list = [1_700_000_000_000 + i * step for i in range(30)]
    for t in ts_list:
        db.execute(
            """INSERT OR REPLACE INTO candles(
                symbol,tf,open_ts,close_ts,open,high,low,close,volume,quote_volume,
                taker_buy_quote_volume
            ) VALUES ('BTC/USDT:USDT','1h',?,?,100,101,99,100,10,1000,500)""",
            (t, t + step - 1),
        )
    # Seed 5m lower-TF candles spanning the 1h window so load_frvp_source_bars resolves '5m'.
    step5 = TF_MS["5m"]
    for t5 in range(ts_list[0], ts_list[-1] + step, step5):
        db.execute(
            """INSERT OR REPLACE INTO candles(
                symbol,tf,open_ts,close_ts,open,high,low,close,volume,quote_volume,
                taker_buy_quote_volume
            ) VALUES ('BTC/USDT:USDT','5m',?,?,100,101,99,100,2,200,100)""",
            (t5, t5 + step5 - 1),
        )
    db.execute(
        """INSERT OR REPLACE INTO instruments(symbol,exchange_id,base,quote,tick_size,step_size,
           min_qty,min_notional,price_precision,amount_precision,volume_24h_usdt,tradable_on_bingx,
           is_active,updated_at_ms)
           VALUES ('BTC/USDT:USDT','binanceusdm','BTC','USDT',0.25,0.001,0.001,5.0,2,3,1e8,1,1,1)"""
    )
    captured: dict[str, object] = {}

    def fake_detect(
        ohlcv: OHLCVArrays,
        *,
        symbol: str = "",
        tf: str = "",
        tick_size: float = 0.0,
        volume_bars: OHLCVArrays | None = None,
        volume_source_tf: str = "",
    ) -> LiquidityDetectorResult:
        _ = (symbol, tf)
        captured["tick_size"] = tick_size
        captured["volume_source_tf"] = volume_source_tf
        captured["has_volume_bars"] = volume_bars is not None and len(volume_bars) > 0
        n = len(ohlcv)
        z = np.zeros(n, dtype=np.int64)
        return LiquidityDetectorResult(
            (), z, z, z, z, z, np.zeros(n, dtype=np.bool_), z
        )

    monkeypatch.setattr(st_mod, "compute_liquidity_detector", fake_detect)
    state: dict[str, object] = {
        "symbol": "BTC/USDT:USDT",
        "tf": "1h",
        "zone_id": f"futures:BTC/USDT:USDT:1h:BASE:{ts_list[1]}:{ts_list[5]}",
        "direction": "LONG",
        "created_at_ms": ts_list[-1] + step - 1,
        "meta_json": "{}",
    }
    st_mod._zone_retired(db, state, ts_list[-1] + step - 1, {})
    assert captured == {
        "tick_size": 0.25,
        "volume_source_tf": "5m",
        "has_volume_bars": True,
    }


def test_atom_short_recovery_only_after_two_native_bodies(db: DBWriter) -> None:
    db.execute("""UPDATE trade_plans SET symbol='ATOM/USDT:USDT',direction='SHORT',
        entry_price=4.50,sl_price=4.65,tp_price=4.10,
        meta_json='{"zone_val":4.48,"zone_vah":4.51,"zone_bottom":4.46,"zone_top":4.52}'""")

    def atom(i: int, low: float, close: float, tf: Timeframe = "5m") -> Candle:
        return Candle(
            "ATOM/USDT:USDT", tf, i*M, i*M+TF_MS[tf]-1, close, 4.56, low, close, 1, 1, 1, 1, True
        )

    row = check(
        db, 9*M, atom(1, 4.49, 4.50), atom(2, 4.49, 4.50),
        atom(3, 4.50, 4.54, "15m"), atom(6, 4.49, 4.54, "15m"),
        *(atom(i, 4.49 if i == 7 else 4.50, 4.54) for i in range(3, 9)), catch_up=True,
    )
    assert row["oms_be_hit"] == 0  # A wick before the second close cannot exit at BE.
    row = check(db, 10*M, atom(9, 4.48, 4.52))
    assert row["oms_be_hit"] == 1
    assert row["oms_result_r"] == pytest.approx(0, abs=0.0001)
    later = check(db, 11*M, atom(10, 4.49, 4.55))
    assert later["oms_result_r"] == row["oms_result_r"]
    assert later["result_r"] != row["result_r"]


def test_signal_tracker_grid_fills_both_legs_and_computes_weighted_oms_r(db: DBWriter) -> None:
    """2-leg grid: leg1+leg2 fill -> weighted Entry_avg and oms_result_r."""
    from pt_platform.core.json_codec import dumps_str, loads
    from pt_platform.strategies.common import compute_grid_allocations

    legs = [{"leg": 1, "price": 100.0, "weight": 0.3}, {"leg": 2, "price": 99.0, "weight": 0.7}]
    pol = StrategyPolicy(enable_multi_order_grid=True, cancel_unfilled_grid_on_be=True)
    db.execute(
        """UPDATE trade_plans SET tf='4h', entry_price=100.0, sl_price=95.0, tp_price=110.0,
           created_at_ms=?, meta_json=?""",
        (
            M - 1,
            dumps_str({"tp1_price": 105.0, "grid_legs": legs}),
        ),
    )
    allocs = compute_grid_allocations(
        legs=legs,
        sl_price=95.0,
        direction="LONG",
        total_risk_usdt=1.0,
        round_trip_cost_rate=pol.round_trip_cost_rate,
        stop_slippage_rate=0.0,
        weighting_mode=pol.grid_weighting_mode,
    )
    # Bar 1 touches leg 1 (100.0) only, stays above leg 2 (99.0).
    write_candles(db, (bar(1, 99.5, 102.0, 101.0),))
    track_signals(db, pol, now_ms=2 * M, catch_up=True)
    r1 = db.fetchone("SELECT * FROM signal_outcomes WHERE plan_id='plan'")
    assert r1 is not None and r1["status"] == "ACTIVE"
    gs1 = loads(str(r1["grid_state_json"]))["legs"]
    assert [g["filled"] for g in gs1] == [True, False]

    # Bar 2 dips through leg 2 (99.0), then Bar 3 hits TP (110.0).
    write_candles(db, (bar(2, 98.8, 101.0, 100.0), bar(3, 100.0, 111.0, 110.5)))
    track_signals(db, pol, now_ms=4 * M)
    r2 = db.fetchone("SELECT * FROM signal_outcomes WHERE plan_id='plan'")
    assert r2 is not None and r2["status"] == "HIT_TP"
    gs2 = loads(str(r2["grid_state_json"]))["legs"]
    assert [g["filled"] for g in gs2] == [True, True]

    entry_fee = pol.maker_fee_rate + pol.spread_cost_rate

    def _expected_grid_r(exit_px: float) -> float:
        return sum(
            a.qty * ((exit_px - a.price) - a.price * entry_fee - exit_px * pol.taker_fee_rate)
            for a in allocs
        )

    expected = 0.5 * _expected_grid_r(105.0) + 0.5 * _expected_grid_r(110.0)
    assert r2["oms_result_r"] == pytest.approx(expected, rel=1e-6)
    assert r2["oms_result_r"] != pytest.approx(r2["result_r"], rel=1e-3)


def test_signal_tracker_grid_cancels_unfilled_leg2_on_tp1_be(db: DBWriter) -> None:
    """2-leg grid: leg 1 fills, TP1 hits -> leg 2 cancelled; drop to leg 2 exits at BE on leg 1."""
    from pt_platform.core.json_codec import dumps_str, loads
    from pt_platform.strategies.common import compute_grid_allocations

    legs = [{"leg": 1, "price": 100.0, "weight": 0.3}, {"leg": 2, "price": 98.0, "weight": 0.7}]
    pol = StrategyPolicy(enable_multi_order_grid=True, cancel_unfilled_grid_on_be=True)
    db.execute(
        """UPDATE trade_plans SET tf='4h', entry_price=100.0, sl_price=95.0, tp_price=112.0,
           created_at_ms=?, meta_json=?""",
        (M - 1, dumps_str({"tp1_price": 105.0, "grid_legs": legs})),
    )
    allocs = compute_grid_allocations(
        legs=legs,
        sl_price=95.0,
        direction="LONG",
        total_risk_usdt=1.0,
        round_trip_cost_rate=pol.round_trip_cost_rate,
        stop_slippage_rate=0.0,
        weighting_mode=pol.grid_weighting_mode,
    )
    # Bar 1 fills leg 1 only; Bar 2 hits TP1=105 (cancels leg 2); Bar 3 drops through leg 2 (98).
    write_candles(
        db,
        (
            bar(1, 99.5, 102.0, 101.0),
            bar(2, 101.0, 106.0, 104.0),
            bar(3, 97.5, 103.0, 99.0),
        ),
    )
    track_signals(db, pol, now_ms=4 * M, catch_up=True)
    row = db.fetchone("SELECT * FROM signal_outcomes WHERE plan_id='plan'")
    assert row is not None and row["tp1_hit"] == 1 and row["oms_be_hit"] == 1
    gs = loads(str(row["grid_state_json"]))["legs"]
    assert gs[0]["filled"] is True
    assert gs[1]["filled"] is False and gs[1]["cancelled"] is True

    be_stop = 100.0 * (1.0 + (pol.fee_floor + 0.0012))
    entry_fee = pol.maker_fee_rate + pol.spread_cost_rate

    def _leg1_r(exit_px: float) -> float:
        a = allocs[0]
        return a.qty * ((exit_px - a.price) - a.price * entry_fee - exit_px * pol.taker_fee_rate)

    assert row["oms_result_r"] == pytest.approx(0.5 * _leg1_r(105.0) + 0.5 * _leg1_r(be_stop))


def test_signal_tracker_d2_13_mid_bar_native_5m_seam_marks_incomplete(db: DBWriter) -> None:
    """D2-13: 1h plan with older native bar and uncovered seam -> INCOMPLETE."""
    h1 = TF_MS["1h"]
    t0 = (1_700_000_000_000 // h1) * h1
    db.execute(
        "UPDATE trade_plans SET tf='1h', created_at_ms=?, expires_at_ms=?",
        (t0, t0 + 24 * h1),
    )
    # Older 1h bar makes first_native <= t0, NO 1h bar covers [t0, t0 + 1h), first_5m at t0 + 15m.
    write_candles(
        db,
        (
            Candle(
                "BTC",
                "1h",
                t0 - 2 * h1,
                t0 - h1 - 1,
                101.0,
                102.0,
                99.5,
                101.0,
                10,
                1000,
                500,
                1,
                True,
            ),
            Candle(
                "BTC",
                "5m",
                t0 + 3 * M,
                t0 + 4 * M - 1,
                100.0,
                101.0,
                99.5,
                100.0,
                1,
                100,
                50,
                1,
                True,
            ),
        ),
    )
    track_signals(db, POLICY, now_ms=t0 + 2 * h1, catch_up=True)
    row = db.fetchone("SELECT status, cancel_reason, filled_at_ms FROM signal_outcomes")
    assert row is not None
    assert row["status"] == "INCOMPLETE"
    assert row["cancel_reason"] == "MISSING_PREFIX_BARS"
    assert row["filled_at_ms"] is None


def test_signal_tracker_grid_be_stops_filling_and_tp1_below_be_keeps_leg2(db: DBWriter) -> None:
    """Boost P1: tp1 <= be_stop must NOT cancel leg2; after oms_be_hit==1 leg2 must NOT fill."""
    from pt_platform.core.json_codec import dumps_str, loads

    # Case A: tp1=100.1 <= be_stop (100.3) -> leg2 stays live (cancelled=False).
    legs = [{"leg": 1, "price": 100.0, "weight": 0.3}, {"leg": 2, "price": 98.0, "weight": 0.7}]
    pol = StrategyPolicy(enable_multi_order_grid=True, cancel_unfilled_grid_on_be=True)
    db.execute(
        """UPDATE trade_plans SET tf='4h', entry_price=100.0, sl_price=95.0, tp_price=112.0,
           created_at_ms=?, meta_json=?""",
        (M - 1, dumps_str({"tp1_price": 100.1, "grid_legs": legs})),
    )
    write_candles(db, (bar(1, 99.5, 100.5, 100.2),))
    track_signals(db, pol, now_ms=2 * M, catch_up=True)
    r1 = db.fetchone("SELECT tp1_hit, grid_state_json FROM signal_outcomes WHERE plan_id='plan'")
    assert r1 is not None and r1["tp1_hit"] == 1
    gs1 = loads(str(r1["grid_state_json"]))["legs"]
    assert gs1[1]["cancelled"] is False and gs1[0]["tp1_halved"] is True

    # Case B: after oms_be_hit==1 while ACTIVE, a later dip through leg2 MUST NOT fill leg2.
    db.execute(
        """UPDATE signal_outcomes SET oms_be_hit=1, oms_result_r=0.2,
           grid_state_json=? WHERE plan_id='plan'""",
        (
            dumps_str(
                [
                    {"price": 100.0, "qty": 0.1, "risk": 0.5, "filled": True, "cancelled": False},
                    {"price": 98.0, "qty": 0.1, "risk": 0.5, "filled": False, "cancelled": False},
                ]
            ),
        ),
    )
    write_candles(db, (bar(2, 97.5, 101.0, 99.0),))
    track_signals(db, pol, now_ms=3 * M)
    r2 = db.fetchone(
        "SELECT oms_be_hit, grid_state_json FROM signal_outcomes WHERE plan_id='plan'"
    )
    assert r2 is not None and r2["oms_be_hit"] == 1
    gs2 = loads(str(r2["grid_state_json"]))["legs"]
    assert gs2[1]["filled"] is False

    # Case C: corrupt grid_legs metadata must not crash tracker.
    from pt_platform.collector.signal_tracker import _load_or_init_grid

    assert _load_or_init_grid(
        {"direction": "LONG", "sl_price": 95.0, "meta_json": '{"grid_legs":[{"bad":1},{"bad":2}]}'},
        pol,
    ) == ([], None)

    # Case D: pre-upgrade ACTIVE outcome with NULL grid_state_json stays single-entry.
    assert _load_or_init_grid(
        {
            "direction": "LONG",
            "sl_price": 95.0,
            "grid_state_json": None,
            "meta_json": dumps_str({"grid_legs": legs}),
        },
        pol,
        filling=False,
    ) == ([], None)


def test_signal_tracker_grid_no_retroactive_tp1_credit_on_later_leg_fill(db: DBWriter) -> None:
    """Codex P2: leg2 filled AFTER tp1<=be_stop must NOT receive retroactive 0.5*TP1 credit."""
    from pt_platform.core.json_codec import dumps_str
    from pt_platform.strategies.common import compute_grid_allocations

    legs = [{"leg": 1, "price": 100.0, "weight": 0.3}, {"leg": 2, "price": 99.8, "weight": 0.7}]
    pol = StrategyPolicy(enable_multi_order_grid=True, cancel_unfilled_grid_on_be=True)
    db.execute(
        """UPDATE trade_plans SET tf='4h', entry_price=100.0, sl_price=95.0, tp_price=112.0,
           created_at_ms=?, meta_json=?""",
        (M - 1, dumps_str({"tp1_price": 100.1, "grid_legs": legs})),
    )
    allocs = compute_grid_allocations(
        legs=legs,
        sl_price=95.0,
        direction="LONG",
        total_risk_usdt=1.0,
        round_trip_cost_rate=pol.round_trip_cost_rate,
        stop_slippage_rate=0.0,
        weighting_mode=pol.grid_weighting_mode,
    )
    # Bar 1 fills leg1 & hits tp1=100.1 (<= be_stop=100.3, so leg2 stays live).
    # Bar 2 fills leg2 (99.8) without triggering BE (entry_avg=99.86 -> be_stop=100.16 > 100.1).
    write_candles(db, (bar(1, 99.9, 100.5, 100.2), bar(2, 99.7, 102.5, 102.0)))
    track_signals(db, pol, now_ms=3 * M, catch_up=True)
    row = db.fetchone("SELECT oms_result_r, tp1_hit FROM signal_outcomes WHERE plan_id='plan'")
    assert row is not None and row["tp1_hit"] == 1
    entry_fee = pol.maker_fee_rate + pol.spread_cost_rate

    def _leg_r(i: int, exit_px: float) -> float:
        a = allocs[i]
        return a.qty * ((exit_px - a.price) - a.price * entry_fee - exit_px * pol.taker_fee_rate)

    expected = 0.5 * _leg_r(0, 100.1) + 0.5 * _leg_r(0, 102.0) + _leg_r(1, 102.0)
    retroactive = 0.5 * (_leg_r(0, 100.1) + _leg_r(1, 100.1)) + 0.5 * (
        _leg_r(0, 102.0) + _leg_r(1, 102.0)
    )
    assert row["oms_result_r"] == pytest.approx(expected, rel=1e-6)
    assert row["oms_result_r"] != pytest.approx(retroactive, rel=1e-3)
