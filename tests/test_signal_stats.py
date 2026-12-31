from pathlib import Path

import pytest

from pt_platform.collector.backfill import cached_bingx_catalog
from pt_platform.config import DatabasePaths, PlatformConfig
from pt_platform.delivery.decision_trace import build_decision_trace
from pt_platform.delivery.runtime import DeliveryRuntime
from pt_platform.delivery.signal_stats import load_signal_stats
from pt_platform.delivery.web_api import _compute_indicators_sync
from pt_platform.storage.db import DBWriter, ReadOnlyPool
from tests.test_delivery_api import _seed_market_db


@pytest.mark.parametrize("floating", [None, 10.0])
def test_summary_excludes_floating_returns_and_filters_before_limit(
    tmp_path: Path, floating: float | None,
) -> None:
    path = tmp_path / "market.db"
    _seed_market_db(path)
    with DBWriter(path) as writer, writer.transaction() as conn:
        for i, (status, result) in enumerate(
            [
                ("PENDING", None),
                ("EXPIRED_NO_FILL", None),
                ("HIT_TP", 3),
                ("HIT_SL", -1),
                ("EXPIRED_OPEN", -0.5),
                ("ACTIVE", floating),
            ]
        ):
            tf = "1h" if i < 5 else "4h"
            conn.execute(
                """INSERT INTO trade_plans VALUES
                (?, 'BTC', ?, 'profile_strategy', 12, 'LONG', 'LIMIT', 100, 99, 103,
                ?, 12, 1, '', '{}')""",
                (str(i), tf, i),
            )
            conn.execute(
                """INSERT INTO signal_outcomes (
                plan_id,symbol,tf,direction,strategy,structure_type,tradable_on_bingx,
                entry_price,sl_price,tp_price,created_at_ms,expires_at_ms,status,tp1_hit,
                same_bar_conflict,result_r,mfe_r,mae_r,updated_at_ms)
                VALUES (?, 'BTC', ?, 'LONG', 'profile_strategy', 'BASE', ?,
                100,99,103,?,12,?,?,?,?,2,1,12)""",
                (str(i), tf, i % 2, i, status, i == 2, i == 3, result),
            )
        conn.execute(
            "UPDATE signal_outcomes SET mfe_r=?,mae_r=? WHERE status='ACTIVE'",
            (floating, floating),
        )
    with ReadOnlyPool(path) as pool:
        page = load_signal_stats(pool, since_ms=0, tf="all", bingx_only=False, limit=1)
        s = page.summary
        assert (s.total_signals, s.filled_count, s.closed_count, s.active_count) == (6, 4, 3, 1)
        assert (s.total_net_r, s.avg_net_r, s.profit_factor_r) == (1.5, 0.5, 2)
        assert (s.winrate_pct, s.tp1_rate_pct, s.same_bar_conflict_count) == (50, 25, 1)
        assert (s.avg_mfe_r, s.avg_mae_r) == (2, 1)
        assert [g.filled for g in page.by_tf] == [3, 1]
        assert page.by_direction[0].closed == page.by_structure[0].closed == 3
        assert len(page.items) == 1 and page.items[0].result_r == (floating or 0)
        subset = load_signal_stats(pool, since_ms=2, tf="1h", bingx_only=True, limit=10)
        assert subset.summary.total_signals == 1 and subset.items[0].status == "HIT_SL"
        assert page.by_stop[0].filled == page.by_liquidity[0].filled == 4
        assert page.top_winners[0].total_net_r == 1.5 and not page.top_losers


def test_cached_catalog_and_closed_range(tmp_path: Path) -> None:
    dbs = DatabasePaths(tmp_path / "market.db", tmp_path / "execution.db", tmp_path / "delivery.db")
    _seed_market_db(dbs.market_db)
    with DBWriter(dbs.market_db) as writer:
        writer.execute("UPDATE instruments SET tradable_on_bingx_live=1, bingx_checked_ms=123")
        assert cached_bingx_catalog(writer)["BTC/USDT:USDT"] == (True, 123)
        writer.execute("""INSERT INTO decision_traces
            (trace_id,symbol,tf,bar_open_ts,bar_close_ts,evaluated_at_ms,verdict,reasons_json)
            SELECT 'trace',symbol,tf,open_ts,close_ts,close_ts,'WATCH',
            '[{"strategy":"profile_strategy","code":"RANGE_MIDDLE","observed":{
            "range_top":101,"range_bottom":98,"range_start_ts":900000}}]'
            FROM candles ORDER BY open_ts DESC LIMIT 1""")
    rt = DeliveryRuntime(PlatformConfig(base_dir=tmp_path, dbs=dbs))
    try:
        trace = build_decision_trace(rt, symbol="BTC/USDT:USDT", tf="1h")
        assert (trace.range_top, trace.range_bottom, trace.range_start_ts) == (101, 98, 900000)
        ind = _compute_indicators_sync(rt, "BTC/USDT:USDT", "1h", 500, "liquidity")
        assert (ind.range_top, ind.range_bottom, ind.range_start_ts) == (101, 98, 900000)
    finally:
        rt.close()


def test_spot_trace_prioritizes_reversal_from_closed_bars(tmp_path: Path) -> None:
    dbs = DatabasePaths(tmp_path / "market.db", tmp_path / "execution.db", tmp_path / "delivery.db")
    _seed_market_db(dbs.market_db)
    with DBWriter(dbs.market_db) as writer, writer.transaction() as conn:
        conn.execute("""INSERT INTO spot_instruments VALUES
            ('BTC/USDT','BTCUSDT','BTC','USDT','BTC/USDT:USDT',1,1)""")
        conn.execute("""INSERT INTO spot_candles_1d
            SELECT 'BTC/USDT', open_ts*24, open_ts*24+86399999,
                   open, high, low, close, volume, quote_volume, taker_buy_quote_volume, 100
            FROM candles""")
    rt = DeliveryRuntime(PlatformConfig(base_dir=tmp_path, dbs=dbs))
    try:
        trace = build_decision_trace(rt, symbol="BTC/USDT:USDT", market="spot", tf="1d")
        fact = trace.facts[0]
        assert fact.module == "PT Зоны разворота" and "Macro Floor" in fact.label
        assert "Просадка от хая" in fact.detail and "Капитуляция" in fact.detail
        assert "FLOOR" in fact.detail or "RECLAIM" in fact.detail
    finally:
        rt.close()


def test_historical_parent_poc_uses_catalog_precision() -> None:
    from pt_platform.delivery.decision_trace import _parse_reasons

    raw = '[{"detail":"внешняя структура 1h POC 0.07186304688"}]'
    assert _parse_reasons(raw, 5)[0]["detail"] == "внешняя структура 1h POC 0.07186"


def test_signal_stats_stop_order_and_diagnostic_slices(tmp_path: Path) -> None:
    path = tmp_path / "market.db"
    _seed_market_db(path)
    with DBWriter(path) as writer, writer.transaction() as conn:
        rows = [
            # (id, tf, structure, bx, sl, status, result, meta_json)
            ("s1", "15m", "PURE_BASE", 1, 99.5, "HIT_TP", 2.0,
             '{"target_source":"SAME_TF_POC","bb_squeeze":true,"htf_1d_bb_squeeze":false}'),
            ("s2", "1h", "TRAP", 0, 98.5, "HIT_SL", -1.0,
             '{"target_source":"HTF_POC","bb_squeeze":false,"htf_1d_bb_squeeze":true}'),
            ("s3", "4h", "PP", 1, 97.0, "HIT_TP", 3.0,
             '{"tp_source":"PP","bb_squeeze":null,"htf_1d_bb_squeeze":null}'),
            ("s4", "1d", "RANGE", 0, 94.0, "HIT_SL", -1.0,
             '{"target_source":"HEATMAP"}'),
            ("s5", "5m", "BASE_IN_BASE", 1, 99.5, "PENDING", None,
             '{"target_source":"PP","bb_squeeze":true}'),
        ]
        for pid, tf, structure, bx, sl, status, result, meta in rows:
            conn.execute(
                """INSERT INTO trade_plans VALUES
                (?, 'BTC', ?, 'profile_strategy', 12, 'LONG', 'LIMIT', 100, ?, 105,
                1, 12, 1, '', ?)""",
                (pid, tf, sl, meta),
            )
            conn.execute(
                """INSERT INTO signal_outcomes (
                plan_id,symbol,tf,direction,strategy,structure_type,tradable_on_bingx,
                entry_price,sl_price,tp_price,created_at_ms,expires_at_ms,status,tp1_hit,
                same_bar_conflict,result_r,mfe_r,mae_r,updated_at_ms)
                VALUES (?, 'BTC', ?, 'LONG', 'profile_strategy', ?, ?,
                100,?,105,1,12,?,0,0,?,1,1,12)""",
                (pid, tf, structure, bx, sl, status, result),
            )

    with ReadOnlyPool(path) as pool:
        page = load_signal_stats(pool, since_ms=0, tf="all", bingx_only=False, limit=50)
        assert [g.key for g in page.by_stop] == ["<1%", "1\u20132%", "2\u20134%", ">4%"]
        assert [g.key for g in page.by_tf] == ["5m", "15m", "1h", "4h", "1d"]
        assert [g.key for g in page.by_tf_structure] == [
            "15m|PURE_BASE",
            "1h|TRAP",
            "4h|PP",
            "1d|RANGE",
        ]
        assert all(g.filled > 0 for g in page.by_tf_structure)
        assert [g.key for g in page.by_target_source] == [
            "SAME_TF_POC",
            "HTF_POC",
            "PP",
            "UNKNOWN",
        ]
        assert [g.key for g in page.by_exchange] == ["BINGX", "BINANCE_ONLY"]
        assert [g.key for g in page.by_bb_squeeze] == ["SQUEEZE", "NO_SQUEEZE", "UNKNOWN"]
        assert [g.key for g in page.by_htf_1d_bb_squeeze] == ["SQUEEZE", "NO_SQUEEZE", "UNKNOWN"]


def test_signal_stats_exposes_oms_tp1_be_parity_metrics(tmp_path: Path) -> None:
    path = tmp_path / "market.db"
    _seed_market_db(path)
    with DBWriter(path) as writer, writer.transaction() as conn:
        for pid, status, res_r, oms_r, be_hit in [
            ("o1", "HIT_SL", -1.0, 0.8, 1),
            ("o2", "HIT_TP", 3.0, 2.2, 0),
            ("o3", "ACTIVE", 0.5, 0.5, 0),
        ]:
            conn.execute(
                """INSERT INTO trade_plans VALUES
                (?, 'BTC', '1h', 'profile_strategy', 12, 'LONG', 'LIMIT', 100, 98, 106,
                1, 12, 1, '', '{}')""",
                (pid,),
            )
            conn.execute(
                """INSERT INTO signal_outcomes (
                plan_id,symbol,tf,direction,strategy,structure_type,tradable_on_bingx,
                entry_price,sl_price,tp1_price,tp_price,created_at_ms,expires_at_ms,status,
                tp1_hit,same_bar_conflict,result_r,oms_result_r,oms_be_hit,mfe_r,mae_r,updated_at_ms)
                VALUES (?, 'BTC', '1h', 'LONG', 'profile_strategy', 'BASE', 1,
                100,98,103,106,1,12,?,1,0,?,?,?,2,0.5,12)""",
                (pid, status, res_r, oms_r, be_hit),
            )
    with ReadOnlyPool(path) as pool:
        page = load_signal_stats(pool, since_ms=0, tf="all", bingx_only=False, limit=10)
        assert page.summary.total_net_r == pytest.approx(2.0)
        assert page.summary.oms_total_net_r == pytest.approx(3.0)
        assert page.summary.oms_avg_net_r == pytest.approx(1.5)
        assert page.summary.oms_be_saved_count == 1
        assert page.items[0].oms_result_r is not None


def test_signal_stats_handles_incomplete_status_without_crashing(tmp_path: Path) -> None:
    path = tmp_path / "market.db"
    _seed_market_db(path)
    with DBWriter(path) as writer, writer.transaction() as conn:
        conn.execute(
            """INSERT INTO trade_plans VALUES
            ('inc1', 'BTC', '1h', 'profile_strategy', 12, 'LONG', 'LIMIT', 100, 98, 106,
            1, 12, 1, '', '{}')"""
        )
        conn.execute(
            """INSERT INTO signal_outcomes (
            plan_id,symbol,tf,direction,strategy,structure_type,tradable_on_bingx,
            entry_price,sl_price,tp_price,created_at_ms,expires_at_ms,status,
            cancel_reason,updated_at_ms)
            VALUES ('inc1', 'BTC', '1h', 'LONG', 'profile_strategy', 'BASE', 1,
            100,98,106,1,12,'INCOMPLETE','MISSING_PREFIX_BARS',12)"""
        )
    with ReadOnlyPool(path) as pool:
        page = load_signal_stats(pool, since_ms=0, tf="all", bingx_only=False, limit=10)
        assert page.summary.total_signals >= 1
        assert page.summary.incomplete_count == 1
        assert page.summary.expired_no_fill_count == 0


def test_f26_oms_metrics_exclude_null_oms_result_r(tmp_path: Path) -> None:
    """F26: oms_total_net_r/avg/pf must NOT fall back via COALESCE(oms_result_r, result_r)."""
    path = tmp_path / "market.db"
    _seed_market_db(path)
    with DBWriter(path) as writer, writer.transaction() as conn:
        for pid, res_r, oms_r in [("c1", 2.0, 1.5), ("c2", -1.0, None)]:
            conn.execute(
                """INSERT INTO trade_plans VALUES
                (?, 'BTC', '1h', 'profile_strategy', 12, 'LONG', 'LIMIT', 100, 98, 106,
                1, 12, 1, '', '{}')""",
                (pid,),
            )
            conn.execute(
                """INSERT INTO signal_outcomes (
                plan_id,symbol,tf,direction,strategy,structure_type,tradable_on_bingx,
                entry_price,sl_price,tp_price,created_at_ms,expires_at_ms,status,
                tp1_hit,same_bar_conflict,result_r,oms_result_r,oms_be_hit,updated_at_ms)
                VALUES (?, 'BTC', '1h', 'LONG', 'profile_strategy', 'BASE', 1,
                100,98,106,1,12,'HIT_TP',0,0,?,?,0,12)""",
                (pid, res_r, oms_r),
            )
    with ReadOnlyPool(path) as pool:
        s = load_signal_stats(pool, since_ms=0, tf="all", bingx_only=False, limit=10).summary
        assert s.closed_count == 2
        assert s.oms_covered_count == 1
        assert s.oms_total_net_r == pytest.approx(1.5)
        assert s.oms_avg_net_r == pytest.approx(1.5)
        assert s.total_net_r == pytest.approx(1.0)
        assert s.oms_paired_static_net_r == pytest.approx(2.0)
        assert s.oms_paired_static_profit_factor_r is None
