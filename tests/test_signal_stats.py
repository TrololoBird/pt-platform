from pathlib import Path

from pt_platform.collector.backfill import cached_bingx_catalog
from pt_platform.config import DatabasePaths, PlatformConfig
from pt_platform.delivery.decision_trace import build_decision_trace
from pt_platform.delivery.runtime import DeliveryRuntime
from pt_platform.delivery.signal_stats import load_signal_stats
from pt_platform.delivery.web_api import _compute_indicators_sync
from pt_platform.storage.db import DBWriter, ReadOnlyPool
from tests.test_delivery_api import _seed_market_db


def test_summary_excludes_floating_returns_and_filters_before_limit(tmp_path: Path) -> None:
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
                ("ACTIVE", 10),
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
                plan_id,symbol,tf,direction,strategy,structure_type,tradable_on_bingx_vst,
                entry_price,sl_price,tp_price,created_at_ms,expires_at_ms,status,tp1_hit,
                same_bar_conflict,result_r,mfe_r,mae_r,updated_at_ms)
                VALUES (?, 'BTC', ?, 'LONG', 'profile_strategy', 'BASE', ?,
                100,99,103,?,12,?,?,?,?,2,1,12)""",
                (str(i), tf, i % 2, i, status, i == 2, i == 3, result),
            )
    with ReadOnlyPool(path) as pool:
        page = load_signal_stats(pool, since_ms=0, tf="all", vst_only=False, limit=1)
        s = page.summary
        assert (s.total_signals, s.filled_count, s.closed_count, s.active_count) == (6, 4, 3, 1)
        assert (s.total_net_r, s.avg_net_r, s.profit_factor_r) == (1.5, 0.5, 2)
        assert (s.winrate_pct, s.tp1_rate_pct, s.same_bar_conflict_count) == (50, 25, 1)
        assert (s.avg_mfe_r, s.avg_mae_r) == (2, 1)
        assert [g.filled for g in page.by_tf] == [3, 1]
        assert [(g.key, g.profit_factor_r) for g in page.by_entry_mode] == [("AUTO_LIMIT", 2)]
        assert page.by_direction[0].closed == page.by_structure[0].closed == 3
        assert len(page.items) == 1 and page.items[0].result_r == 10
        subset = load_signal_stats(pool, since_ms=2, tf="1h", vst_only=True, limit=10)
        assert subset.summary.total_signals == 1 and subset.items[0].status == "HIT_SL"
        legacy = load_signal_stats(
            pool, since_ms=0, tf="all", vst_only=False, limit=1, cohort="legacy"
        )
        assert legacy.by_stop[0].filled == legacy.by_liquidity[0].filled == 4
        assert legacy.top_winners[0].total_net_r == 1.5 and not legacy.top_losers
        new = load_signal_stats(
            pool, since_ms=0, tf="all", vst_only=False, limit=1, cohort="profile_2026"
        )
        assert new.summary.total_signals == 0 and not new.items


def test_cached_catalog_and_closed_range(tmp_path: Path) -> None:
    dbs = DatabasePaths(tmp_path / "market.db", tmp_path / "execution.db", tmp_path / "delivery.db")
    _seed_market_db(dbs.market_db)
    with DBWriter(dbs.market_db) as writer:
        writer.execute("UPDATE instruments SET tradable_on_bingx_vst=1, bingx_checked_ms=123")
        assert cached_bingx_catalog(writer)["BTC/USDT:USDT"] == (False, True, 123)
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
