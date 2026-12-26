"""End-to-end FastAPI/Uvicorn endpoint tests for pt-delivery using aiohttp."""

from __future__ import annotations

import asyncio
import socket
import time
from pathlib import Path

import aiohttp
import pytest
import uvicorn

from pt_platform.config import DatabasePaths, PlatformConfig
from pt_platform.core.types import TF_MS
from pt_platform.delivery.runtime import DeliveryRuntime
from pt_platform.delivery.web_api import create_app
from pt_platform.storage.db import DBWriter, ReadOnlyPool
from pt_platform.storage.schemas import MARKET_SCHEMA_SQL
from tests.test_indicators_stage2_3 import _make_synthetic_ohlcv


def _seed_market_db(db_path: Path) -> None:
    ohlcv = _make_synthetic_ohlcv(120, seed=55)
    with DBWriter(db_path) as writer:
        writer.init_schema(MARKET_SCHEMA_SQL)
        with writer.transaction() as conn:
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
                    2,
                    3,
                    2_500_000_000.0,
                    1,
                    1,
                    1_700_000_000_000,
                ),
            )
            now_ms = int(time.time() * 1000)
            conn.execute(
                """
                INSERT INTO latest_quotes (
                    symbol, last_price, price_change_pct_24h, volume_24h_usdt, ts_ticker_ms,
                    mark_price, index_price, funding_rate, next_funding_ts, ts_mark_ms
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                """,
                (
                    "BTC/USDT:USDT",
                    float(ohlcv.close[-1]),
                    1.25,
                    2_500_000_000.0,
                    now_ms,
                    float(ohlcv.close[-1]),
                    float(ohlcv.close[-1]),
                    0.0001,
                    now_ms + 3_600_000,
                    now_ms,
                ),
            )
            tf_ms = TF_MS["1h"]
            rows = [
                (
                    "BTC/USDT:USDT",
                    "1h",
                    int(ohlcv.open_ts[i]),
                    int(ohlcv.open_ts[i]) + tf_ms - 1,
                    float(ohlcv.open[i]),
                    float(ohlcv.high[i]),
                    float(ohlcv.low[i]),
                    float(ohlcv.close[i]),
                    float(ohlcv.volume[i]),
                    float(ohlcv.quote_volume[i]),
                    float(ohlcv.taker_buy_quote_volume[i]),
                    100,
                )
                for i in range(len(ohlcv))
            ]
            for query in (
                "INSERT INTO scanner_divergences VALUES (?, ?, ?, ?, ?)",
                "INSERT INTO scanner_peak_dump VALUES (?, ?, ?, ?, ?)",
            ):
                conn.execute(
                    query,
                    ("BTC/USDT:USDT", "1h", rows[-1][2], rows[-1][3], "[]"),
                )
            conn.executemany(
                """
                INSERT INTO candles (
                    symbol, tf, open_ts, close_ts, open, high, low, close,
                    volume, quote_volume, taker_buy_quote_volume, trades_count
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                """,
                rows,
            )


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def test_indicator_cache_evicts_only_least_recently_used(tmp_path: Path) -> None:
    dbs = DatabasePaths(tmp_path / "market.db", tmp_path / "execution.db", tmp_path / "delivery.db")
    _seed_market_db(dbs.market_db)
    rt = DeliveryRuntime(PlatformConfig(base_dir=tmp_path, dbs=dbs))
    try:
        first, second, *_ = [
            rt.get_or_compute_indicators("BTC/USDT:USDT", "1h", limit=n) for n in range(56, 120)
        ]
        assert rt.get_or_compute_indicators("BTC/USDT:USDT", "1h", limit=56) is first
        rt.get_or_compute_indicators("BTC/USDT:USDT", "1h", limit=120)
        assert rt.get_or_compute_indicators("BTC/USDT:USDT", "1h", limit=56) is first
        assert rt.get_or_compute_indicators("BTC/USDT:USDT", "1h", limit=57) is not second
    finally:
        rt.close()


def test_indicator_cache_invalidates_on_older_candle_heal_p1_d1(tmp_path: Path) -> None:
    dbs = DatabasePaths(tmp_path / "market.db", tmp_path / "execution.db", tmp_path / "delivery.db")
    _seed_market_db(dbs.market_db)
    cfg = PlatformConfig(base_dir=tmp_path, dbs=dbs)
    rt = DeliveryRuntime(cfg)
    try:
        b1 = rt.get_or_compute_indicators("BTC/USDT:USDT", "1h", limit=120)
        b2 = rt.get_or_compute_indicators("BTC/USDT:USDT", "1h", limit=120)
        assert b1 is b2
        # Mutate an OLD candle (index 5) without changing bar_close_ts or len
        with DBWriter(dbs.market_db) as writer:
            old_ts = int(b1.ohlcv.open_ts[5])
            writer.execute(
                "UPDATE candles SET close = close * 1.10, high = high * 1.10 "
                "WHERE symbol='BTC/USDT:USDT' AND tf='1h' AND open_ts=?",
                (old_ts,),
            )
        b3 = rt.get_or_compute_indicators("BTC/USDT:USDT", "1h", limit=120)
        assert b3 is not b1
    finally:
        rt.close()


def test_delivery_api_read_only_and_endpoints(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def offline(*args: object) -> None:
        raise TimeoutError

    monkeypatch.setattr(DeliveryRuntime, "_request_kline", offline)
    dbs = DatabasePaths(
        market_db=tmp_path / "market.db",
        execution_db=tmp_path / "execution.db",
        delivery_db=tmp_path / "delivery.db",
    )
    _seed_market_db(dbs.market_db)

    with ReadOnlyPool(dbs.market_db, pool_size=1) as ro_check:
        dv_before = ro_check.data_version()

    cfg = PlatformConfig(base_dir=tmp_path, dbs=dbs)
    app = create_app(cfg)
    port = _free_port()
    base_url = f"http://127.0.0.1:{port}"

    async def _exercise() -> None:
        uv_cfg = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error")
        server = uvicorn.Server(uv_cfg)
        task = asyncio.create_task(server.serve())
        while not server.started:
            if task.done():
                await task
                pytest.fail("Server stopped before startup")
            await asyncio.sleep(0.02)
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(f"{base_url}/") as r:
                    assert r.status == 200
                    body = await r.text()
                    assert "lightweight-charts.standalone.production.js" in body
                    assert 'data-theme="dark"' in body
                    assert "decision-bar" in body
                    assert "right-sidebar" in body

                async with session.get(
                    f"{base_url}/static/vendor/lightweight-charts.standalone.production.js"
                ) as r:
                    assert r.status == 200

                async with session.get(f"{base_url}/api/health") as r:
                    assert r.status == 200
                    h = await r.json()
                    assert h["status"] == "ok"
                    assert h["api_build"] == "canonical"
                    assert h["build_info"]["git_sha"]
                    assert isinstance(h["build_info"]["git_dirty"], bool)
                    assert h["build_info"]["started_at_ms"] > 0
                    assert h["market_symbols"] == 1
                    assert h["market_candles"] == 120
                    assert h["db_modes"] == {
                        "market": "ro",
                        "execution": "absent",
                        "delivery": "rw",
                    }

                assert h["collector"]["build_info"]["started_at_ms"] == 0
                from pt_platform.storage.db import DBWriter
                from pt_platform.storage.market_store import write_collector_health
                from pt_platform.storage.schemas import MARKET_SCHEMA_SQL, migrate_market_schema

                cw = DBWriter(dbs.market_db)
                try:
                    cw.init_schema(MARKET_SCHEMA_SQL, migrate_fn=migrate_market_schema)
                    write_collector_health(
                        cw,
                        {
                            "symbols_total": 1,
                            "symbols_bingx": 1,
                            "ws_shards_connected": 1,
                            "ws_shards_total": 1,
                            "ws_reconnects": 0,
                            "candles_written": 1,
                            "force_orders_written": 0,
                            "force_orders_dropped": 0,
                            "oi_points_written": 0,
                            "oi_errors": 0,
                            "cpu_pct": 1.0,
                            "loop_lag_p95_ms": 0.5,
                            "loop_lag_max_ms": 1.0,
                            "gc_pause_max_ms": 0.2,
                            "last_exchange_event_ms": 1,
                            "backfill_complete": True,
                            "degraded": False,
                            "degraded_reasons": [],
                            "wal_busy": 0,
                            "wal_log": 0,
                            "wal_checkpointed": 0,
                            "runtime_errors": {},
                            "channel_ages_ms": {},
                            "orderbook_status": {},
                            "spot_1d_ready": True,
                            "spot_symbols_total": 1,
                            "tf_last_close_ms": {},
                            "build_info": {
                                "git_sha": "abc123456789",
                                "git_dirty": False,
                                "started_at_ms": 1700000000000,
                            },
                        },
                        updated_at_ms=1700000001000,
                    )
                finally:
                    cw.close()
                async with session.get(f"{base_url}/api/health") as r2:
                    assert r2.status == 200
                    h2 = await r2.json()
                    assert h2["collector"]["build_info"] == {
                        "git_sha": "abc123456789",
                        "git_dirty": False,
                        "started_at_ms": 1700000000000,
                    }
                    assert set(h2["wal_bytes"]) == {"market", "execution", "delivery"}
                    assert all(
                        isinstance(h2["wal_bytes"][k], int) and h2["wal_bytes"][k] >= 0
                        for k in ("market", "execution", "delivery")
                    )

                async with session.get(f"{base_url}/api/instruments?q=BTC&bingx_only=true") as r:
                    assert r.status == 200
                    assert len(await r.json()) == 1

                async with session.get(
                    f"{base_url}/api/candles?symbol=BTC/USDT:USDT&tf=1h&limit=120"
                ) as r:
                    assert r.status == 200
                    c_resp = await r.json()
                    assert len(c_resp["bars"]) == 120
                    assert c_resp["server_now_ms"] >= c_resp["forming_bar"]["open_ts_ms"]
                    assert c_resp["forming_bar"]["open_ts_ms"] > c_resp["bar_close_ts"]
                    assert c_resp["market"] == "futures"
                    assert c_resp["bar_close_ts"] > c_resp["bar_open_ts"]

                # Spot 1D must NOT fall back to Futures candles -> 404 when no spot_candles_1d
                async with session.get(
                    f"{base_url}/api/candles?symbol=BTC/USDT:USDT&market=spot&tf=1d"
                ) as r:
                    assert r.status == 404

                async with session.get(
                    f"{base_url}/api/indicators?symbol=BTC/USDT:USDT&tf=1h&limit=120"
                    "&layers=liquidity,heatmap,divergences,neon,disbalance,peak_dump,reversal"
                ) as r:
                    assert r.status == 200
                    ind = await r.json()
                    assert ind["market"] == "futures"
                    assert "forming_bar" not in ind
                    assert ind["bar_close_ts"] == c_resp["bar_close_ts"]
                    assert ind["bar_open_ts"] == c_resp["bars"][-1]["time"] * 1000
                    assert "liquidity_zones" in ind
                    assert "heatmap_bands" in ind
                    assert "divergences" in ind
                    assert ind["neon_channel"] is not None
                    assert ind["disbalance"] is not None
                    assert ind["peak_dump"] is not None
                    assert ind["reversal"] is None

                # Without a collector trace/plan, delivery must NEVER invent PLAN_FORMED
                async with session.get(
                    f"{base_url}/api/decision-trace?symbol=BTC/USDT:USDT&tf=1h"
                ) as r:
                    assert r.status == 200
                    dt = await r.json()
                    assert dt["symbol"] == "BTC/USDT:USDT"
                    assert dt["tf"] == "1h"
                    assert "forming_bar" not in dt
                    assert dt["bar_close_time"] == c_resp["bar_close_ts"] // 1000
                    assert dt["verdict"] == "NO_DATA"
                    assert dt["plan_id"] is None
                    assert dt["active_plan"] is None
                    assert [s["strategy"] for s in dt["strategies"]] == ["profile_strategy"]
                    assert dt["market_context"]["volume_24h_usdt"] == 2_500_000_000.0

                async with session.get(f"{base_url}/api/divergences?tf=1h&limit=20") as r:
                    assert r.status == 200
                    div_sc = await r.json()
                    assert div_sc["scanned_symbols"] == 1
                    assert div_sc["total_symbols"] == 1
                    assert div_sc["computed_at_ms"] > 0

                async with session.get(f"{base_url}/api/scanners/peak-dump?tf=1h&limit=20") as r:
                    assert r.status == 200
                    pd_sc = await r.json()
                    assert pd_sc["scanned_symbols"] == 1
                    assert pd_sc["total_symbols"] == 1
                    assert pd_sc["items"] == []
                async with session.get(f"{base_url}/api/scanners/peak-dump?grade=BAD") as r:
                    assert r.status == 422

                async with session.get(f"{base_url}/api/scanners/reversal?limit=20") as r:
                    assert r.status == 200
                    rev_sc = await r.json()
                    assert rev_sc["market"] == "spot"
                    assert "items" in rev_sc

                async with session.get(f"{base_url}/api/signals") as r:
                    assert r.status == 200 and await r.json() == {"total":0,"items":[]}

                async with session.get(f"{base_url}/api/signal-stats?period=all") as r:
                    assert r.status == 200
                    stats = await r.json()
                    assert stats["summary"]["total_signals"] == 0
                    assert stats["summary"]["cancelled_before_fill_count"] == 0
                    assert "cohort" not in stats and "by_entry_mode" not in stats
                    assert stats["by_stop"] == stats["by_liquidity"] == []
                    assert stats["summary"]["winrate_pct"] is None
                    assert stats["items"] == []
                for query in ("period=30d", "tf=5m", "limit=0"):
                    async with session.get(f"{base_url}/api/signal-stats?{query}") as r:
                        assert r.status == 422

                async with session.get(f"{base_url}/api/trades") as r:
                    assert r.status == 200
                    assert (await r.json())["execution_available"] is False

                async with session.post(
                    f"{base_url}/api/focus",
                    json={"symbol": "BTC/USDT:USDT", "tf": "1h"},
                ) as r:
                    assert r.status == 200
                    assert (await r.json())["symbol"] == "BTC/USDT:USDT"

                async with session.get(f"{base_url}/api/health") as r:
                    assert (await r.json())["ui_focus"]["symbol"] == "BTC/USDT:USDT"
                from pt_platform.storage.market_store import seed_signal_outcomes

                with DBWriter(dbs.market_db) as writer, writer.transaction() as conn:
                    for idx, status in enumerate(("PENDING", "HIT_SL", "CANCELLED_BEFORE_FILL"), 1):
                        conn.execute("""INSERT INTO trade_plans
                            SELECT ?,symbol,'15m','profile_strategy',
                            ?,'LONG','POST_ONLY',last_price-?,1,100000,?,0,1,'test','{}'
                            FROM latest_quotes""", (status, idx, 4 - idx, idx))
                        seed_signal_outcomes(conn, 10, status)
                        conn.execute(
                            "UPDATE signal_outcomes SET status=?, same_bar_conflict=? "
                            "WHERE plan_id=?",
                            (status, 1 if status == "HIT_SL" else 0, status),
                        )
                for flag in ("active_only", "nearest"):
                    async with session.get(f"{base_url}/api/signals?limit=1&{flag}=true") as r:
                        assert r.status == 200
                        assert (await r.json())["items"][0]["plan_id"] == "PENDING"
                async with session.get(f"{base_url}/api/signals?limit=10") as r:
                    assert r.status == 200
                    by_id = {it["plan_id"]: it for it in (await r.json())["items"]}
                    assert by_id["HIT_SL"]["same_bar_conflict"] is True
                    assert by_id["PENDING"]["same_bar_conflict"] is False
                async with session.get(
                    f"{base_url}/api/decision-trace?symbol=BTC/USDT:USDT&tf=15m&plan_id=HIT_SL"
                ) as r:
                    assert r.status == 200
                    assert (await r.json())["active_plan"]["same_bar_conflict"] is True
        finally:
            server.should_exit = True
            await task

    asyncio.run(_exercise())

    with ReadOnlyPool(dbs.market_db, pool_size=1) as ro_check_after:
        assert ro_check_after.data_version() == dv_before


def test_fetch_forming_bar_sanitizes_crlf_and_rejects_malformed_exchange_id(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    import logging

    from pt_platform.config import PlatformConfig
    from pt_platform.delivery.runtime import DeliveryRuntime, _sanitize_log_text
    from pt_platform.storage.schemas import migrate_market_schema

    assert "\r" not in _sanitize_log_text("BTC\r\nFAKE LOG\tLINE")
    assert "\n" not in _sanitize_log_text("BTC\r\nFAKE LOG\tLINE")

    dbs = DatabasePaths(
        market_db=tmp_path / "market.db",
        execution_db=tmp_path / "execution.db",
        delivery_db=tmp_path / "delivery.db",
    )
    with DBWriter(dbs.market_db) as writer:
        writer.init_schema(MARKET_SCHEMA_SQL, migrate_fn=migrate_market_schema)
    cfg = PlatformConfig(base_dir=tmp_path, dbs=dbs)
    rt = DeliveryRuntime(cfg)
    try:
        # 1. Malformed exchange_id containing CRLF is rejected and sanitized in warning log
        monkeypatch.setattr(
            rt,
            "_forming_source",
            lambda _s, _t, _m: {
                "exchange_id": "BTCUSDT\r\nFAKE_ADMIN_EVENT",
                "close_ts": 0,
                "close": 100.0,
                "last_price": None,
                "ts_ticker_ms": None,
            },
        )
        with caplog.at_level(logging.DEBUG, logger="pt_platform.delivery.runtime"):
            res = asyncio.run(rt.fetch_forming_bar("BTC/USDT:USDT", "1h", "futures"))
        assert res is None
        assert any("invalid exchange_id" in rec.getMessage() for rec in caplog.records)
        assert all(
            "\r" not in rec.getMessage() and "\n" not in rec.getMessage()
            for rec in caplog.records
        )

        # 2. Valid exchange_id with CRLF inside exception text is sanitized in debug log
        caplog.clear()
        monkeypatch.setattr(
            rt,
            "_forming_source",
            lambda _s, _t, _m: {
                "exchange_id": "BTCUSDT",
                "close_ts": 0,
                "close": 100.0,
                "last_price": None,
                "ts_ticker_ms": None,
            },
        )

        async def _boom(_ex_id: str, _tf: str, _mkt: str) -> list[object]:
            raise ValueError("bad upstream\r\nINJECTED_LINE")

        monkeypatch.setattr(rt, "_request_kline", _boom)
        with caplog.at_level(logging.DEBUG, logger="pt_platform.delivery.runtime"):
            res2 = asyncio.run(rt.fetch_forming_bar("BTC/USDT:USDT", "1h", "futures"))
        assert res2 is None
        assert any("Live kline unavailable" in rec.getMessage() for rec in caplog.records)
        assert all(
            "\r" not in rec.getMessage() and "\n" not in rec.getMessage()
            for rec in caplog.records
        )
    finally:
        rt.close()


def test_scanner_filters_before_limit_and_excludes_previous_bar(tmp_path: Path) -> None:
    dbs = DatabasePaths(tmp_path / "market.db", tmp_path / "execution.db", tmp_path / "delivery.db")
    with DBWriter(dbs.market_db) as writer:
        writer.init_schema(MARKET_SCHEMA_SQL)
        with writer.transaction() as conn:
            for sym, bx, ts in (("OLD", 1, 10), ("LIVE", 1, 20), ("OTHER", 0, 20)):
                conn.execute(
                    """INSERT INTO instruments
                       (symbol, exchange_id, base, quote, tick_size, step_size, min_qty,
                        min_notional, price_precision, amount_precision, tradable_on_bingx,
                        updated_at_ms) VALUES (?, ?, ?, 'USDT', 1, 1, 1, 1, 1, 1, ?, 1)""",
                    (sym, sym, sym, bx),
                )
                conn.execute(
                    """INSERT INTO scanner_peak_dump VALUES (?, '1h', ?, ?, json_array(
                       json_object('symbol', ?, 'side','DUMP','grade','SNIPER','time',3),
                       json_object('symbol', ?, 'side','PEAK','grade','GOLDEN','time',2),
                       json_object('symbol', ?, 'side','PEAK','grade','SNIPER','time',1)))""",
                    (sym, ts, ts + 9, sym, sym, sym),
                )
    rt = DeliveryRuntime(PlatformConfig(base_dir=tmp_path, dbs=dbs))
    try:
        page = rt.scanner_page("peak_dump", "1h", 1, bingx_only=True, side="PEAK", grade="SNIPER")
        assert (page["scanned_symbols"], page["total_symbols"], page["bar_open_ms"]) == (1, 2, 20)
        assert page["items"] == [{"symbol": "LIVE", "side": "PEAK", "grade": "SNIPER", "time": 1}]
        all_hits = rt.scanner_page("peak_dump", "1h", 10)
        assert len(all_hits["items"]) == 6
        assert {item["symbol"] for item in all_hits["items"]} == {"LIVE", "OTHER"}
    finally:
        rt.close()


def test_indicator_cache_invalidates_on_late_oi_or_force_orders_and_provisional_forming_bar(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from pt_platform.storage.schemas import migrate_market_schema

    dbs = DatabasePaths(tmp_path / "market.db", tmp_path / "execution.db", tmp_path / "delivery.db")
    _seed_market_db(dbs.market_db)
    with DBWriter(dbs.market_db) as writer:
        writer.init_schema(MARKET_SCHEMA_SQL, migrate_fn=migrate_market_schema)
        last_row = writer.fetchone(
            "SELECT open_ts, close_ts, close FROM candles WHERE symbol='BTC/USDT:USDT' AND tf='1h' "
            "ORDER BY open_ts DESC LIMIT 1"
        )
        assert last_row is not None
        last_open, last_close, last_px = (
            int(last_row["open_ts"]),
            int(last_row["close_ts"]),
            float(last_row["close"]),
        )
        with writer.transaction() as conn:
            conn.execute(
                "INSERT INTO market_context (symbol, ts_ms, open_interest, open_interest_usdt) "
                "VALUES (?, ?, ?, ?)",
                ("BTC/USDT:USDT", last_close - 60_000, 1000.0, 1000.0 * last_px),
            )

    rt = DeliveryRuntime(PlatformConfig(base_dir=tmp_path, dbs=dbs))
    try:
        b1 = rt.get_or_compute_indicators("BTC/USDT:USDT", "1h")
        assert b1.oi_available is True

        # Late OI point inside the same closed bar window must invalidate cached IndicatorBundle
        with DBWriter(dbs.market_db) as writer, writer.transaction() as conn:
            conn.execute(
                "INSERT INTO market_context (symbol, ts_ms, open_interest, open_interest_usdt) "
                "VALUES (?, ?, ?, ?)",
                ("BTC/USDT:USDT", last_close, 1500.0, 1500.0 * last_px),
            )
        b2 = rt.get_or_compute_indicators("BTC/USDT:USDT", "1h")
        assert b2 is not b1

        # Late forceOrder arrival inside the window must also invalidate cached IndicatorBundle
        with DBWriter(dbs.market_db) as writer, writer.transaction() as conn:
            conn.execute(
                "INSERT INTO force_orders VALUES (NULL, ?, ?, 'SELL', ?, 5.0, ?, 'FILLED')",
                ("BTC/USDT:USDT", last_open + 1_000, last_px, 5.0 * last_px),
            )
        b3 = rt.get_or_compute_indicators("BTC/USDT:USDT", "1h")
        assert b3 is not b2

        # Synthetic fallback forming bar must set provisional=True
        now_ms = int(time.time() * 1000)
        opened = now_ms // TF_MS["1h"] * TF_MS["1h"]
        monkeypatch.setattr(
            rt,
            "_forming_source",
            lambda _s, _t, _m: {
                "exchange_id": "BTCUSDT",
                "close_ts": opened - 1,
                "close": 100.0,
                "last_price": 101.0,
                "ts_ticker_ms": now_ms,
            },
        )

        async def _fail_rest(_ex_id: str, _tf: str, _mkt: str) -> list[object]:
            raise TimeoutError("rest down")

        monkeypatch.setattr(rt, "_request_kline", _fail_rest)
        prov = asyncio.run(rt.fetch_forming_bar("BTC/USDT:USDT", "1h", "futures"))
        assert prov is not None and prov.provisional is True and prov.volume == 0.0
    finally:
        rt.close()


def test_delivery_aged_structural_zones_and_quote_delta_cache_key(tmp_path: Path) -> None:
    """Web UI loads aged active structural_zones; taker delta invalidates indicator cache."""
    dbs = DatabasePaths(tmp_path / "market.db", tmp_path / "execution.db", tmp_path / "delivery.db")
    _seed_market_db(dbs.market_db)
    with DBWriter(dbs.market_db) as writer:
        first_row = writer.fetchone("SELECT MIN(open_ts) FROM candles WHERE symbol='BTC/USDT:USDT'")
        assert first_row is not None and first_row[0] is not None
        older_ts = int(first_row[0]) - 10 * TF_MS["1h"]
        with writer.transaction() as conn:
            conn.execute(
                """INSERT INTO structural_zones (
                    symbol, tf, zone_id, kind, construct, direction, state,
                    bottom, top, poc, start_ts, end_ts, confirmed_ts, touches, updated_at_ms
                ) VALUES (
                    'BTC/USDT:USDT', '1h', 'aged_zone_1', 'BASE', 'PURE_BASE', 'BULL', 'ACTIVE',
                    100.0, 102.0, 101.0, ?, ?, ?, 4, ?
                )""",
                (
                    older_ts,
                    older_ts + TF_MS["1h"],
                    older_ts + 2 * TF_MS["1h"],
                    older_ts + 3 * TF_MS["1h"],
                ),
            )
    rt = DeliveryRuntime(PlatformConfig(base_dir=tmp_path, dbs=dbs))
    try:
        b1 = rt.get_or_compute_indicators("BTC/USDT:USDT", "1h")
        assert any(z.zone_id == "aged_zone_1" and z.confirmed_idx == -1 for z in b1.liq.zones)

        # Updating only taker_buy_quote_volume must invalidate cache and update disbalance score.
        with DBWriter(dbs.market_db) as writer, writer.transaction() as conn:
            conn.execute(
                "UPDATE candles SET quote_volume = 1000000.0, taker_buy_quote_volume = 990000.0 "
                "WHERE symbol = 'BTC/USDT:USDT'"
            )
        b2 = rt.get_or_compute_indicators("BTC/USDT:USDT", "1h")
        assert b2 is not b1
        assert float(b2.disb.score[-1]) != float(b1.disb.score[-1])
    finally:
        rt.close()


def test_health_marks_stale_monitoring_denylist_and_logs_warning(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """monitoring_denylist_stale is True (>14d) with warning log; False when fresh."""
    from dataclasses import replace

    dbs = DatabasePaths(tmp_path / "market.db", tmp_path / "execution.db", tmp_path / "delivery.db")
    _seed_market_db(dbs.market_db)
    base_cfg = PlatformConfig(base_dir=tmp_path, dbs=dbs)
    stale_cfg = replace(
        base_cfg,
        execution=replace(base_cfg.execution, monitoring_denylist_updated_at="2020-01-01"),
    )

    async def _get_health(cfg: PlatformConfig) -> dict[str, object]:
        app = create_app(cfg)
        port = _free_port()
        started = asyncio.Event()

        class _EventServer(uvicorn.Server):
            async def startup(self, sockets: list[socket.socket] | None = None) -> None:
                await super().startup(sockets=sockets)
                started.set()

        server = _EventServer(
            uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error")
        )
        task = asyncio.create_task(server.serve())
        await asyncio.wait_for(started.wait(), timeout=5.0)
        try:
            async with (
                aiohttp.ClientSession() as session,
                session.get(f"http://127.0.0.1:{port}/api/health") as resp,
            ):
                assert resp.status == 200
                return await resp.json()
        finally:
            server.should_exit = True
            await task

    with caplog.at_level("WARNING", logger="pt_platform.delivery.web_api"):
        data_stale = asyncio.run(_get_health(stale_cfg))
    assert data_stale["monitoring_denylist_stale"] is True
    assert any("monitoring_denylist is stale" in rec.message for rec in caplog.records)

    fresh_cfg = replace(
        base_cfg,
        execution=replace(
            base_cfg.execution,
            monitoring_denylist_updated_at=time.strftime("%Y-%m-%d", time.gmtime()),
        ),
    )
    data_fresh = asyncio.run(_get_health(fresh_cfg))
    assert data_fresh["monitoring_denylist_stale"] is False
