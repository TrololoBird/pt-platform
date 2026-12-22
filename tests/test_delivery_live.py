"""Delivery-only live updates, using SQLite fixtures and no exchange connection."""

import asyncio
import time
from pathlib import Path

import aiohttp
import pytest
import uvicorn

from pt_platform.config import DatabasePaths, PlatformConfig
from pt_platform.core.types import TF_MS
from pt_platform.delivery.runtime import DeliveryRuntime, parse_forming_bar, update_forming_bar
from pt_platform.delivery.web_api import create_app
from pt_platform.storage.db import DBWriter
from tests.test_delivery_api import _free_port, _seed_market_db


def test_forming_bar_window_and_ticks() -> None:
    interval = TF_MS["1h"]
    row = [interval, "100", "110", "90", "105", "10", 2 * interval - 1]
    bar = parse_forming_bar(row, interval, interval + 1)
    assert bar is not None
    assert bar.time == interval // 1000
    assert parse_forming_bar(row, interval, interval - 1) is None
    assert parse_forming_bar(row, interval, 2 * interval) is None
    assert parse_forming_bar(row, TF_MS["5m"], interval) is None
    assert update_forming_bar(bar, 125, interval - 1, interval + 2) == bar
    ahead = update_forming_bar(bar, 125, interval + 202, interval + 2)
    assert ahead and ahead.close == 125
    advanced = update_forming_bar(bar, 125, interval + 1, interval + 2)
    assert advanced and advanced.close == advanced.high == 125
    assert advanced.volume == bar.volume and bar.close == 105
    assert update_forming_bar(advanced, 80, 2 * interval, 2 * interval) is None


def test_shared_timeout_fallback(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    dbs = DatabasePaths(tmp_path / "market.db", tmp_path / "execution.db", tmp_path / "delivery.db")
    _seed_market_db(dbs.market_db)
    rt = DeliveryRuntime(PlatformConfig(base_dir=tmp_path, dbs=dbs))
    with DBWriter(dbs.market_db) as writer, writer.transaction() as conn:
        conn.execute("""INSERT INTO spot_instruments VALUES
            ('BTC/USDT', 'BTCUSDT', 'BTC', 'USDT', 'BTC/USDT:USDT', 1, 1)""")
        conn.execute("""INSERT INTO spot_candles_1d VALUES
            ('BTC/USDT', 0, 86399999, 95, 100, 90, 99, 1000, 95000, 40000, 100)""")
    calls = 0

    async def offline(*args: object) -> None:
        nonlocal calls
        calls += 1
        await asyncio.sleep(0)
        raise TimeoutError

    monkeypatch.setattr(rt, "_request_kline", offline)

    async def exercise() -> None:
        symbol = "BTC/USDT:USDT"
        results = await asyncio.gather(
            *(rt.fetch_forming_bar(symbol, "1h", "futures") for _ in range(3))
        )
        assert calls == 1
        bar = results[0]
        assert bar and all(item == bar for item in results)
        assert bar.volume == 0 and bar.open_ts_ms <= time.time() * 1000 < bar.close_ts_ms + 1
        assert await rt.fetch_forming_bar(symbol, "1d", "spot") is None
        assert await rt.fetch_forming_bar(symbol, "1m", "futures") is None
        assert calls == 2

    try:
        asyncio.run(exercise())
    finally:
        rt.close()


def test_plan_cursor_same_timestamp(tmp_path: Path) -> None:
    dbs = DatabasePaths(tmp_path / "market.db", tmp_path / "execution.db", tmp_path / "delivery.db")
    _seed_market_db(dbs.market_db)
    rt = DeliveryRuntime(PlatformConfig(base_dir=tmp_path, dbs=dbs))
    try:
        cursor = rt.latest_plan_cursor()
        with DBWriter(dbs.market_db) as writer, writer.transaction() as conn:
            conn.executemany(
                """INSERT INTO trade_plans VALUES (?, 'BTC/USDT:USDT', '1h', 'test', 1,
                   'LONG', 'MARKET', 100, 98, 104, 1234, 2345, 1, '', '{}')""",
                [("b",), ("a",)],
            )
        plans = rt.plans_after(cursor)
        assert [r["plan_id"] for r in plans] == ["b", "a"]
        last_id = plans[-1]["plan_id"]
        assert rt.latest_plan_cursor() == last_id
        assert rt.plans_after(last_id) == []
        # After retention has removed the entire archive, SQLite starts at rowid 1 again.
        with DBWriter(dbs.market_db) as writer, writer.transaction() as conn:
            conn.execute("DELETE FROM trade_plans")
            conn.execute("""INSERT INTO trade_plans VALUES ('c', 'BTC/USDT:USDT', '1h',
                'test', 2, 'LONG', 'MARKET', 100, 98, 104, 5678, 6789, 1, '', '{}')""")
        assert [r["plan_id"] for r in rt.plans_after(last_id)] == ["c"]
    finally:
        rt.close()


def test_ws_live_and_plan_events(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    dbs = DatabasePaths(tmp_path / "market.db", tmp_path / "execution.db", tmp_path / "delivery.db")
    _seed_market_db(dbs.market_db)

    async def offline(*args: object) -> None:
        raise TimeoutError

    monkeypatch.setattr(DeliveryRuntime, "_request_kline", offline)
    app = create_app(PlatformConfig(base_dir=tmp_path, dbs=dbs))
    port = _free_port()

    async def exercise() -> None:
        server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error"))
        task = asyncio.create_task(server.serve())
        try:
            while not server.started:
                if task.done():
                    await task
                    pytest.fail("Server stopped before startup")
                await asyncio.sleep(0.02)
            async with (
                aiohttp.ClientSession() as session,
                session.ws_connect(f"http://127.0.0.1:{port}/ws/live") as ws,
                asyncio.timeout(5),
            ):
                snap = await ws.receive_json()
                if not snap["forming_bar"]:
                    snap = await ws.receive_json()
                assert snap["closed_bar"]["time"] < snap["forming_bar"]["time"]
                assert snap["server_now_ms"] >= snap["forming_bar"]["open_ts_ms"]
                with DBWriter(dbs.market_db) as writer, writer.transaction() as conn:
                    conn.executemany(
                        """INSERT INTO trade_plans VALUES (?, 'ETH/USDT:USDT', '4h', 'test', 1,
                           'SHORT', 'MARKET', 100, 104, 98, 1234, 2345, 1, '', '{}')""",
                        [("a",), ("b",)],
                    )
                    conn.execute(
                        "UPDATE latest_quotes SET last_price=250, ts_ticker_ms=?",
                        (int(time.time() * 1000),),
                    )
                for index, plan in enumerate(["a", "b"], start=1):
                    event = await ws.receive_json()
                    assert event == {
                        "seq": snap["seq"] + index,
                        "event": "plan_created",
                        "plan_id": plan,
                        "symbol": "ETH/USDT:USDT",
                        "tf": "4h",
                        "direction": "SHORT",
                        "created_at_ms": 1234,
                    }
                tick = await ws.receive_json()
                assert tick["forming_bar"]["close"] == 250
                assert tick["closed_bar"] == snap["closed_bar"]
        finally:
            server.should_exit = True
            await task

    asyncio.run(exercise())


def test_corrupt_telemetry_and_idle_subscription(tmp_path: Path, caplog) -> None:
    from pt_platform.delivery.web_api import _LiveBars

    dbs = DatabasePaths(tmp_path / "market.db", tmp_path / "execution.db", tmp_path / "tg.db")
    _seed_market_db(dbs.market_db)
    with DBWriter(dbs.market_db) as writer:
        writer.execute("""INSERT OR REPLACE INTO collector_health (
            id, updated_at_ms, symbols_total, symbols_bingx, ws_shards_connected, ws_shards_total,
            candles_written, force_orders_written, oi_points_written, cpu_pct, loop_lag_p95_ms,
            backfill_complete, close_metrics_json, channel_ages_json
        ) VALUES (1, 123, 1, 1, 2, 3, 0, 0, 0, 0, 0, 1, '{bad', '[]')""")
    rt = DeliveryRuntime(PlatformConfig(base_dir=tmp_path, dbs=dbs))
    try:
        tel = rt.load_collector_telemetry()
        assert tel.updated_at_ms == 123 and tel.clock_skew_ms is None
        assert tel.eval_queue_depth == 0 and tel.ws_shards_connected == 2
        assert "close_metrics_json" in caplog.text and "channel_ages_json" in caplog.text
        bars = _LiveBars("BTC/USDT:USDT", "1h", "futures", next_refresh=time.monotonic() + 60)
        assert asyncio.run(bars.poll(rt, changed=False)) is None
        assert bars.last_sent is None and bars.refresh is None
    finally:
        rt.close()
