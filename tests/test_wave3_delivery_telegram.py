"""Wave 3 tests: T1 Telegram cursor/EXPIRED, T2 Spot 1D PNG, W6 batch status & E1 initial schema."""

from __future__ import annotations

import asyncio
import time
from dataclasses import replace
from pathlib import Path
from unittest.mock import AsyncMock, patch

import aiohttp

from pt_platform.config import DatabasePaths, PlatformConfig
from pt_platform.delivery.chart_png import ChartRenderRequest, render_chart_png_sync
from pt_platform.delivery.runtime import DeliveryRuntime
from pt_platform.delivery.service import _init_alert_cursor_safe
from pt_platform.delivery.telegram import (
    PRIORITY_P1,
    OutboxItem,
    SendOutcome,
    TelegramConfig,
    TelegramDispatcher,
    TopicName,
)
from pt_platform.storage.db import DBWriter
from pt_platform.storage.market_store import write_alert
from pt_platform.storage.schemas import MARKET_SCHEMA_SQL
from tests.test_indicators_stage2_3 import _make_synthetic_ohlcv


async def _dispatch_with_session(
    tg: TelegramDispatcher,
    *,
    items: list[OutboxItem],
    topic: TopicName,
) -> SendOutcome:
    async with aiohttp.ClientSession() as session:
        return await tg.dispatch_attempt(session, items=items, topic=topic)


def test_t1_telegram_initial_cursor_skips_archive_and_expired_outcome(tmp_path: Path) -> None:
    dbs = DatabasePaths(
        market_db=tmp_path / "market.db",
        execution_db=tmp_path / "execution.db",
        delivery_db=tmp_path / "delivery.db",
    )
    with DBWriter(dbs.market_db) as mw:
        mw.init_schema(MARKET_SCHEMA_SQL)
        for i in range(5):
            write_alert(
                mw,
                alert_id=f"old_div_{i}",
                symbol="BTC/USDT:USDT",
                tf="1h",
                module="divergences",
                severity="P2",
                title=f"Div {i}",
                body="old",
                payload_json="{}",
                bar_ts=1_700_000_000_000 + i * 3_600_000,
                created_at_ms=1_700_000_000_000 + i * 3_600_000,
                expires_at_ms=0,
            )

    cfg = PlatformConfig(base_dir=tmp_path, dbs=dbs)
    rt = DeliveryRuntime(cfg)
    try:
        tg_cfg = TelegramConfig(bot_token="DUMMY", chat_id="-1001")
        tg = TelegramDispatcher(rt.delivery_writer, tg_cfg)

        # First-time cursor init must anchor at MAX(seq_id)=5, skipping old timeless alerts
        _init_alert_cursor_safe(rt, tg)
        assert tg.get_state("last_alert_seq_id") == "5"

        # Enqueue an item expiring in 1ms, then verify dispatch_attempt marks EXPIRED (not FAILED!)
        now_ms = int(time.time() * 1000)
        ok = tg.enqueue(
            topic="signals",
            text="test signal",
            priority=PRIORITY_P1,
            dedup_key="exp_test_1",
            expires_at_ms=now_ms + 5000,
        )
        assert ok is True
        items = tg.fetch_due_outbox(limit=5)
        assert len(items) == 1
        item_id = items[0].id

        # Simulate expired right before send (no network needed)
        with patch.object(
            tg, "send_via_bot_api", AsyncMock(side_effect=AssertionError("unexpected send"))
        ):
            outcome = asyncio.run(
                _dispatch_with_session(
                    tg,
                    items=[replace(items[0], expires_at_ms=now_ms - 10)],
                    topic="signals",
                )
            )
        assert outcome == "EXPIRED"
        row = rt.delivery_writer.fetchone("SELECT status FROM tg_outbox WHERE id = ?;", (item_id,))
        assert row is not None
        assert str(row["status"]) == "EXPIRED"
    finally:
        rt.close()


def test_t2_spot_1d_png_renders_reversal_layer() -> None:
    ohlcv = _make_synthetic_ohlcv(120, seed=77)
    req = ChartRenderRequest(
        symbol="UNI/USDT",
        tf="1d",
        title="PT spot_bottom",
        ohlcv=ohlcv,
        market="spot",
        layers=("reversal",),
    )
    png = render_chart_png_sync(req)
    assert png[:8] == b"\x89PNG\r\n\x1a\n"
    assert len(png) > 8_000


def test_e1_v1_execution_db_reports_schema_version_and_batch_statuses(tmp_path: Path) -> None:
    dbs = DatabasePaths(
        market_db=tmp_path / "market.db",
        execution_db=tmp_path / "execution.db",
        delivery_db=tmp_path / "delivery.db",
    )
    with DBWriter(dbs.market_db) as mw:
        mw.init_schema(MARKET_SCHEMA_SQL)
    # Create historical initial execution.db (user_version=1, no executor_heartbeat)
    with DBWriter(dbs.execution_db) as ew, ew.transaction() as conn:
        conn.execute("PRAGMA user_version = 1;")
        conn.execute(
            "CREATE TABLE consumed_plans "
            "(plan_id TEXT PRIMARY KEY, status TEXT, reason TEXT, ts_ms INT);"
        )
        conn.execute(
            "INSERT INTO consumed_plans VALUES "
            "('p1', 'REJECTED', 'risk', 1000), ('p2', 'FILLED', '', 2000);"
        )

    cfg = PlatformConfig(base_dir=tmp_path, dbs=dbs)
    rt = DeliveryRuntime(cfg)
    try:
        tel = rt.load_executor_telemetry()
        assert tel.status == "OFFLINE"
        assert tel.schema_version == 1
        assert tel.entry_allowed is False
        assert tel.block_reason == "SCHEMA_V1"

        statuses = rt.get_plans_execution_statuses(["p1", "p2", "p3"])
        assert statuses == {"p1": ("REJECTED", 0.0), "p2": ("FILLED", 0.0)}
    finally:
        rt.close()


def test_t1_mixed_expiry_and_reserved_capacity(tmp_path: Path) -> None:
    with DBWriter(tmp_path / "delivery.db") as db:
        tg = TelegramDispatcher(
            db, TelegramConfig("unused", "test", max_msg_per_min=2, p0_reserve_slots=1)
        )
        for text in ("expired", "live"):
            tg.enqueue(topic="divergences", text=text, priority=2)
        first, last = tg.fetch_due_outbox()
        tg.rate_limiter.record_send()
        with patch.object(
            tg, "send_via_bot_api", AsyncMock(side_effect=AssertionError("unexpected send"))
        ):
            outcome = asyncio.run(
                _dispatch_with_session(
                    tg,
                    items=[replace(first, expires_at_ms=1), last],
                    topic="divergences",
                )
            )
        assert outcome == "RETRY"
        assert tg.rate_limiter.wait_time_s(priority=0) == 0
        assert [row[0] for row in db.fetchall("SELECT status FROM tg_outbox ORDER BY id")] == [
            "EXPIRED",
            "PENDING",
        ]


def test_t2_png_rejects_mismatched_bar() -> None:
    import pytest

    ohlcv = _make_synthetic_ohlcv(120, seed=77)
    req = ChartRenderRequest(
        symbol="UNI/USDT",
        tf="1d",
        title="Spot",
        ohlcv=ohlcv,
        market="spot",
        bar_open_ms=int(ohlcv.open_ts[-2]),
    )
    with pytest.raises(ValueError, match="bar"):
        render_chart_png_sync(req)


def test_t2_alert_chart_uses_only_event_bar_data(tmp_path: Path) -> None:
    import pytest

    from pt_platform.core.json_codec import dumps_str
    from pt_platform.delivery.service import _load_chart_request

    dbs = DatabasePaths(
        market_db=tmp_path / "market.db",
        execution_db=tmp_path / "execution.db",
        delivery_db=tmp_path / "delivery.db",
    )
    with DBWriter(dbs.market_db) as writer:
        writer.init_schema(MARKET_SCHEMA_SQL)
        with writer.transaction() as conn:
            for ts in (3600000, 7200000):
                conn.execute(
                    "INSERT INTO candles VALUES ('BTC','1h',?,?,10,11,9,10,1,10,5,1)",
                    (ts, ts + 3599999),
                )
                conn.execute(
                    "INSERT INTO force_orders VALUES (NULL,'BTC',?,'BUY',10,1,10,'FILLED')",
                    (ts + 1,),
                )
            conn.execute(
                "INSERT INTO trade_plans (plan_id, symbol, tf, strategy, strategy_bar_ts, "
                "direction, entry_mode, entry_price, sl_price, tp_price, created_at_ms, "
                "expires_at_ms, risk_scale, reason) VALUES "
                "('plan','BTC','1h','profile',3600000,'LONG','LIMIT',10,9,12,1,2,1,'test')"
            )
    rt = DeliveryRuntime(PlatformConfig(base_dir=tmp_path, dbs=dbs))
    try:
        key = dict(market="futures", symbol="BTC", tf="1h", bar_open_ms=3600000, plan_id="plan")
        req = _load_chart_request(rt, dumps_str(key), "signals")
        assert req.ohlcv.open_ts.tolist() == [3600000]
        assert req.force_orders == ((3600001, 10.0, "BUY"),)
        assert (req.entry_price, req.sl_price, req.tp_price) == (10, 9, 12)
        with pytest.raises(ValueError, match="coordinates"):
            _load_chart_request(rt, dumps_str(key | {"tf": "oops"}), "signals")
    finally:
        rt.close()


def test_t1_late_expiry_rebuilds_text_and_terminal_failure_is_distinct(tmp_path: Path) -> None:
    with DBWriter(tmp_path / "delivery.db") as db:
        tg = TelegramDispatcher(db, TelegramConfig("unused", "test"))
        for text in ("stale", "live", "rejected"):
            tg.enqueue(topic="divergences", text=text, priority=2)
        first, live, rejected = tg.fetch_due_outbox()
        transport = AsyncMock(side_effect=[(12, "SENT"), (None, "FAILED")])
        with patch.object(tg, "send_via_bot_api", transport):
            assert (
                asyncio.run(
                    _dispatch_with_session(
                        tg,
                        items=[replace(first, expires_at_ms=1), live],
                        topic="divergences",
                    )
                )
                == "SENT"
            )
            assert transport.await_args_list[0].kwargs["text"] == "live"
            tg.rate_limiter._sent_times.clear()
            assert (
                asyncio.run(
                    _dispatch_with_session(
                        tg,
                        items=[rejected],
                        topic="divergences",
                    )
                )
                == "FAILED"
            )
        assert [row[0] for row in db.fetchall("SELECT status FROM tg_outbox ORDER BY id")] == [
            "EXPIRED",
            "SENT",
            "FAILED",
        ]


def test_long_telegram_title_and_oms_cursor(tmp_path: Path) -> None:
    from xml.etree.ElementTree import fromstring

    from pt_platform.delivery.service import _drain_oms_p0_events
    from pt_platform.delivery.telegram import PRIORITY_P0, truncate_safe_html
    from pt_platform.storage.schemas import EXECUTION_SCHEMA_SQL

    for limit in (7, 40, 1000):
        text = truncate_safe_html("<&>" * 1000, "&body" * 500, max_len=limit)
        assert len(text) <= limit
        fromstring(f"<root>{text}</root>")
    dbs = DatabasePaths(tmp_path / "market.db", tmp_path / "execution.db", tmp_path / "tg.db")
    with DBWriter(dbs.market_db) as market:
        market.init_schema(MARKET_SCHEMA_SQL)
    with DBWriter(dbs.execution_db) as execution:
        execution.init_schema(EXECUTION_SCHEMA_SQL)
        sql = """INSERT INTO oms_events(severity,event_type,message,created_at_ms)
                 VALUES (?, 'event', 'test', 1)"""
        execution.execute(sql, ("P0",))
        rt = DeliveryRuntime(PlatformConfig(base_dir=tmp_path, dbs=dbs))
        try:
            tg = TelegramDispatcher(rt.delivery_writer, TelegramConfig("dummy", "-1"))
            assert _drain_oms_p0_events(rt, tg) == 0
            assert tg.get_state("last_oms_event_id") == "1"
            execution.execute(sql, ("P0",))
            execution.execute(sql, ("INFO",))
            assert _drain_oms_p0_events(rt, tg) == 1
            assert tg.get_state("last_oms_event_id") == "3"
            assert [i.priority for i in tg.fetch_due_outbox()] == [PRIORITY_P0]
        finally:
            rt.close()


def test_terminal_plan_expires_before_chart(tmp_path: Path) -> None:
    from pt_platform.delivery.service import _drain_market_alerts, _expire_terminal_signal
    from pt_platform.storage.market_store import seed_signal_outcomes

    dbs = DatabasePaths(tmp_path / "market.db", tmp_path / "execution.db", tmp_path / "tg.db")
    now = int(time.time() * 1000)
    with DBWriter(dbs.market_db) as market:
        market.init_schema(MARKET_SCHEMA_SQL)
        rt = DeliveryRuntime(PlatformConfig(base_dir=tmp_path, dbs=dbs))
        try:
            tg = TelegramDispatcher(rt.delivery_writer, TelegramConfig("dummy", "-1"))
            _init_alert_cursor_safe(rt, tg)
            with market.transaction() as conn:
                conn.execute(
                    """INSERT INTO trade_plans VALUES (
                    'p','BTC','15m','profile_strategy',1,'LONG','LIMIT',100,98,106,
                    ?,0,1,'base','{"policy_version":"profile-2026"}')""",
                    (now,),
                )
                seed_signal_outcomes(conn, now)
            write_alert(
                market,
                alert_id="card",
                plan_id="p",
                symbol="BTC",
                tf="15m",
                module="signals",
                severity="P1",
                title="new",
                body="body",
                payload_json="{}",
                bar_ts=1,
                created_at_ms=now,
                expires_at_ms=0,
            )
            assert _drain_market_alerts(rt, tg) == 1
            (item,) = tg.fetch_due_outbox()
            assert item.photo_path and item.expires_at_ms == now + 900_000
            assert not _expire_terminal_signal(rt, tg, item.photo_path, [item.id])
            market.execute("UPDATE signal_outcomes SET status='CANCELLED_BEFORE_FILL'")
            assert _expire_terminal_signal(rt, tg, item.photo_path, [item.id])
            row = rt.delivery_writer.fetchone("SELECT status FROM tg_outbox")
            assert row and row[0] == "EXPIRED"
        finally:
            rt.close()
