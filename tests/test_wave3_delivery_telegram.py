"""Wave 3 tests: T1 Telegram cursor/EXPIRED, T2 Spot 1D PNG, W6 batch status & E1 v1 schema."""

from __future__ import annotations

import asyncio
import time
from pathlib import Path

from pt_platform.config import DatabasePaths, PlatformConfig
from pt_platform.delivery.chart_png import ChartRenderRequest, render_chart_png_sync
from pt_platform.delivery.runtime import DeliveryRuntime
from pt_platform.delivery.service import _init_alert_cursor_safe
from pt_platform.delivery.telegram import (
    PRIORITY_P1,
    TelegramConfig,
    TelegramDispatcher,
)
from pt_platform.storage.db import DBWriter
from pt_platform.storage.market_store import write_alert
from pt_platform.storage.schemas import MARKET_SCHEMA_SQL
from tests.test_indicators_stage2_3 import _make_synthetic_ohlcv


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
            expires_at_ms=now_ms + 50,
        )
        assert ok is True
        items = tg.fetch_due_outbox(limit=5)
        assert len(items) == 1
        item_id = items[0].id

        # Simulate expired right before send (no network needed)
        outcome = asyncio.run(
            tg.dispatch_attempt(
                None,  # type: ignore[arg-type]
                ids=[item_id],
                topic="signals",
                text="test signal",
                priority=PRIORITY_P1,
                expires_at_ms=now_ms - 10,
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
    # Create legacy v1 execution.db (user_version=1, no executor_heartbeat)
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
        assert statuses == {"p1": "REJECTED", "p2": "FILLED"}
    finally:
        rt.close()
