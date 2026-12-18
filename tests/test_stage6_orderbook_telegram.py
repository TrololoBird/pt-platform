"""Unit tests for Stage 6: LocalOrderBook, OrderBook Radar, PNG renderer, Telegram."""

from __future__ import annotations

import asyncio
from pathlib import Path

import numpy as np

from pt_platform.collector.orderbook_worker import DepthDelta, LocalOrderBook
from pt_platform.delivery.chart_png import AsyncChartRenderer, ChartRenderRequest
from pt_platform.delivery.telegram import (
    PRIORITY_P0,
    PRIORITY_P1,
    PRIORITY_P2,
    SlidingWindowRateLimiter,
    TelegramConfig,
    TelegramDispatcher,
    batch_p2_messages,
)
from pt_platform.indicators.orderbook_radar import (
    OrderBookSpoofTracker,
    evaluate_orderbook_radar,
)
from pt_platform.storage.db import DBWriter
from tests.test_indicators_stage2_3 import _make_synthetic_ohlcv


def test_local_orderbook_snapshot_sequence_and_auto_resync() -> None:
    book = LocalOrderBook("BTCUSDT")

    # Buffer two deltas while waiting for REST snapshot
    assert book.on_ws_delta(
        DepthDelta(first_u=99, final_u=100, prev_u=98, bids=((100.0, 2.0),), asks=())
    )
    assert book.on_ws_delta(
        DepthDelta(first_u=101, final_u=102, prev_u=100, bids=((100.0, 5.0),), asks=((101.0, 4.0),))
    )
    assert book.synced is False

    # Snapshot lastUpdateId=100 -> delta [99..100] dropped, delta [101..102] satisfies U <= 101 <= u
    ok = book.apply_snapshot(
        last_update_id=100,
        bids=[(100.0, 1.0), (99.5, 3.0)],
        asks=[(101.0, 2.0), (101.5, 6.0)],
    )
    assert ok is True
    assert book.synced is True
    assert book.last_update_id == 102

    # Valid contiguous live delta (pu == 102)
    assert book.on_ws_delta(
        DepthDelta(first_u=103, final_u=104, prev_u=102, bids=((99.5, 0.0),), asks=())
    )
    bids, asks = book.to_numpy_arrays()
    assert bids.shape == (1, 2)
    assert float(bids[0, 0]) == 100.0 and float(bids[0, 1]) == 5.0
    assert asks.shape == (2, 2)

    # Gap in pu (expected 104, got 108) -> triggers resync
    assert book.on_ws_delta(
        DepthDelta(first_u=109, final_u=110, prev_u=108, bids=(), asks=())
    ) is False
    assert book.synced is False
    assert book.resync_count == 1


def test_orderbook_radar_bps_normalization_and_anti_spoofing() -> None:
    tracker = OrderBookSpoofTracker()
    bids = np.array(
        [
            [99.97, 500.0],   # ~3 bps, $49,985
            [99.92, 4000.0],  # ~8 bps, $399,680 (large wall)
            [99.80, 1000.0],  # ~20 bps
            [99.60, 1000.0],  # ~40 bps
        ],
        dtype=np.float64,
    )
    asks = np.array(
        [
            [100.03, 500.0],
            [100.15, 600.0],
            [100.40, 800.0],
        ],
        dtype=np.float64,
    )

    # At t=0s: wall lifetime = 0s < 30s -> filtered as potential spoof
    r0 = evaluate_orderbook_radar(
        bids,
        asks,
        median_5m_vol_usdt=1_000_000.0,
        now_s=1000.0,
        tracker=tracker,
        min_lifetime_sec=30.0,
    )
    assert len(r0.bands) == 4
    assert [b.bps for b in r0.bands] == [5.0, 10.0, 25.0, 50.0]
    assert len(r0.walls) == 0
    assert r0.spoof_filtered_count >= 1

    # Keep wall alive through t=1012, 1024, 1036 -> lifetime = 36s >= 30s -> confirmed real wall!
    for ts in (1012.0, 1024.0):
        evaluate_orderbook_radar(
            bids, asks, median_5m_vol_usdt=1_000_000.0, now_s=ts, tracker=tracker
        )
    r_ok = evaluate_orderbook_radar(
        bids,
        asks,
        median_5m_vol_usdt=1_000_000.0,
        now_s=1036.0,
        tracker=tracker,
        min_lifetime_sec=30.0,
    )
    assert len(r_ok.walls) >= 1
    assert r_ok.walls[0].side == "BID"
    assert r_ok.walls[0].lifetime_sec >= 30.0


def test_async_chart_png_renderer_in_process_pool() -> None:
    ohlcv = _make_synthetic_ohlcv(120, seed=99)
    req = ChartRenderRequest(
        symbol="BTC/USDT:USDT",
        tf="1h",
        title="PT Signal Card",
        ohlcv=ohlcv,
        layers=("liquidity", "heatmap", "neon", "peak_dump", "disbalance"),
    )
    renderer = AsyncChartRenderer()

    async def _run() -> bytes | None:
        return await renderer.render_png(req, timeout_s=5.0)

    try:
        png = asyncio.run(_run())
        assert png is not None
        assert png[:8] == b"\x89PNG\r\n\x1a\n"
        assert len(png) > 10_000
    finally:
        renderer.close()


def test_telegram_rate_limiter_priorities_batching_and_delivery_db(tmp_path: Path) -> None:
    # 1. Rate limiter strictly enforces <= 16 msg/min and 429 retry_after
    lim = SlidingWindowRateLimiter(max_per_window=16, window_s=60.0)
    for i in range(16):
        assert lim.wait_time_s(now_s=100.0 + i * 0.1) == 0.0
        lim.record_send(now_s=100.0 + i * 0.1)
    assert lim.wait_time_s(now_s=105.0) > 50.0
    lim.apply_retry_after(12.0, now_s=200.0)
    assert lim.wait_time_s(now_s=205.0) >= 6.9

    # 2. Outbox persistence, dedup, priority ordering (P0 < P1 < P2), and P2 batching
    cfg = TelegramConfig(
        bot_token="DUMMY",
        chat_id="-100123456",
        topic_threads={
            "signals": 10,
            "liquidity_radar": 11,
            "orderbook": 12,
            "divergences": 13,
            "spot_bottom": 14,
            "system": 1,
        },
    )
    with DBWriter(tmp_path / "delivery.db") as writer:
        tg = TelegramDispatcher(writer, cfg)
        assert tg.enqueue(topic="divergences", text="Div 1", priority=PRIORITY_P2, dedup_key="d1")
        dup = tg.enqueue(
            topic="divergences", text="Div 1 dup", priority=PRIORITY_P2, dedup_key="d1"
        )
        assert not dup
        assert tg.enqueue(topic="divergences", text="Div 2", priority=PRIORITY_P2, dedup_key="d2")
        assert tg.enqueue(topic="signals", text="Signal 1", priority=PRIORITY_P1, dedup_key="s1")
        assert tg.enqueue(topic="system", text="BingX Alert", priority=PRIORITY_P0, dedup_key="p0")

        due = tg.fetch_due_outbox(limit=20)
        assert [item.priority for item in due] == [
            PRIORITY_P0,
            PRIORITY_P1,
            PRIORITY_P2,
            PRIORITY_P2,
        ]

        batched = batch_p2_messages(due)
        assert len(batched) == 3  # P0 + P1 + 1 batched P2 message for 'divergences'
        assert batched[0][3] == PRIORITY_P0
        assert batched[2][1] == "divergences"
        assert "Div 1" in batched[2][2] and "Div 2" in batched[2][2]

        tg.mark_sent(batched[2][0], tg_message_id=9001)
        tg.set_state("last_update_id", "42")
        assert tg.get_state("last_update_id") == "42"
