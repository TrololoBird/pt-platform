"""USD-M focus isolation and Radar invalidation."""

from pathlib import Path

from pt_platform.collector.orderbook_worker import (
    DepthDelta,
    LocalOrderBook,
    OrderBookRadarResult,
    OrderBookSpoofTracker,
    OrderBookWorker,
)


def test_only_current_usdm_focus_updates_stream_ages() -> None:
    worker = OrderBookWorker()
    worker._books["BTCUSDT"] = LocalOrderBook("BTCUSDT")
    for payload in (
        {"s": "BTCUSDT", "st": 2},
        {"s": "OTHER", "ps": "BTCUSDT", "st": 1},
        {"ps": "ETHUSDT"},
    ):
        worker._handle_payload(0, {"e": "bookTicker", **payload})
    worker._handle_payload(-1, {"e": "aggTrade", "s": "BTCUSDT"})
    assert not worker.status_snapshot()["channel_ages_ms"]
    for event in ("aggTrade", "bookTicker", "depthUpdate"):
        worker._handle_payload(0, {"data": dict(e=event, ps="BTCUSDT", st=1, U=1, u=2, pu=0)})
    assert set(worker.status_snapshot()["channel_ages_ms"]) == {"depth", "bookTicker", "aggTrade"}


def test_gap_and_reconnect_clear_radar_and_buffer() -> None:
    worker = OrderBookWorker()
    book = LocalOrderBook("BTCUSDT")
    worker._books[book.symbol] = book
    worker._trackers[book.symbol] = OrderBookSpoofTracker()
    assert book.on_ws_delta(DepthDelta(90, 100, 89, (), ()))
    assert book.apply_snapshot(last_update_id=100, bids=[(1, 1)], asks=[(2, 2)])
    assert book.synced
    worker._latest_radar[book.symbol] = OrderBookRadarResult(1.5, 0, (), (), 0)
    worker._handle_payload(0, dict(e="depthUpdate", s=book.symbol, U=104, u=106, pu=103))
    assert not book.synced
    assert not worker.status_snapshot()["radar"]
    assert book.on_ws_delta(DepthDelta(110, 120, 109, (), ()))
    worker._on_public_disconnected(0)
    assert book.apply_snapshot(last_update_id=120, bids=[], asks=[])
    assert not book.synced


def test_focus_pool_reused_across_symbol_switches(tmp_path: Path) -> None:
    from pt_platform.storage.db import DBWriter
    from pt_platform.storage.schemas import DELIVERY_SCHEMA_SQL

    path = tmp_path / "delivery.db"
    worker = OrderBookWorker(delivery_db_path=path)
    with DBWriter(path) as db:
        db.init_schema(DELIVERY_SCHEMA_SQL)
        db.execute("INSERT INTO ui_focus VALUES ('primary', 'A', '15m', 1)")
        assert worker.read_ui_focus_symbol() == "A"
        pool = worker._focus_pool
        worker.stop()
        db.execute("UPDATE ui_focus SET symbol='B'")
        assert worker.read_ui_focus_symbol() == "B"
        assert pool is not None and worker._focus_pool is pool
        worker.close()
        assert worker._focus_pool is None


def test_small_executions_consume_the_wall() -> None:
    worker = OrderBookWorker()
    book = LocalOrderBook("BTCUSDT")
    worker._books[book.symbol] = book
    tracker = OrderBookSpoofTracker(tick_size=1.0)
    worker._trackers[book.symbol] = tracker
    assert book.on_ws_delta(DepthDelta(90, 100, 89, (), ()))
    assert book.apply_snapshot(last_update_id=100, bids=[(100, 100)], asks=[(101, 5)])
    tracker.observe(side="BID", price=100, notional_usdt=10_000, now_s=1)
    for _ in range(5):
        worker._handle_payload(0, dict(e="aggTrade", s=book.symbol, m=True, p="100", q="20"))
    tracker.mark_absent_and_prune(set(), now_s=2)
    assert tracker._levels[("BID", 100)].cancel_events == 0
