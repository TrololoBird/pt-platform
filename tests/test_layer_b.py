"""USD-M focus isolation and Radar invalidation."""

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
