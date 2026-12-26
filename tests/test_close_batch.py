"""Priority, durable publication and last trading-close latency."""

import asyncio
import time
from dataclasses import replace
from pathlib import Path

import pytest

from pt_platform.collector.close_batch import CloseTiming
from pt_platform.core.types import Instrument, TickerSnapshot
from pt_platform.storage.market_store import load_pending_evaluations
from tests.test_collector_scanners import _bars, _service


def test_prioritized_separate_writer_and_evaluation(tmp_path: Path) -> None:
    svc = _service(tmp_path)
    bar = replace(_bars()[-1], tf="15m", open_ts=59_400_000, close_ts=60_299_999)
    now = int(time.time() * 1000)
    try:
        for name, volume, on_bx in (("A", 90, False), ("B", 12, True), ("C", 45, True)):
            svc._inst_map[name] = Instrument(
                name,
                name,
                name,
                "USDT",
                1,
                1,
                1,
                1,
                1,
                1,
                volume,
                on_bx,
                True,
                now,
            )
            svc._latest_tickers[name] = TickerSnapshot(
                name,
                now,
                1,
                1,
                1,
                0,
                0,
                volume,
                0,
                ts_ticker_ms=now,
            )
            svc._live_candles.append(replace(bar, symbol=name))
        svc._live_candles.extend(
            [
                replace(bar, tf="5m", open_ts=59_100_000, close_ts=59_399_999),
                replace(bar, tf="30m"),
                replace(bar, tf="1h"),
                replace(bar, tf="4h"),
                replace(bar, tf="1d"),
                replace(bar, is_closed=False),
                replace(bar, symbol="C"),
            ]
        )
        asyncio.run(svc._flush_pending_writes())
        assert len(load_pending_evaluations(svc._writer)) == 8
        assert not svc._tf_batch_state
        items = [svc._eval_queue.get_nowait()[-1] for _ in range(8)]
        assert [i[1] for i in items] == ["1d", "4h", "1h", "15m", "15m", "15m", "5m", "30m"]
        assert [i[0] for i in items[3:6]] == ["C", "B", "A"]
        assert svc._eval_queue.empty()
    finally:
        svc._writer.close()


def test_poison_pill_bar_isolated_and_quarantined(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    svc = _service(tmp_path)
    bar_bad = replace(
        _bars()[-1], symbol="BAD/USDT:USDT", tf="15m", open_ts=59_400_000, close_ts=60_299_999
    )
    bar_ok = replace(
        _bars()[-1], symbol="OK/USDT:USDT", tf="15m", open_ts=59_400_000, close_ts=60_299_999
    )
    try:
        from pt_platform.collector import close_batch
        from pt_platform.storage.market_store import write_candles

        write_candles(svc._writer, [bar_bad, bar_ok], queue_evaluation=True)

        def fake_prepare(self, writer, pool, bar):
            self.pending[(bar.symbol, bar.tf, bar.open_ts)] = None

        def fake_publish(self, writer, completed):
            for c in completed:
                writer.execute(
                    "DELETE FROM pending_evaluations WHERE symbol=? AND tf=? AND open_ts=?",
                    (c.symbol, c.tf, c.open_ts),
                )

        def fake_eval(c, now_ms):
            if c.symbol == "BAD/USDT:USDT":
                raise KeyError("ma_confluence")
            return (0, 0)

        monkeypatch.setattr(close_batch.CloseBatch, "prepare", fake_prepare)
        monkeypatch.setattr(close_batch.CloseBatch, "publish", fake_publish)
        monkeypatch.setattr(svc, "_evaluate_single_bar_sync", fake_eval)
        for attempt in range(3):
            _, _, ok_bars, quarantined = svc._eval_chunk_sync([bar_bad, bar_ok], set())
            if attempt == 0:
                assert [c.symbol for c in ok_bars] == ["OK/USDT:USDT"]
                assert quarantined == []
            elif attempt == 2:
                assert [c.symbol for c in quarantined] == ["BAD/USDT:USDT"]
        dl = svc._writer.fetchall(
            "SELECT symbol, attempts, error_type FROM eval_dead_letters"
        )
        assert len(dl) == 1
        assert dl[0]["symbol"] == "BAD/USDT:USDT"
        assert dl[0]["attempts"] == 3
        assert dl[0]["error_type"] == "KeyError"
        snap = svc.health_snapshot()
        assert snap["degraded"] is True
        assert "signal_eval_errors" in snap["degraded_reasons"]
        assert snap.get("worker_errors", 0) >= 3
        assert snap.get("dead_letter_count", 0) == 1

        # Systemic failures (e.g. MemoryError) must propagate, never quarantine valid bars.
        bar_sys = replace(_bars()[-1], symbol="SYS/USDT:USDT", tf="15m")
        write_candles(svc._writer, [bar_sys], queue_evaluation=True)

        def fail_oom(c, now_ms):
            raise MemoryError("simulated OOM")

        monkeypatch.setattr(svc, "_evaluate_single_bar_sync", fail_oom)
        with pytest.raises(MemoryError):
            svc._eval_chunk_sync([bar_sys], set())
        assert (
            svc._writer.fetchone(
                "SELECT 1 FROM eval_dead_letters WHERE symbol='SYS/USDT:USDT'"
            )
            is None
        )
    finally:
        svc._writer.close()


def test_live_ws_contiguous_watermark_queues_heal_on_gap(tmp_path: Path) -> None:
    svc = _service(tmp_path)
    try:
        b0 = replace(_bars()[-1], symbol="BTC/USDT:USDT", tf="15m", open_ts=0, close_ts=899_999)
        b_gap = replace(b0, open_ts=2 * 900_000, close_ts=3 * 900_000 - 1)
        svc._on_closed_candle(b0)
        assert ("BTC/USDT:USDT", "15m") not in svc._unhealed_series
        svc._on_closed_candle(b_gap)
        assert ("BTC/USDT:USDT", "15m") in svc._unhealed_series
    finally:
        svc._writer.close()


def test_close_metrics_exclude_visual_scanners_and_track_commits() -> None:
    timing = CloseTiming()
    bar = replace(_bars()[-1], tf="15m")
    end = bar.close_ts + 1
    timing.written([bar], end + 100, 1, sqlite_write_ms=42)
    timing.written([replace(bar, tf="5m")], end + 300, 9, sqlite_write_ms=18)
    timing.evaluated([bar] * 19, end + 500)
    timing.evaluated([bar], end + 800)
    timing.written(
        [replace(bar, tf="5m", close_ts=end + 299999)],
        end + 300200,
        1,
        sqlite_write_ms=9,
    )
    stats = timing.snapshot(0)
    assert stats["last_close_write_ms"] == 300
    assert stats["sqlite_write_ms"] == 60
    assert stats["last_close_sqlite_write_ms"] == 60
    assert stats["last_close_eval_p95_ms"] == 500
    assert stats["last_close_eval_max_ms"] == 800
    assert stats["eval_queue_max"] == 9
    assert stats["eval_queue_depth"] == 0

    next_bar = replace(bar, open_ts=bar.open_ts + 900_000, close_ts=bar.close_ts + 900_000)
    timing.written([next_bar], next_bar.close_ts + 150, 2, sqlite_write_ms=25)
    next_stats = timing.snapshot(2)
    assert next_stats["last_close_write_ms"] == 149
    assert next_stats["sqlite_write_ms"] == 25
    assert next_stats["last_close_sqlite_write_ms"] == 25


def test_live_flush_commits_force_orders_and_durable_keys_together(tmp_path: Path) -> None:
    import sqlite3

    import pytest

    from pt_platform.core.types import ForceOrderEvent

    svc = _service(tmp_path)
    bar = _bars()[-1]
    order = ForceOrderEvent(bar.symbol, bar.close_ts, "SELL", 10, 2, 20, "FILLED")
    try:
        svc._on_closed_candle(replace(bar, is_closed=False))
        assert not svc._live_candles
        svc._on_closed_candle(bar)
        svc._on_force_order(order)
        svc._writer.execute("""
            CREATE TEMP TRIGGER pause_pending BEFORE INSERT ON pending_evaluations
            BEGIN SELECT RAISE(ABORT, 'interrupted'); END
        """)
        with pytest.raises(sqlite3.IntegrityError, match="interrupted"):
            asyncio.run(svc._flush_pending_writes())
        assert not svc._writer.fetchall("SELECT * FROM candles")
        assert not svc._writer.fetchall("SELECT * FROM force_orders")
        assert svc._eval_queue.empty()
        svc._writer.execute("DROP TRIGGER pause_pending")
        asyncio.run(svc._flush_pending_writes())
        assert load_pending_evaluations(svc._writer) == [bar]
        assert len(svc._writer.fetchall("SELECT * FROM force_orders")) == 1
        assert svc._eval_queue.qsize() == 1
        assert not svc._force_orders and not svc._live_candles
    finally:
        svc._writer.close()


def test_oi_poll_prioritizes_old_measurements_and_bounds_retry() -> None:
    from pt_platform.collector.backfill import OiRotation

    ring = OiRotation({"recent": 990_000, "older": 880_000, "missing": 0}, 240, 2.3)
    assert ring.take(1000) == ("missing", 0)
    ring.started(1000)
    assert 0.43 < ring.take(1000)[1] < 0.44
    ring.record("missing", None, 1000)
    assert ring.take(1001) == ("older", 0)
    ring.record("older", 880_000, 1001)
    assert ring.take(1002) == ("recent", 0)
    ring.record("recent", 1_002_000, 1002)
    assert ring.take(1003) == ("missing", 77)
    ring.record("missing", 1_080_000, 1080)
    assert ring.take(1080) == ("older", 40)
    ring.record("older", 1_120_000, 1120)
    assert ring.take(1120) == ("recent", 122)


def test_fresh_volume_allows_small_clock_skew(tmp_path: Path) -> None:
    svc = _service(tmp_path)
    try:
        svc._latest_tickers["X"] = TickerSnapshot(
            "X", 2200, 1, 1, 1, 0, 0, 123, 0, ts_ticker_ms=2200
        )
        assert svc._fresh_volume_24h("X", 2000, 5000) == 123
        assert svc._fresh_volume_24h("X", 1199, 5000) == 0
    finally:
        svc._writer.close()
