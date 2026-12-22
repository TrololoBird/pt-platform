"""Closed-bar recovery and materialized scanner regressions."""

import asyncio
from pathlib import Path
from typing import Any

import pytest

from pt_platform.collector.service import CollectorService
from pt_platform.config import DatabasePaths, PlatformConfig
from pt_platform.core.types import TF_MS, Candle, Instrument, OiFundingPoint, SpotInstrument
from pt_platform.storage.market_store import (
    load_pending_evaluations,
    write_candles,
    write_oi_funding,
    write_spot_candles_1d,
    write_spot_instruments,
)
from pt_platform.storage.schemas import MARKET_SCHEMA_SQL


def _service(root: Path) -> CollectorService:
    dbs = DatabasePaths(root / "market.db", root / "execution.db", root / "delivery.db")
    svc = CollectorService(PlatformConfig(base_dir=root, dbs=dbs))
    svc._writer.init_schema(MARKET_SCHEMA_SQL)
    svc._backfill_ready.set()
    return svc


def _bars(spot: bool = False) -> list[Candle]:
    tf = "1d" if spot else "5m"
    symbol = "BTC/USDT" if spot else "BTC/USDT:USDT"
    step = TF_MS[tf]
    return [
        Candle(symbol, tf, i * step, (i + 1) * step - 1, 10, 11, 9, 10, 100, 1000, 500, 10)
        for i in range(1, 201)
    ]


def test_shutdown_does_not_ack_unscanned_bars(tmp_path: Path) -> None:
    svc = _service(tmp_path)
    bars = _bars()
    try:
        write_candles(svc._writer, bars[:-2])
        svc._live_candles.extend(bars[-2:])
        asyncio.run(svc._flush_pending_writes())
        assert not svc._tf_batch_state
    finally:
        svc._writer.close()

    svc = _service(tmp_path)
    try:
        pending = load_pending_evaluations(svc._writer)
        assert pending == bars[-2:]
        svc._unhealed_series.add((bars[-1].symbol, "5m"))
        asyncio.run(svc._flush_pending_writes())
        asyncio.run(svc._recover_evaluations())
        asyncio.run(svc._drain_evaluations())
        assert not svc._tf_batch_state
        svc._unhealed_series.clear()
        asyncio.run(svc._flush_pending_writes())
        asyncio.run(svc._recover_evaluations())
        asyncio.run(svc._drain_evaluations())
        assert not load_pending_evaluations(svc._writer)
        assert svc._tf_last_close_ms["5m"] == bars[-1].close_ts
        for query in ("SELECT * FROM scanner_divergences", "SELECT * FROM scanner_peak_dump"):
            rows = svc._writer.fetchall(query)
            assert len(rows) == 1
            assert rows[0]["bar_open_ms"] == bars[-1].open_ts
        assert not svc._writer.fetchall("SELECT * FROM trade_plans")
    finally:
        svc._writer.close()


def test_spot_seed_without_replaying_alerts(tmp_path: Path) -> None:
    svc = _service(tmp_path)
    try:
        bars = _bars(spot=True)
        inst = SpotInstrument("BTC/USDT", "BTCUSDT", "BTC", "USDT", "BTC/USDT:USDT", True, 1)
        write_spot_instruments(svc._writer, [inst])
        write_spot_candles_1d(svc._writer, bars)
        svc._spot_instruments = [inst]
        svc._evaluate_spot_1d_alerts([inst.symbol], alert_symbols=set())
        row = svc._writer.fetchone("SELECT * FROM scanner_reversal_1d")
        assert row and row["bar_close_ms"] == bars[-1].close_ts
        assert not svc._writer.fetchall("SELECT * FROM alerts")
    finally:
        svc._writer.close()


def test_oi_poll_does_not_refresh_cached_mark(tmp_path: Path) -> None:
    svc = _service(tmp_path)
    try:
        write_oi_funding(svc._writer, [
            OiFundingPoint("X", 1000, 0, 0, 0.01, 10, 10, 2000),
            OiFundingPoint("X", 1500, 12, 120, 0.01, 10, 10, 2000),
        ])
        row = svc._writer.fetchone("SELECT * FROM latest_quotes")
        assert row and row["ts_mark_ms"] == 1000 and row["ts_oi_ms"] == 1500
    finally:
        svc._writer.close()


def test_generation_waits_for_last_symbol_and_ignores_duplicate(tmp_path: Path) -> None:
    svc = _service(tmp_path)
    try:
        svc._instruments = [
            Instrument(sym, sym, sym, "USDT", 1, 1, 1, 1, 1, 1, 10, False, True, 0)
            for sym in ("A", "B")
        ]
        a, b = [
            Candle(sym, "5m", 0, 299999, 1, 2, 1, 2, 1, 1, 1, 1)
            for sym in ("A", "B")
        ]
        svc._record_tf_batch_progress([a])
        assert svc._tf_batch_state["5m"]["ready_symbols"] == 1
        assert svc._tf_batch_state["5m"]["tf_batch_gen"] == 0
        assert not svc._tf_last_close_ms
        svc._record_tf_batch_progress([b])
        svc._record_tf_batch_progress([a, b])
        assert svc._tf_batch_state["5m"]["tf_batch_gen"] == 1
        assert svc._tf_last_close_ms == {"5m": b.close_ts}
    finally:
        svc._writer.close()


def test_empty_queue_does_not_scan_candles(tmp_path: Path) -> None:
    svc = _service(tmp_path)
    try:
        write_candles(svc._writer, _bars())
        with svc._writer.transaction() as conn:
            # Interrupt after 500 SQLite VM instructions, well below a full 200-bar scan.
            conn.set_progress_handler(lambda: 1, 500)
            try:
                assert load_pending_evaluations(svc._writer) == []
            finally:
                conn.set_progress_handler(None, 0)
    finally:
        svc._writer.close()


def test_spot_multipliers_preserve_exact_matches() -> None:
    from pt_platform.collector.backfill import _futures_by_base

    def inst(base: str) -> Instrument:
        return Instrument(
            f"{base}/USDT:USDT", base, base, "USDT", 1, 1, 1, 1, 1, 1, 1, False, True, 0
        )

    futures = [inst("1000PEPE"), inst("1000000MOG"), inst("1INCH")]
    mapping = _futures_by_base(futures)
    assert mapping["PEPE"] == "1000PEPE/USDT:USDT"
    assert mapping["MOG"] == "1000000MOG/USDT:USDT"
    assert "INCH" not in mapping
    assert _futures_by_base([inst("PEPE"), *futures])["PEPE"] == "PEPE/USDT:USDT"


def test_heal_retries_and_enqueues_only_new_closes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from pt_platform.collector import backfill, service

    svc = _service(tmp_path)
    bars = [
        Candle("X", "15m", i * 900000, (i + 1) * 900000 - 1, 1, 2, 1, 2, 1, 1, 1, 1)
        for i in range(2)
    ]
    write_candles(svc._writer, bars[:1])
    attempts = 0

    async def heal(**kwargs: Any) -> int:
        nonlocal attempts
        attempts += 1
        assert kwargs["series_list"] == [("X", "15m")]
        if attempts == 1:
            raise TimeoutError("time sync failed")
        svc._stop_evt.set()
        count, fresh = backfill._write_healed_candles(
            svc._writer, bars, prev_max_ts=0, queue_new_closes=kwargs["queue_new_closes"]
        )
        kwargs["on_new_closes"](fresh)
        kwargs["unhealed_series"].clear()
        return count

    monkeypatch.setattr(service, "_HEAL_RETRY_S", 0.01)
    monkeypatch.setattr(service, "heal_reconnected_series", heal)
    svc._enqueue_heal([("X", "15m")])
    try:
        asyncio.run(asyncio.wait_for(svc._reconnect_heal_loop(), 3.0))
        assert attempts == 2
        assert load_pending_evaluations(svc._writer) == bars[1:]
        assert list(svc._incomplete_eval_bars.values()) == bars[1:]
    finally:
        svc._writer.close()


def test_warmup_projects_same_recent_divergences_as_full_window(tmp_path: Path) -> None:
    from pt_platform.collector.scanners import publish_futures, refresh_futures
    from pt_platform.indicators.common import OHLCVArrays
    from pt_platform.indicators.divergences import compute_divergences
    from pt_platform.indicators.peak_dump import compute_peak_dump
    from pt_platform.storage.market_store import load_market_snapshot
    from tests.test_indicators_v2 import _make_rich_ohlcv

    svc = _service(tmp_path)
    d = _make_rich_ohlcv(500, seed=1)
    assert d.quote_volume is not None and d.taker_buy_quote_volume is not None
    bars = [
        Candle(
            "X",
            "1h",
            int(ts),
            int(ts) + TF_MS["1h"] - 1,
            float(d.open[i]),
            float(d.high[i]),
            float(d.low[i]),
            float(d.close[i]),
            float(d.volume[i]),
            float(d.quote_volume[i]),
            float(d.taker_buy_quote_volume[i]),
            4,
        )
        for i, ts in enumerate(d.open_ts)
    ]
    try:
        db = svc._writer
        write_candles(db, bars)
        snap = load_market_snapshot(db, "X", "1h", include_force_orders=False)
        assert snap and snap.n_bars == 500
        full = OHLCVArrays.from_snapshot(snap)
        publish_futures(db, snap, compute_divergences(full), compute_peak_dump(full))
        sql = "SELECT items_json FROM scanner_divergences"
        row = db.fetchone(sql)
        assert row and row[0] != "[]"
        db.execute("DELETE FROM scanner_divergences")
        assert refresh_futures(db, [("X", "1h")]) == bars[-1:]
        assert db.fetchone(sql) == row
    finally:
        svc._writer.close()


def test_spot_1d_requests_full_window_once_for_young_assets() -> None:
    from pt_platform.collector.backfill import _spot_fetch_limit

    now = 900 * TF_MS["1d"]
    assert _spot_fetch_limit((180, now), now, 500, None) == 500
    assert _spot_fetch_limit((499, now), now, 500, None) == 500
    assert _spot_fetch_limit((180, now), now, 500, (now, 500)) == 0
    assert _spot_fetch_limit((180, now), now, 600, (now, 500)) == 600
    assert _spot_fetch_limit((500, now), now, 500, None) == 0
    assert _spot_fetch_limit((500, now), now + TF_MS["1d"], 500, None) == 4
