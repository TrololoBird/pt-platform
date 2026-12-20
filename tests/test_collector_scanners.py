"""Closed-bar recovery and materialized scanner regressions."""

import asyncio
from pathlib import Path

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
    svc._backfill_complete = True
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
        for table in ("scanner_divergences", "scanner_peak_dump"):
            rows = svc._writer.fetchall(f"SELECT * FROM {table}")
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
