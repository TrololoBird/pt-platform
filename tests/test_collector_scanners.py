"""Closed-bar recovery and materialized scanner regressions."""

import asyncio
from pathlib import Path
from typing import Any

import pytest

from pt_platform.collector.service import CollectorService
from pt_platform.config import DatabasePaths, PlatformConfig
from pt_platform.core.types import (
    TF_MS,
    Candle,
    Instrument,
    OiFundingPoint,
    SpotInstrument,
    Timeframe,
)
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


def _futures_inst(base: str, *, active: bool = True) -> Instrument:
    return Instrument(
        f"{base}/USDT:USDT", f"{base}USDT", base, "USDT", 1, 1, 1, 1, 1, 1, 1,
        True, active, 100, True, True, 99,
    )


def test_bingx_catalog_loss_preserves_stored_eligibility(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from unittest.mock import AsyncMock

    from ccxt.async_support import NetworkError

    from pt_platform.collector import backfill
    from pt_platform.storage.db import DBWriter
    from pt_platform.storage.market_store import write_instruments

    async def run() -> None:
        old = _futures_inst("X")
        valid = {"symbol": old.symbol, "base": old.base, "id": old.exchange_id, "quote": "USDT",
                 "active": True, "swap": True, "linear": True, "contract": True,
                 "info": {"status": "TRADING", "contractType": "PERPETUAL"},
                 "precision": {"price": 0.01, "amount": 2},
                 "limits": {"amount": {"min": 1}, "cost": {"min": 5}}}
        with DBWriter(tmp_path / "catalog.db") as writer:
            writer.init_schema(MARKET_SCHEMA_SQL)
            write_instruments(writer, [old])
            rest = backfill.BinanceRestBackfill()
            try:
                monkeypatch.setattr(backfill, "_fetch_bingx_swap_symbols",
                                    AsyncMock(side_effect=NetworkError("offline")))
                monkeypatch.setattr(rest._exchange, "load_markets", AsyncMock(return_value={
                    old.symbol: valid, "retired": valid | {"active": False},
                    "wrong_type": valid | {"info": {"status": "TRADING",
                                                   "contractType": "CURRENT_QUARTER"}},
                    "malformed": None,
                }))
                monkeypatch.setattr(rest._exchange, "fetch_tickers", AsyncMock(side_effect=[
                    NetworkError("offline"), {old.symbol: {"quoteVolume": 12345}},
                ]))
                refreshed = await rest.discover_instruments(backfill.cached_bingx_catalog(writer))
                assert len(refreshed) == 1
                assert refreshed[0].volume_24h_usdt == 0
                write_instruments(writer, refreshed)
                assert backfill.cached_bingx_catalog(writer) == {old.symbol: (True, True, 99)}
                cached = await rest.discover_instruments(
                    backfill.cached_bingx_catalog(writer), refresh=False,
                )
                assert cached[0].volume_24h_usdt == 12345
                assert cached[0].price_precision == 2 and cached[0].amount_precision == 2
            finally:
                await rest.close()

    asyncio.run(run())


def test_discover_spot_instruments_maps_multipliers_and_exact_matches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from unittest.mock import AsyncMock

    from pt_platform.collector.backfill import BinanceSpotBackfill

    async def run() -> None:
        rest = BinanceSpotBackfill()
        try:
            def market(base: str) -> dict[str, Any]:
                return {"symbol": f"{base}/USDT", "id": f"{base}USDT", "base": base,
                        "quote": "USDT", "active": True, "spot": True,
                        "info": {"status": "TRADING"}}

            markets: dict[str, Any] = {base: market(base) for base in
                                      ("PEPE", "SHIB", "MOG", "BTC", "NEW", "DEAD")}
            markets["DEAD"] = market("DEAD") | {"active": False}
            markets["FUT"] = market("FUT") | {"spot": False}
            markets["EUR"] = market("EUR") | {"quote": "EUR"}
            markets["broken"] = None
            monkeypatch.setattr(rest._exchange, "load_markets", AsyncMock(return_value=markets))
            futures = [_futures_inst(base) for base in
                       ("1000PEPE", "1000SHIB", "1000000MOG", "BTC", "DEAD", "FUT", "EUR")]
            futures.append(_futures_inst("NEW", active=False))
            first = await rest.discover_spot_instruments(futures)
            mapping = {i.base: i.futures_symbol for i in first}
            assert mapping == {"PEPE": "1000PEPE/USDT:USDT", "SHIB": "1000SHIB/USDT:USDT",
                               "MOG": "1000000MOG/USDT:USDT", "BTC": "BTC/USDT:USDT"}
            second = await rest.discover_spot_instruments([*futures, _futures_inst("PEPE")])
            assert {i.base: i.futures_symbol for i in second}["PEPE"] == "PEPE/USDT:USDT"
        finally:
            await rest.close()

    asyncio.run(run())


def _test_backfill_bars(symbol: str, indexes: list[int]) -> list[Candle]:
    step = TF_MS["1h"]
    return [Candle(symbol, "1h", i * step, (i + 1) * step - 1,
                   10, 11, 9, 10, 100, 1000, 500, 10) for i in indexes]


def test_initial_backfill_incremental_hole_and_incomplete_response(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from ccxt.async_support import NetworkError

    from pt_platform.collector.backfill import BinanceRestBackfill, run_initial_backfill
    from pt_platform.storage.db import DBWriter

    async def run() -> None:
        end = 60 * TF_MS["1h"]
        bases = ("READY", "HOLE", "INCR", "EMPTY", "STALE", "FAIL")
        instruments = [_futures_inst(b) for b in bases]
        ready, hole, incremental, empty, stale, fail = (i.symbol for i in instruments)
        calls: dict[str, int] = {}
        errors: list[str] = []

        async def fetch(**kwargs: Any) -> tuple[list[Candle], int]:
            symbol = kwargs["symbol"]
            calls[symbol] = kwargs["limit"]
            if symbol == fail:
                raise NetworkError("interrupted")
            if symbol == empty:
                return [], 0
            if symbol == stale:
                return _test_backfill_bars(symbol, [58]), 0
            assert kwargs["end_ms"] == end
            return _test_backfill_bars(symbol, list(range(12, 60))), 0

        with DBWriter(tmp_path / "backfill.db") as writer:
            writer.init_schema(MARKET_SCHEMA_SQL)
            write_candles(writer, _test_backfill_bars(ready, list(range(12, 60))))
            write_candles(writer, _test_backfill_bars(hole, [i for i in range(11, 60) if i != 20]))
            write_candles(writer, _test_backfill_bars(incremental, list(range(10, 58))))
            rest = BinanceRestBackfill()
            try:
                monkeypatch.setattr(rest, "fetch_klines_window", fetch)
                count, failed = await run_initial_backfill(
                    rest=rest, writer=writer, instruments=instruments, timeframes=["1h"],
                    bar_limits={"1h": 48}, concurrency=2, ws_ready_ms=end,
                    stop_evt=asyncio.Event(), on_error=errors.append,
                )
                assert ready not in calls and calls[hole] == 48
                assert calls[incremental] == 5
                assert count == 97
                assert set(failed) == {(empty, "1h"), (stale, "1h"), (fail, "1h")}
                assert errors == ["backfill_fetch"]
                assert writer.fetchone(
                    "SELECT 1 FROM candles WHERE symbol=? AND open_ts=?",
                    (hole, 20 * TF_MS["1h"]),
                ) is not None
                assert not load_pending_evaluations(writer)
            finally:
                await rest.close()

    asyncio.run(run())


def test_heal_never_releases_series_with_older_gap(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from unittest.mock import AsyncMock

    from ccxt.async_support import NetworkError

    from pt_platform.collector.backfill import BinanceRestBackfill, heal_reconnected_series
    from pt_platform.storage.db import DBWriter

    async def run() -> None:
        inst = _futures_inst("X")
        symbol = inst.symbol
        key: tuple[str, Timeframe] = (symbol, "1h")
        unhealed: set[tuple[str, Timeframe]] = {key}
        previous = [i for i in range(10, 58) if i != 25]
        errors: list[str] = []
        fresh: list[Candle] = []
        with DBWriter(tmp_path / "heal.db") as writer:
            writer.init_schema(MARKET_SCHEMA_SQL)
            write_candles(writer, _test_backfill_bars(symbol, previous))
            rest = BinanceRestBackfill()
            try:
                monkeypatch.setattr(rest, "exchange_time", AsyncMock(return_value=60 * TF_MS["1h"]))
                fetch = AsyncMock(side_effect=[
                    NetworkError("offline"),
                    (_test_backfill_bars(symbol, [57, 58, 59]), 0),
                    ([], 0),
                    (_test_backfill_bars(symbol, list(range(10, 60))), 0),
                ])
                monkeypatch.setattr(rest, "fetch_klines_window", fetch)

                async def heal() -> int:
                    return await heal_reconnected_series(
                        rest=rest, writer=writer, inst_map={symbol: inst},
                        bar_limits={"1h": 50}, series_list=[key],
                        unhealed_series=unhealed, queue_new_closes=True,
                        on_new_closes=fresh.extend, on_error=errors.append,
                    )

                assert await heal() == 0 and unhealed == {key}
                assert errors == ["reconnect_heal"]
                assert await heal() == 3 and unhealed == {key}
                assert await heal() == 0 and unhealed == {key}
                assert await heal() == 50 and not unhealed
                assert fetch.call_args_list[1].kwargs["limit"] >= 36
                assert load_pending_evaluations(writer) == _test_backfill_bars(symbol, [58, 59])
                assert fresh == load_pending_evaluations(writer)
            finally:
                await rest.close()

    asyncio.run(run())


def test_backfill_accepts_younger_listing_without_prelisting_bars(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from unittest.mock import AsyncMock

    from pt_platform.collector.backfill import (
        BinanceRestBackfill,
        heal_reconnected_series,
        run_initial_backfill,
    )
    from pt_platform.storage.db import DBWriter

    async def run() -> None:
        inst = _futures_inst("YOUNG")
        symbol = inst.symbol
        key: tuple[str, Timeframe] = (symbol, "1h")
        unhealed: set[tuple[str, Timeframe]] = {key}
        end = 60 * TF_MS["1h"]
        bars = _test_backfill_bars(symbol, [58, 59])
        with DBWriter(tmp_path / "young.db") as writer:
            writer.init_schema(MARKET_SCHEMA_SQL)
            rest = BinanceRestBackfill()
            try:
                monkeypatch.setattr(rest, "fetch_klines_window", AsyncMock(return_value=(bars, 0)))
                monkeypatch.setattr(rest, "exchange_time", AsyncMock(return_value=end))
                written, failed = await run_initial_backfill(
                    rest=rest, writer=writer, instruments=[inst], timeframes=["1h"],
                    bar_limits={"1h": 50}, concurrency=1, ws_ready_ms=end,
                    stop_evt=asyncio.Event(),
                )
                assert written == 2 and not failed
                fresh: list[Candle] = []
                assert await heal_reconnected_series(
                    rest=rest, writer=writer, inst_map={symbol: inst},
                    bar_limits={"1h": 50}, series_list=[key], unhealed_series=unhealed,
                    queue_new_closes=True, on_new_closes=fresh.extend,
                ) == 2
                assert not unhealed and not fresh
            finally:
                await rest.close()

    asyncio.run(run())


def test_long_outage_fetches_incremental_window_without_full_reload(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from unittest.mock import AsyncMock

    from pt_platform.collector.backfill import BinanceRestBackfill, run_initial_backfill
    from pt_platform.storage.db import DBWriter

    async def run() -> None:
        inst = _futures_inst("OLD")
        symbol = inst.symbol
        end = 200 * TF_MS["1h"]
        # A 50-session outage is longer than the two-day gap probe but shorter
        # than the stored 100-bar series.
        with DBWriter(tmp_path / "outage.db") as writer:
            writer.init_schema(MARKET_SCHEMA_SQL)
            write_candles(writer, _test_backfill_bars(symbol, list(range(50, 150))))
            rest = BinanceRestBackfill()
            try:
                reply = AsyncMock(return_value=(
                    _test_backfill_bars(symbol, list(range(147, 200))), 0,
                ))
                monkeypatch.setattr(rest, "fetch_klines_window", reply)
                written, failed = await run_initial_backfill(
                    rest=rest, writer=writer, instruments=[inst], timeframes=["1h"],
                    bar_limits={"1h": 100}, concurrency=1, ws_ready_ms=end,
                    stop_evt=asyncio.Event(),
                )
                assert reply.call_args.kwargs["limit"] == 53
                assert written == 53 and not failed
            finally:
                await rest.close()

    asyncio.run(run())


def test_startup_does_not_skip_history_hole_older_than_two_day_probe(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from unittest.mock import AsyncMock

    from pt_platform.collector.backfill import BinanceRestBackfill, run_initial_backfill
    from pt_platform.storage.db import DBWriter

    async def run() -> None:
        inst = _futures_inst("X")
        symbol = inst.symbol
        end = 200 * TF_MS["1h"]
        with DBWriter(tmp_path / "older-hole.db") as writer:
            writer.init_schema(MARKET_SCHEMA_SQL)
            write_candles(writer, _test_backfill_bars(
                symbol, [i for i in range(99, 200) if i != 120],
            ))
            rest = BinanceRestBackfill()
            try:
                reply = AsyncMock(return_value=(
                    _test_backfill_bars(symbol, list(range(100, 200))), 0,
                ))
                monkeypatch.setattr(rest, "fetch_klines_window", reply)
                written, failed = await run_initial_backfill(
                    rest=rest, writer=writer, instruments=[inst], timeframes=["1h"],
                    bar_limits={"1h": 100}, concurrency=1, ws_ready_ms=end,
                    stop_evt=asyncio.Event(),
                )
                assert reply.await_count == 1 and written == 100 and not failed
                assert writer.fetchone(
                    "SELECT 1 FROM candles WHERE symbol=? AND open_ts=?",
                    (symbol, 120 * TF_MS["1h"]),
                ) is not None
            finally:
                await rest.close()

    asyncio.run(run())
