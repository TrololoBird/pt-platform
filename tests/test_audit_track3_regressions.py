"""Track 3 Red-Team regression tests: FIFO, collector recovery/sharding, and SQLite."""

from __future__ import annotations

import asyncio
from pathlib import Path
from unittest.mock import AsyncMock

import numpy as np
import pytest

from pt_platform.collector.backfill import (
    BinanceRestBackfill,
    _fetch_bingx_swap_symbols,
    _futures_by_base,
    fetch_bingx_catalogs,
    heal_reconnected_series,
)
from pt_platform.collector.binance_ws import BinanceMarketWS, build_market_streams, shard_streams
from pt_platform.collector.orderbook_worker import LocalOrderBook, OrderBookWorker
from pt_platform.collector.service import CollectorService
from pt_platform.config import DatabasePaths, PlatformConfig
from pt_platform.core.types import TF_MS, Candle, Instrument, OrderState, OrderStatus, Timeframe
from pt_platform.delivery.market_context import load_market_context
from pt_platform.execution.fifo import reconstruct_trades_pnl_from_fills
from pt_platform.execution.oms import OrderManagementSystem
from pt_platform.storage.db import DBWriter, ReadOnlyPool
from pt_platform.storage.execution_store import (
    ensure_execution_schema,
    insert_queued_order,
    record_closed_trade_conn,
    record_fill,
)
from pt_platform.storage.market_store import load_pending_evaluations, write_candles
from pt_platform.storage.schemas import (
    EXECUTION_SCHEMA_SQL,
    MARKET_SCHEMA_SQL,
    migrate_execution_schema,
    migrate_market_schema,
)
from pt_platform.storage.trade_journal import record_position_mark
from tests.test_wave4_oms_hardening import _StubGateway

M15 = TF_MS["15m"]


def _bar(symbol: str, idx: int, tf: Timeframe = "15m") -> Candle:
    step = TF_MS[tf]
    open_ts = idx * step
    return Candle(
        symbol, tf, open_ts, open_ts + step - 1, 100.0, 101.0, 99.0, 100.5, 10.0, 1000.0, 500.0, 5,
        True,
    )


def test_fifo_same_ms_synthetic_fill_id_short_and_inflight_and_vst_fees(tmp_path: Path) -> None:
    with DBWriter(tmp_path / "execution.db") as w:
        ensure_execution_schema(w)
        # 1. Same-ms SHORT ENTRY (SELL) and SL (BUY) where exit synthetic fill_id is shorter
        insert_queued_order(
            w,
            OrderState(
                client_order_id="pt_s1_entry",
                exchange_order_id="1001",
                plan_id="ps1",
                symbol="BTC/USDT:USDT",
                side="SELL",
                order_type="LIMIT",
                status=OrderStatus.FILLED,
                price=100.0,
                amount=1.0,
                filled=1.0,
                avg_price=100.0,
                sl_price=102.0,
                tp_price=92.0,
                created_at_ms=1000,
                updated_at_ms=1000,
                owner="BOT",
                role="ENTRY",
                account_id="a1",
                mode="VST",
            ),
        )
        record_fill(
            w,
            fill_id="1001:5000:SELL:BOTH:100.0:1.0:VST:0.05:1",
            client_order_id="pt_s1_entry",
            exchange_order_id="1001",
            symbol="BTC/USDT:USDT",
            side="SELL",
            price=100.0,
            amount=1.0,
            fee=0.05,
            fee_currency="VST",
            ts_ms=5000,
            account_id="a1",
            mode="VST",
        )
        record_fill(
            w,
            fill_id="1002:5000:BUY:BOTH:102.0:1.0:VST:0.05:1",
            client_order_id=None,
            exchange_order_id="1002",
            symbol="BTC/USDT:USDT",
            side="BUY",
            price=102.0,
            amount=1.0,
            fee=0.05,
            fee_currency="VST",
            ts_ms=5000,
            account_id="a1",
            mode="VST",
        )
        assert reconstruct_trades_pnl_from_fills(w, "BTC/USDT:USDT", account_id="a1") == 1
        row = w.fetchone("SELECT side, fee_total, fee_incomplete, net_pnl FROM trades_pnl")
        assert row is not None
        assert row["side"] == "SHORT"
        assert row["fee_incomplete"] == 0
        assert row["fee_total"] == pytest.approx(0.10)
        assert row["net_pnl"] == pytest.approx(-2.10)

        # 2. IN_FLIGHT BOT order with exchange_order_id=NULL matched via client_order_id
        insert_queued_order(
            w,
            OrderState(
                client_order_id="pt_inf_entry",
                exchange_order_id=None,
                plan_id="pinf",
                symbol="SOL/USDT:USDT",
                side="BUY",
                order_type="LIMIT",
                status=OrderStatus.IN_FLIGHT,
                price=100.0,
                amount=1.0,
                filled=0.0,
                avg_price=None,
                sl_price=95.0,
                tp_price=115.0,
                created_at_ms=1000,
                updated_at_ms=1000,
                owner="BOT",
                role="ENTRY",
                account_id="a1",
                mode="VST",
            ),
        )
        record_fill(
            w,
            fill_id="f_inf_1",
            client_order_id="pt_inf_entry",
            exchange_order_id="EX99",
            symbol="SOL/USDT:USDT",
            side="BUY",
            price=100.0,
            amount=1.0,
            fee=0.02,
            fee_currency="USDT",
            ts_ms=2000,
            account_id="a1",
            mode="VST",
        )
        # Zero-fee exit with empty currency must preserve USDT currency
        record_fill(
            w,
            fill_id="f_inf_2",
            client_order_id=None,
            exchange_order_id="EX100",
            symbol="SOL/USDT:USDT",
            side="SELL",
            price=110.0,
            amount=1.0,
            fee=0.0,
            fee_currency="",
            ts_ms=3000,
            account_id="a1",
            mode="VST",
        )
        # Non-finite fee and invalid side must be skipped safely
        record_fill(
            w,
            fill_id="f_inf_bad",
            client_order_id=None,
            exchange_order_id="EX101",
            symbol="SOL/USDT:USDT",
            side="INVALID",
            price=110.0,
            amount=1.0,
            fee=float("inf"),
            fee_currency="USDT",
            ts_ms=4000,
            account_id="a1",
            mode="VST",
        )
        assert reconstruct_trades_pnl_from_fills(w, "SOL/USDT:USDT", account_id="a1") == 1
        sol = w.fetchone(
            "SELECT fee_currency, fee_total, net_pnl FROM trades_pnl WHERE symbol='SOL/USDT:USDT'"
        )
        assert sol is not None
        assert sol["fee_currency"] == "USDT"
        assert sol["fee_total"] == pytest.approx(0.02)
        assert sol["net_pnl"] == pytest.approx(9.98)

        # Ownership check must also match IN_FLIGHT order
        gw = _StubGateway()
        gw.account_id = "a1"
        oms = OrderManagementSystem(writer=w, gateway=gw)
        net, entry_coid, mixed = oms._owned_remainder("SOL/USDT:USDT", "BOTH")
        assert (net, entry_coid, mixed) == (0, None, False)

        # 3. record_closed_trade_conn normalizes side="BUY" -> "LONG" for position_marks join
        with w.transaction() as conn:
            record_position_mark(conn, "a1", "VST", "ETH/USDT:USDT", "BOTH", "LONG", 150, 110.0)
            record_closed_trade_conn(
                conn,
                trade_id="t_buy",
                plan_id=None,
                symbol="ETH/USDT:USDT",
                side="BUY",
                entry_price=100.0,
                exit_price=105.0,
                amount=1.0,
                fee_total=0.0,
                opened_at_ms=100,
                closed_at_ms=200,
                account_id="a1",
                mode="VST",
            )
        eth = w.fetchone(
            "SELECT side, mfe_pct, excursion_samples FROM trades_pnl WHERE trade_id='t_buy'"
        )
        assert eth is not None
        assert eth["side"] == "LONG"
        assert eth["excursion_samples"] == 1
        assert eth["mfe_pct"] == pytest.approx(10.0)


def test_reconnect_heal_queues_missed_bar_even_after_newer_live_bar_flushed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def run() -> None:
        sym = "BTC/USDT:USDT"
        inst = Instrument(
            sym, "BTCUSDT", "BTC", "USDT", 0.1, 0.001, 0.001, 5.0, 1, 3, 1e9, True, True, 1000
        )
        with DBWriter(tmp_path / "market.db") as writer:
            writer.init_schema(MARKET_SCHEMA_SQL)
            write_candles(writer, [_bar(sym, i) for i in range(10)])
            # Disconnect happened at watermark bar 9; live bar 11 flushes before heal runs!
            write_candles(writer, [_bar(sym, 11)], queue_evaluation=True)
            rest = BinanceRestBackfill()
            try:
                monkeypatch.setattr(rest, "exchange_time", AsyncMock(return_value=12 * M15))
                monkeypatch.setattr(
                    rest,
                    "fetch_klines_window",
                    AsyncMock(return_value=([_bar(sym, i) for i in range(12)], 0)),
                )
                fresh: list[Candle] = []
                unhealed: set[tuple[str, Timeframe]] = {(sym, "15m")}
                await heal_reconnected_series(
                    rest=rest,
                    writer=writer,
                    inst_map={sym: inst},
                    bar_limits={"15m": 20},
                    series_list=[(sym, "15m")],
                    unhealed_series=unhealed,
                    queue_new_closes=True,
                    on_new_closes=fresh.extend,
                    queue_after_ts={(sym, "15m"): 9 * M15},
                )
                assert not unhealed
                assert [c.open_ts for c in fresh] == [10 * M15]
                pending_ts = sorted(c.open_ts for c in load_pending_evaluations(writer))
                assert pending_ts == [10 * M15, 11 * M15]
            finally:
                await rest.close()

    asyncio.run(run())


def test_shard_streams_keeps_all_timeframes_of_symbol_on_same_shard(tmp_path: Path) -> None:
    ex_ids = [f"SYM{i}USDT" for i in range(500)]
    tfs: tuple[Timeframe, ...] = ("5m", "15m", "30m", "1h", "4h", "1d")
    shards = shard_streams(build_market_streams(ex_ids, tfs), max_per_shard=180)
    assert all(len(s) <= 180 for s in shards)
    sym_to_shards: dict[str, set[int]] = {}
    for idx, shard in enumerate(shards):
        for stream in shard:
            if "@kline_" in stream:
                sym = stream.split("@kline_", 1)[0]
                sym_to_shards.setdefault(sym, set()).add(idx)
    assert all(len(v) == 1 for v in sym_to_shards.values())

    # _eval_chunk_sync must block 15m when 1h is unhealed
    dbs = DatabasePaths(tmp_path / "market.db", tmp_path / "exec.db", tmp_path / "delivery.db")
    cfg = PlatformConfig(base_dir=tmp_path, dbs=dbs)
    svc = CollectorService(cfg)
    try:
        bar_15m = _bar("BTC/USDT:USDT", 10, "15m")
        _, _, ok_bars, _ = svc._eval_chunk_sync([bar_15m], {("BTC/USDT:USDT", "1h")})
        assert ok_bars == []
    finally:
        svc._writer.close()


def test_bingx_empty_catalog_preserves_cached_flags(monkeypatch: pytest.MonkeyPatch) -> None:
    class _EmptyEx:
        def set_sandbox_mode(self, _flag: bool) -> None:
            pass

        async def load_markets(self) -> dict[str, object]:
            return {}

        async def close(self) -> None:
            pass

    monkeypatch.setattr("pt_platform.collector.backfill.ccxt_async.bingx", lambda _cfg: _EmptyEx())
    with pytest.raises(RuntimeError, match="Empty BingX swap catalog"):
        asyncio.run(_fetch_bingx_swap_symbols(sandbox=True))
    live, vst, _ = asyncio.run(fetch_bingx_catalogs())
    assert live is None and vst is None


def test_spot_to_futures_1000_prefix_lookup_in_market_context(tmp_path: Path) -> None:
    pepe_fut = Instrument(
        "1000PEPE/USDT:USDT", "1000PEPEUSDT", "1000PEPE", "USDT", 1e-6, 1.0, 1.0, 5.0, 6, 0, 1e9,
        True, True, 1000,
    )
    baby_fut = Instrument(
        "1MBABYDOGE/USDT:USDT", "1MBABYDOGEUSDT", "1MBABYDOGE", "USDT", 1e-6, 1.0, 1.0, 5.0, 6, 0,
        1e8, True, True, 1000,
    )
    by_base = _futures_by_base([pepe_fut, baby_fut])
    assert by_base["PEPE"] == "1000PEPE/USDT:USDT"
    assert by_base["BABYDOGE"] == "1MBABYDOGE/USDT:USDT"

    db_path = tmp_path / "market.db"
    with DBWriter(db_path) as w:
        w.init_schema(MARKET_SCHEMA_SQL)
        w.execute(
            """INSERT INTO spot_instruments VALUES
               ('PEPE/USDT', 'PEPEUSDT', 'PEPE', 'USDT', '1000PEPE/USDT:USDT', 1, 1000)"""
        )
        w.execute(
            """INSERT INTO instruments (symbol, exchange_id, base, quote, tick_size, step_size,
               min_qty, min_notional, price_precision, amount_precision, volume_24h_usdt,
               tradable_on_bingx, tradable_on_bingx_live, tradable_on_bingx_vst, is_active,
               updated_at_ms)
               VALUES ('1000PEPE/USDT:USDT', '1000PEPEUSDT', '1000PEPE', 'USDT', 1e-6, 1, 1, 5,
               6, 0, 5e8, 1, 1, 1, 1, 1000)"""
        )
        w.execute(
            """INSERT INTO latest_quotes VALUES
               ('1000PEPE/USDT:USDT', 0.01, 5.0, 5e8, 1000, 0.01, 0.01, 0.0001, 2000, 1000,
               1000.0, 10.0, 1000)"""
        )
    with ReadOnlyPool(db_path) as pool:
        ctx = load_market_context(pool, "PEPE/USDT")
        assert ctx.tradable_on_bingx_vst is True
        assert ctx.last_price == 0.01
        assert ctx.volume_24h_usdt == 5e8


def test_legacy_market_migration_without_meta_json_and_legacy_execution_with_nulls(
    tmp_path: Path,
) -> None:
    mkt = tmp_path / "market.db"
    with DBWriter(mkt) as w:
        w.execute("PRAGMA user_version = 1")
        w.execute(
            """CREATE TABLE trade_plans (
               plan_id TEXT PRIMARY KEY, symbol TEXT NOT NULL, tf TEXT NOT NULL,
               strategy TEXT NOT NULL, strategy_bar_ts INTEGER NOT NULL, direction TEXT NOT NULL,
               entry_mode TEXT NOT NULL, entry_price REAL NOT NULL, sl_price REAL NOT NULL,
               tp_price REAL NOT NULL, created_at_ms INTEGER NOT NULL,
               expires_at_ms INTEGER NOT NULL, risk_scale REAL NOT NULL, reason TEXT NOT NULL)"""
        )
        w.init_schema(MARKET_SCHEMA_SQL, migrate_fn=migrate_market_schema)
        chk = w.fetchone("PRAGMA integrity_check")
        assert chk is not None and chk[0] == "ok"
        assert w.fetchone(
            "SELECT 1 FROM sqlite_master WHERE type='index' AND name='idx_profile_zone'"
        ) is not None

    exe = tmp_path / "execution.db"
    with DBWriter(exe) as w:
        w.execute("PRAGMA user_version = 1")
        w.execute(
            """CREATE TABLE orders (
               client_order_id TEXT PRIMARY KEY, symbol TEXT, side TEXT, order_type TEXT,
               status TEXT, amount REAL, owner TEXT, position_side TEXT,
               created_at_ms INT, updated_at_ms INT)"""
        )
        w.execute(
            "INSERT INTO orders VALUES ('o1','BTC','BUY','LIMIT','FILLED',1,NULL,NULL,10,20)"
        )
        w.init_schema(EXECUTION_SCHEMA_SQL, migrate_fn=migrate_execution_schema)
        sv1 = int(w.execute("PRAGMA schema_version").fetchone()[0])
        w.init_schema(EXECUTION_SCHEMA_SQL, migrate_fn=migrate_execution_schema)
        sv2 = int(w.execute("PRAGMA schema_version").fetchone()[0])
        assert sv1 == sv2


def test_hot_queries_use_indexes_zero_scan(tmp_path: Path) -> None:
    mkt = tmp_path / "market.db"
    with DBWriter(mkt) as w:
        w.init_schema(MARKET_SCHEMA_SQL, migrate_fn=migrate_market_schema)
        for sql, params in (
            ("DELETE FROM force_orders WHERE ts_ms < ?", (100,)),
            ("DELETE FROM htf_cache WHERE close_ms < ?", (100,)),
            ("DELETE FROM decision_traces WHERE evaluated_at_ms < ?", (100,)),
        ):
            steps = [r["detail"] for r in w.fetchall("EXPLAIN QUERY PLAN " + sql, params)]
            assert any("SEARCH " in s for s in steps), (sql, steps)
            assert not any(s.startswith("SCAN ") for s in steps), (sql, steps)

    exe = tmp_path / "execution.db"
    with DBWriter(exe) as w:
        ensure_execution_schema(w)
        steps = [
            r["detail"]
            for r in w.fetchall(
                "EXPLAIN QUERY PLAN SELECT * FROM orders WHERE account_id=? AND mode=? "
                "AND plan_id=?",
                ("a", "VST", "p"),
            )
        ]
        assert any("SEARCH " in s for s in steps), steps
        assert not any(s.startswith("SCAN ") for s in steps), steps


def test_binance_ws_rejects_unaligned_or_nonfinite_kline_and_ob_worker_rejects_bool_st() -> None:
    closed: list[Candle] = []
    ws = BinanceMarketWS(
        ws_url="wss://example.invalid",
        exchange_id_to_symbol={"BTCUSDT": "BTC/USDT:USDT"},
        timeframes=("15m",),
        on_closed_candle=closed.append,
        on_ticker_update=lambda _t: None,
        on_force_order=lambda _f: None,
    )
    # Unaligned open_ts + NaN close + missing keys must never crash or emit
    for bad_k in (
        {"s": "BTCUSDT", "i": "15m", "x": True, "t": 123, "T": 123 + M15 - 1,
         "o": "100", "h": "101", "l": "99", "c": "100", "v": "1", "q": "1", "Q": "1", "n": 1},
        {"s": "BTCUSDT", "i": "15m", "x": True, "t": M15, "T": 2 * M15 - 1,
         "o": "100", "h": "101", "l": "99", "c": str(np.nan), "v": "1", "q": "1", "Q": "1", "n": 1},
        {"s": "BTCUSDT", "i": "15m", "x": True},
    ):
        ws._dispatch_event({"e": "kline", "E": 2 * M15, "k": bad_k})
    assert closed == []

    # OrderBookWorker must reject boolean st=True
    worker = OrderBookWorker(ws_public_url="wss://a", ws_market_url="wss://b")
    worker._books = {"BTCUSDT": LocalOrderBook("BTCUSDT")}
    worker._handle_payload(0, {"e": "bookTicker", "s": "BTCUSDT", "st": True, "b": "1", "a": "2"})
    assert worker._last_book_ticker_ms == 0
