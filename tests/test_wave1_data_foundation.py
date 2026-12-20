"""Wave 1 tests: D1 atomic trace/batch dedup, D3 latest_quotes/SHORT freshness, D4 L2 sync, A2."""

from __future__ import annotations

import asyncio
import time
from pathlib import Path

import numpy as np

from pt_platform.collector.orderbook_worker import DepthDelta, LocalOrderBook
from pt_platform.collector.service import CollectorService
from pt_platform.config import DatabasePaths, PlatformConfig
from pt_platform.core.types import (
    TF_MS,
    Candle,
    DecisionTraceRecord,
    Instrument,
    MarketSnapshot,
    OiFundingPoint,
    TickerSnapshot,
    TradePlan,
)
from pt_platform.delivery.decision_trace import load_market_context
from pt_platform.indicators.common import OHLCVArrays
from pt_platform.storage.db import DBWriter, ReadOnlyPool
from pt_platform.storage.market_store import (
    load_decision_trace_by_bar,
    write_decision_trace,
    write_instruments,
    write_latest_quotes_tickers,
    write_oi_funding,
    write_trade_plan_and_alert,
)
from pt_platform.storage.schemas import MARKET_SCHEMA_SQL, migrate_market_schema


def test_d1_plan_formed_trace_cannot_be_overwritten(tmp_path: Path) -> None:
    db_path = tmp_path / "market.db"
    writer = DBWriter(db_path)
    try:
        writer.init_schema(MARKET_SCHEMA_SQL, migrate_fn=migrate_market_schema)
        bar_open = 1_700_000_000_000
        bar_close = bar_open + TF_MS["15m"] - 1
        trace_id = DecisionTraceRecord.make_trace_id(
            symbol="BTC/USDT:USDT", market="futures", tf="15m", bar_open_ts=bar_open
        )
        plan = TradePlan(
            plan_id=TradePlan.make_plan_id(
                symbol="BTC/USDT:USDT",
                tf="15m",
                strategy="profile_strategy",
                strategy_bar_ts=bar_open,
                direction="LONG",
            ),
            symbol="BTC/USDT:USDT",
            tf="15m",
            strategy="profile_strategy",
            strategy_bar_ts=bar_open,
            direction="LONG",
            entry_mode="POST_ONLY",
            entry_price=50000.0,
            sl_price=49000.0,
            tp_price=52500.0,
            created_at_ms=bar_close + 500,
            expires_at_ms=bar_close + 1_200_000,
            risk_scale=1.0,
            reason="test",
        )
        plan_trace = DecisionTraceRecord(
            trace_id=trace_id,
            symbol="BTC/USDT:USDT",
            market="futures",
            tf="15m",
            bar_open_ts=bar_open,
            bar_close_ts=bar_close,
            evaluated_at_ms=bar_close + 500,
            verdict="PLAN_FORMED",
            plan_id=plan.plan_id,
            expires_at_ms=plan.expires_at_ms,
            observations_json="[]",
            reasons_json="[]",
            metrics_json="{}",
        )
        p_ok, a_ok = write_trade_plan_and_alert(
            writer,
            plan,
            alert_id="alert_1",
            module="signals",
            severity="P1",
            title="Test",
            body="Test",
            payload_json="{}",
            bar_ts=bar_open,
            created_at_ms=bar_close + 500,
            trace=plan_trace,
        )
        assert p_ok is True
        assert a_ok is True

        # Duplicate publish must not insert a second alert or clobber trace
        p_ok2, a_ok2 = write_trade_plan_and_alert(
            writer,
            plan,
            alert_id="alert_2",
            module="signals",
            severity="P1",
            title="Test",
            body="Test",
            payload_json="{}",
            bar_ts=bar_open,
            created_at_ms=bar_close + 600,
            trace=plan_trace,
        )
        assert p_ok2 is False
        assert a_ok2 is False

        # Re-evaluating the same bar with COOLDOWN must NOT overwrite PLAN_FORMED
        cooldown_trace = DecisionTraceRecord(
            trace_id=trace_id,
            symbol="BTC/USDT:USDT",
            market="futures",
            tf="15m",
            bar_open_ts=bar_open,
            bar_close_ts=bar_close,
            evaluated_at_ms=bar_close + 1000,
            verdict="COOLDOWN",
            plan_id=None,
            expires_at_ms=0,
            observations_json="[]",
            reasons_json='[{"code":"COOLDOWN","count":1}]',
            metrics_json="{}",
        )
        write_decision_trace(writer, cooldown_trace)
        row = load_decision_trace_by_bar(writer, "BTC/USDT:USDT", "futures", "15m", bar_open)
        assert row is not None
        assert str(row["verdict"]) == "PLAN_FORMED"
        assert str(row["plan_id"]) == plan.plan_id
    finally:
        writer.close()


def test_d1_batch_dedup_keeps_distinct_open_ts_and_tracks_failed_eval(tmp_path: Path) -> None:
    cfg = PlatformConfig(
        base_dir=tmp_path,
        dbs=DatabasePaths(
            market_db=tmp_path / "market.db",
            execution_db=tmp_path / "execution.db",
            delivery_db=tmp_path / "delivery.db",
        ),
    )
    svc = CollectorService(cfg)
    svc._writer.init_schema(MARKET_SCHEMA_SQL, migrate_fn=migrate_market_schema)
    svc._backfill_complete = True
    try:
        t1 = 1_700_000_000_000
        t2 = t1 + TF_MS["15m"]
        c1 = Candle("BTC/USDT:USDT", "15m", t1, t1 + TF_MS["15m"] - 1, 1, 2, 0.5, 1.5, 10, 15, 8, 5)
        c1_dup = Candle(
            "BTC/USDT:USDT", "15m", t1, t1 + TF_MS["15m"] - 1, 1, 2, 0.5, 1.5, 10, 15, 8, 5
        )
        c2 = Candle("BTC/USDT:USDT", "15m", t2, t2 + TF_MS["15m"] - 1, 1.5, 2.5, 1, 2, 12, 20, 9, 6)

        seen_bars: list[int] = []

        def _fake_eval(c: Candle, _now_ms: int, _max_age: int) -> tuple[int, int]:
            seen_bars.append(c.open_ts)
            if c.open_ts == t2:
                raise RuntimeError("boom on second bar")
            return 0, 0

        svc._evaluate_single_bar_sync = _fake_eval  # type: ignore[method-assign]
        svc._live_candles.extend([c2, c1, c1_dup])

        asyncio.run(svc._flush_pending_writes())
        asyncio.run(svc._recover_evaluations())
        asyncio.run(svc._drain_evaluations())

        # Both distinct open_ts evaluated in ascending order; duplicate of t1 skipped
        assert seen_bars == [t1, t2]
        # tf_last_close_ms advanced only to c1.close_ts, NOT c2.close_ts which failed
        assert svc._tf_last_close_ms.get("15m") == c1.close_ts
        assert ("BTC/USDT:USDT", "15m", t2) in svc._incomplete_eval_bars
        assert svc._tf_batch_state["15m"]["tf_batch_gen"] == 1
    finally:
        svc._writer.close()


def test_d3_latest_quotes_separate_clocks_and_short_freshness_gate(tmp_path: Path) -> None:
    db_path = tmp_path / "market.db"
    writer = DBWriter(db_path)
    try:
        writer.init_schema(MARKET_SCHEMA_SQL, migrate_fn=migrate_market_schema)
        now_ms = int(time.time() * 1000)
        stale_ts = now_ms - 900_000  # 15 min old (> 600s)

        write_instruments(
            writer,
            [
                Instrument(
                    symbol="UNI/USDT:USDT",
                    exchange_id="UNIUSDT",
                    base="UNI",
                    quote="USDT",
                    tick_size=0.001,
                    step_size=1.0,
                    min_qty=1.0,
                    min_notional=5.0,
                    price_precision=3,
                    amount_precision=0,
                    volume_24h_usdt=100_000_000.0,
                    tradable_on_bingx=True,
                    is_active=True,
                    updated_at_ms=stale_ts,
                    tradable_on_bingx_vst=True,
                )
            ],
        )

        # Write stale ticker (> 600s) + fresh OI -> SHORT must be BLOCKED due to STALE_VOLUME
        write_latest_quotes_tickers(
            writer,
            [
                TickerSnapshot(
                    symbol="UNI/USDT:USDT",
                    ts_ms=stale_ts,
                    last_price=4.5,
                    mark_price=4.5,
                    index_price=4.5,
                    funding_rate=0.0001,
                    next_funding_ts=now_ms + 3_600_000,
                    volume_24h_usdt=80_000_000.0,
                    price_change_pct_24h=-2.5,
                    ts_ticker_ms=stale_ts,
                    ts_mark_ms=stale_ts,
                )
            ],
        )
        write_oi_funding(
            writer,
            [
                OiFundingPoint(
                    symbol="UNI/USDT:USDT",
                    ts_ms=now_ms,
                    open_interest=5_000_000.0,
                    open_interest_usdt=22_500_000.0,
                    funding_rate=0.0001,
                    mark_price=4.51,
                    index_price=4.51,
                    next_funding_ts=now_ms + 3_600_000,
                )
            ],
        )

        with ReadOnlyPool(db_path, pool_size=1) as pool:
            ctx_stale = load_market_context(pool, "UNI/USDT:USDT")
            assert ctx_stale.volume_fresh is False
            assert ctx_stale.short_allowed is False
            assert ctx_stale.short_block_reason == "STALE_VOLUME"
            assert ctx_stale.ts_ticker_ms == stale_ts
            assert ctx_stale.ts_oi_ms == now_ms

            # Now update with a fresh ticker -> SHORT becomes allowed
            write_latest_quotes_tickers(
                writer,
                [
                    TickerSnapshot(
                        symbol="UNI/USDT:USDT",
                        ts_ms=now_ms,
                        last_price=4.52,
                        mark_price=4.52,
                        index_price=4.52,
                        funding_rate=0.0001,
                        next_funding_ts=now_ms + 3_600_000,
                        volume_24h_usdt=85_000_000.0,
                        price_change_pct_24h=-1.2,
                        ts_ticker_ms=now_ms,
                        ts_mark_ms=now_ms,
                    )
                ],
            )
            ctx_fresh = load_market_context(pool, "UNI/USDT:USDT")
            assert ctx_fresh.volume_fresh is True
            assert ctx_fresh.short_allowed is True
            assert ctx_fresh.short_block_reason == ""
            assert ctx_fresh.last_price == 4.52
            assert ctx_fresh.price_change_pct_24h == -1.2
            writer.execute("UPDATE latest_quotes SET volume_24h_usdt = NULL")
            assert not load_market_context(pool, "UNI/USDT:USDT").short_allowed
    finally:
        writer.close()


def test_d4_local_orderbook_binance_futures_exact_sync_rules() -> None:
    # 1. Empty buffer after snapshot must NOT set synced=True until bridging delta arrives
    book = LocalOrderBook("BTCUSDT")
    ok = book.apply_snapshot(last_update_id=100, bids=[(100.0, 2.0)], asks=[(101.0, 3.0)])
    assert ok is True
    assert book.synced is False

    # Drop event with u < 100
    assert book.on_ws_delta(DepthDelta(first_u=90, final_u=99, prev_u=89, bids=(), asks=()))
    assert book.synced is False

    # Bridging event with U <= 100 <= u (including exact u == 100) establishes sync
    assert book.on_ws_delta(
        DepthDelta(first_u=98, final_u=100, prev_u=97, bids=((100.0, 4.0),), asks=())
    )
    assert book.synced is True
    assert book.last_update_id == 100

    # 2. Buffered event with U == lastUpdateId + 1 (no overlap with L) must fail sync & resync
    book2 = LocalOrderBook("ETHUSDT")
    assert book2.on_ws_delta(
        DepthDelta(first_u=101, final_u=105, prev_u=100, bids=((2000.0, 1.0),), asks=())
    )
    ok2 = book2.apply_snapshot(last_update_id=100, bids=[(2000.0, 1.0)], asks=[(2001.0, 1.0)])
    assert ok2 is False
    assert book2.synced is False
    assert book2.resync_count == 1


def test_a2_ohlcv_from_snapshot_factory() -> None:
    n = 5
    arr = np.arange(1, n + 1, dtype=np.float64)
    ts = np.arange(n, dtype=np.int64) * 60_000
    snap = MarketSnapshot(
        symbol="BTC/USDT",
        tf="1d",
        open_ts=ts,
        close_ts=ts + 59_999,
        open=arr,
        high=arr + 1.0,
        low=arr - 0.5,
        close=arr + 0.2,
        volume=arr * 10.0,
        quote_volume=arr * 100.0,
        taker_buy_quote_volume=arr * 55.0,
        oi_value=np.full(n, np.nan, dtype=np.float64),
        oi_ts_ms=np.zeros(n, dtype=np.int64),
        oi_valid=np.zeros(n, dtype=np.bool_),
    )
    ohlcv = OHLCVArrays.from_snapshot(snap, include_oi=True)
    assert ohlcv.open_interest is None
    assert len(ohlcv) == n
    assert ohlcv.close_ts is not None
    assert np.array_equal(ohlcv.close_ts, snap.close_ts)
