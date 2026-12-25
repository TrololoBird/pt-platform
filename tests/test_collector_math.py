"""Unit tests for Stage 1 collector math: WS sharding, gap detection, and rolling window pruning."""

from __future__ import annotations

from pathlib import Path

import pytest

from pt_platform.collector.backfill import detect_candle_gaps
from pt_platform.collector.binance_ws import build_market_streams, shard_streams
from pt_platform.core.types import COLLECTOR_TFS, TF_MS
from pt_platform.storage.db import DBWriter
from pt_platform.storage.market_store import (
    prune_auxiliary_tables,
    prune_candles_window,
    write_collector_health,
)
from pt_platform.storage.schemas import MARKET_SCHEMA_SQL


def test_stream_building_and_sharding_limits() -> None:
    exchange_ids = [f"COIN{i}USDT" for i in range(400)]
    streams = build_market_streams(exchange_ids, COLLECTOR_TFS)

    assert len(streams) == 3 + 400 * len(COLLECTOR_TFS)
    assert "!ticker@arr" in streams
    assert "!markPrice@arr" in streams
    assert "!forceOrder@arr" in streams
    assert all("@aggtrade" not in s.lower() and "@depth" not in s.lower() for s in streams)

    shards = shard_streams(streams, max_per_shard=180)
    assert len(shards) == 14
    assert all(1 <= len(shard) <= 180 for shard in shards)
    flattened = [s for shard in shards for s in shard]
    assert flattened == streams


def test_sharding_rejects_forbidden_layer_a_streams_and_bad_limits() -> None:
    with pytest.raises(ValueError, match="Forbidden Layer A stream"):
        shard_streams(["btcusdt@kline_5m", "btcusdt@aggTrade"], max_per_shard=150)

    with pytest.raises(ValueError, match="Forbidden Layer A stream"):
        shard_streams(["btcusdt@depth20@100ms"], max_per_shard=150)

    with pytest.raises(ValueError, match="max_per_shard"):
        shard_streams(["btcusdt@kline_5m"], max_per_shard=201)

    with pytest.raises(ValueError, match="max_per_shard"):
        shard_streams(["btcusdt@kline_5m"], max_per_shard=0)


def test_detect_candle_gaps_exact_and_missing_bars() -> None:
    tf_ms = TF_MS["5m"]
    base = 1_700_000_000_000
    contiguous = [base + i * tf_ms for i in range(20)]
    assert detect_candle_gaps(contiguous, tf_ms) == []

    # Remove bar 5 and bars 12..13 -> two gaps
    with_gaps = [ts for i, ts in enumerate(contiguous) if i not in (5, 12, 13)]
    gaps = detect_candle_gaps(list(reversed(with_gaps)), tf_ms)
    assert gaps == [
        (base + 4 * tf_ms, base + 6 * tf_ms),
        (base + 11 * tf_ms, base + 14 * tf_ms),
    ]

    with pytest.raises(ValueError, match="tf_ms"):
        detect_candle_gaps(contiguous, 0)


def test_sqlite_window_pruning_and_wal_checkpoint(tmp_path: Path) -> None:
    db_path = tmp_path / "market.db"
    with DBWriter(db_path) as writer:
        writer.init_schema(MARKET_SCHEMA_SQL)
        rows = []
        for sym in ("BTC/USDT:USDT", "ETH/USDT:USDT"):
            for i in range(12):
                open_ts = 1_700_000_000_000 + i * TF_MS["5m"]
                rows.append(
                    (
                        sym,
                        "5m",
                        open_ts,
                        open_ts + TF_MS["5m"] - 1,
                        100.0,
                        101.0,
                        99.0,
                        100.5,
                        10.0,
                        1005.0,
                        600.0,
                        42,
                    )
                )
            for i in range(8):
                open_ts = 1_700_000_000_000 + i * TF_MS["1h"]
                rows.append(
                    (
                        sym,
                        "1h",
                        open_ts,
                        open_ts + TF_MS["1h"] - 1,
                        100.0,
                        101.0,
                        99.0,
                        100.5,
                        10.0,
                        1005.0,
                        600.0,
                        42,
                    )
                )

        with writer.transaction() as conn:
            conn.executemany(
                """
                INSERT INTO candles (
                    symbol, tf, open_ts, close_ts, open, high, low, close,
                    volume, quote_volume, taker_buy_quote_volume, trades_count
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                """,
                rows,
            )

        deleted = prune_candles_window(writer, {"5m": 5, "1h": 3})
        # 2 symbols * ((12 - 5) + (8 - 3)) = 2 * 12 = 24 rows deleted
        assert deleted == 24

        btc_5m = writer.fetchall(
            "SELECT open_ts FROM candles WHERE symbol = ? AND tf = ? ORDER BY open_ts ASC;",
            ("BTC/USDT:USDT", "5m"),
        )
        assert [int(r["open_ts"]) for r in btc_5m] == [
            1_700_000_000_000 + i * TF_MS["5m"] for i in range(7, 12)
        ]

        eth_1h = writer.fetchall(
            "SELECT open_ts FROM candles WHERE symbol = ? AND tf = ? ORDER BY open_ts ASC;",
            ("ETH/USDT:USDT", "1h"),
        )
        assert [int(r["open_ts"]) for r in eth_1h] == [
            1_700_000_000_000 + i * TF_MS["1h"] for i in range(5, 8)
        ]

        _aux_del, ckpt = prune_auxiliary_tables(writer, 1_700_000_000_000)
        assert len(ckpt) == 3
        assert all(isinstance(v, int) for v in ckpt)
        write_collector_health(
            writer,
            {
                "symbols_total": 2,
                "symbols_bingx": 2,
                "symbols_bingx_vst": 2,
                "ws_shards_connected": 1,
                "ws_shards_total": 1,
                "ws_reconnects": 0,
                "candles_written": 20,
                "force_orders_written": 0,
                "force_orders_dropped": 0,
                "oi_points_written": 0,
                "oi_errors": 0,
                "cpu_pct": 1.2,
                "loop_lag_p95_ms": 0.5,
                "loop_lag_max_ms": 1.1,
                "gc_pause_max_ms": 0.4,
                "last_exchange_event_ms": 1_700_000_000_000,
                "backfill_complete": True,
                "degraded": False,
                "degraded_reasons": [],
                "wal_busy": ckpt[0],
                "wal_log": ckpt[1],
                "wal_checkpointed": ckpt[2],
                "runtime_errors": {},
                "channel_ages_ms": {"kline": 100, "ticker": 200},
                "orderbook_status": {"ws_acked": True},
                "spot_1d_ready": True,
                "spot_symbols_total": 2,
                "tf_last_close_ms": {"15m": 1_700_000_000_000},
            },
            updated_at_ms=1_700_000_001_000,
        )
        row = writer.fetchone("SELECT * FROM collector_health WHERE id = 1;")
        assert row is not None
        assert int(row["symbols_total"]) == 2
        assert float(row["loop_lag_max_ms"]) == 1.1


def test_market_snapshot_oi_mask_and_context_merge(tmp_path: Path) -> None:
    import numpy as np

    from pt_platform.core.types import Candle, Instrument, OiFundingPoint, TickerSnapshot
    from pt_platform.storage.market_store import (
        load_market_snapshot,
        write_candles,
        write_instruments,
        write_oi_funding,
        write_ticker_snapshots,
    )

    db_path = tmp_path / "market.db"
    with DBWriter(db_path) as writer:
        writer.init_schema(MARKET_SCHEMA_SQL)
        base = 1_700_000_000_000
        tf_ms = TF_MS["1h"]

        # Atomic deactivation of removed instruments
        inst_a = Instrument(
            symbol="BTC/USDT:USDT", exchange_id="BTCUSDT", base="BTC", quote="USDT",
            tick_size=0.1, step_size=0.001, min_qty=0.001, min_notional=5.0,
            price_precision=1, amount_precision=3, volume_24h_usdt=1e9,
            tradable_on_bingx=True, tradable_on_bingx_live=True, tradable_on_bingx_vst=True,
            bingx_checked_ms=base, is_active=True, updated_at_ms=base,
        )
        inst_b = Instrument(
            symbol="OLD/USDT:USDT", exchange_id="OLDUSDT", base="OLD", quote="USDT",
            tick_size=0.01, step_size=1.0, min_qty=1.0, min_notional=5.0,
            price_precision=2, amount_precision=0, volume_24h_usdt=1e6,
            tradable_on_bingx=False, is_active=True, updated_at_ms=base,
        )
        write_instruments(writer, [inst_a, inst_b])
        write_instruments(writer, [inst_a])
        row_old = writer.fetchone(
            "SELECT is_active FROM instruments WHERE symbol = 'OLD/USDT:USDT';"
        )
        assert row_old is not None and int(row_old["is_active"]) == 0

        # Non-clobbering market_context merge on same (symbol, ts_ms)
        ts_bar2_close = base + 3 * tf_ms - 1
        write_ticker_snapshots(
            writer,
            [
                TickerSnapshot(
                    symbol="BTC/USDT:USDT", ts_ms=ts_bar2_close, last_price=102.0,
                    mark_price=102.1, index_price=102.0, funding_rate=0.0001,
                    next_funding_ts=base + 8 * tf_ms, volume_24h_usdt=5e8,
                    price_change_pct_24h=1.5, ts_ticker_ms=ts_bar2_close, ts_mark_ms=ts_bar2_close,
                )
            ],
        )
        write_oi_funding(
            writer,
            [
                OiFundingPoint(
                    symbol="BTC/USDT:USDT", ts_ms=ts_bar2_close,
                    open_interest=12345.0, open_interest_usdt=1_259_190.0,
                    funding_rate=0.0001, mark_price=102.1, index_price=102.0,
                    next_funding_ts=base + 8 * tf_ms,
                )
            ],
        )
        mc = writer.fetchone(
            "SELECT last_price, open_interest, volume_24h_usdt FROM market_context "
            "WHERE symbol = 'BTC/USDT:USDT' AND ts_ms = ?;",
            (ts_bar2_close,),
        )
        assert mc is not None
        assert float(mc["last_price"]) == 102.0
        assert float(mc["open_interest"]) == 12345.0
        assert float(mc["volume_24h_usdt"]) == 5e8

        # MarketSnapshot OI validity mask: bar 0 & 1 have NO OI (NaN, valid=False), bar 2 has OI
        candles = [
            Candle(
                symbol="BTC/USDT:USDT", tf="1h",
                open_ts=base + i * tf_ms, close_ts=base + (i + 1) * tf_ms - 1,
                open=100.0 + i, high=101.0 + i, low=99.0 + i, close=100.5 + i,
                volume=10.0, quote_volume=1000.0, taker_buy_quote_volume=550.0, trades_count=20,
            )
            for i in range(3)
        ]
        write_candles(writer, candles)
        snap = load_market_snapshot(writer, "BTC/USDT:USDT", "1h", limit=10)
        assert snap is not None
        assert snap.n_bars == 3
        assert list(snap.oi_valid) == [False, False, True]
        assert np.isnan(snap.oi_value[0]) and np.isnan(snap.oi_value[1])
        assert float(snap.oi_value[2]) == 12345.0
        assert snap.oi_available is True


def test_orderbook_spoof_tracker_absolute_tick_identity() -> None:
    from pt_platform.collector.orderbook_worker import OrderBookSpoofTracker

    tracker = OrderBookSpoofTracker(tick_size=0.1)
    # Wall at 100.0 observed at t=0 and t=35 -> lifetime 35s
    lt0, _ = tracker.observe(side="BID", price=100.0, notional_usdt=500_000.0, now_s=100.0)
    assert lt0 == 0.0
    lt1, _ = tracker.observe(side="BID", price=100.0, notional_usdt=500_000.0, now_s=110.0)
    assert lt1 == 10.0
    # Different absolute price 100.5 must NOT inherit wall age from 100.0
    lt_other, _ = tracker.observe(side="BID", price=100.5, notional_usdt=500_000.0, now_s=110.0)
    assert lt_other == 0.0
    # Disappearance without aggTrade fill increments cancel_events
    tracker.mark_absent_and_prune({("BID", round(100.5 / 0.1))}, now_s=112.0)
    _, c2f = tracker.observe(side="BID", price=100.0, notional_usdt=500_000.0, now_s=114.0)
    assert c2f >= 1.0
    tracker.reset()
    lt_reset, _ = tracker.observe(side="BID", price=100.0, notional_usdt=500_000.0, now_s=120.0)
    assert lt_reset == 0.0


def test_catalog_preserves_only_unavailable_side(monkeypatch: pytest.MonkeyPatch) -> None:
    import asyncio

    from pt_platform.collector import backfill

    async def interrupted_refresh(*, sandbox: bool) -> set[str]:
        if sandbox:
            raise TimeoutError
        return set()

    monkeypatch.setattr(backfill, "_fetch_bingx_swap_symbols", interrupted_refresh)
    live, vst, checked = asyncio.run(backfill.fetch_bingx_catalogs())
    assert live == set() and vst is None
    assert backfill._catalog_flags("X", (True, True, 123), live, vst, checked) == (False, True, 123)
    assert backfill._catalog_flags("X", (True, True, 123), set(), set(), 456) == (False, False, 456)


def test_invalid_force_order_does_not_refresh_channel() -> None:
    from pt_platform.collector.binance_ws import BinanceMarketWS
    from pt_platform.core.types import ForceOrderEvent

    ws = object.__new__(BinanceMarketWS)
    ws._id_to_symbol = {"X": "X"}
    ws._last_force_order_ms = 0
    events: list[ForceOrderEvent] = []
    ws._on_force_order = events.append
    for p, q in [("0", "1"), ("1", "0"), ("-1", "1")]:
        ws._handle_force_order({"o": {"s": "X", "p": p, "q": q, "T": 1}})
    assert not events and ws._last_force_order_ms == 0
    ws._handle_force_order({"o": {"s": "X", "p": "4", "q": "5", "T": 1}})
    assert events[0].quote_qty == 20


def test_ws_rejects_non_usdm_unstamped_and_out_of_order_quotes() -> None:
    from pt_platform.collector.binance_ws import BinanceMarketWS
    from pt_platform.core.types import Candle, ForceOrderEvent, TickerSnapshot

    candles: list[Candle] = []
    ticks: list[TickerSnapshot] = []
    orders: list[ForceOrderEvent] = []
    client = BinanceMarketWS(
        ws_url="wss://example.invalid", exchange_id_to_symbol={"BTCUSDT": "BTC/USDT:USDT"},
        timeframes=("5m",), on_closed_candle=candles.append, on_ticker_update=ticks.append,
        on_force_order=orders.append,
    )
    event = {"e": "24hrTicker", "E": 1_700_000_000_000, "s": "BTCUSDT",
             "c": "10", "q": "1000", "P": "0.1", "st": 1}
    client._handle_payload(event)
    for invalid in (
        event | {"st": 2, "c": "20"},
        event | {"st": None, "c": "21"},
        event | {"E": None, "c": "22"},
        event | {"E": 1_699_999_999_999, "c": "23"},
    ):
        client._handle_payload(invalid)
    assert len(ticks) == 1 and ticks[0].last_price == 10
    mark = {"e": "markPriceUpdate", "E": 1_700_000_000_002, "s": "BTCUSDT",
            "p": "11", "i": "10.5", "r": "0.001", "T": 1_700_000_100_000, "st": 1}
    client._handle_payload(mark)
    client._handle_payload(mark | {"st": 2, "p": "200"})
    client._handle_payload(mark | {"E": 1_700_000_000_001, "p": "201"})
    assert len(ticks) == 2 and ticks[-1].mark_price == 11
    assert ticks[-1].ts_ticker_ms == event["E"]
    assert client.last_exchange_event_ms == mark["E"]
    liq = {"e": "forceOrder", "E": mark["E"], "o": {
        "s": "BTCUSDT", "T": mark["E"], "S": "BUY", "ap": "11", "z": "2", "st": 2,
    }}
    client._handle_payload(liq)
    assert not orders


def test_ws_only_boolean_true_closes_candle() -> None:
    from pt_platform.collector.binance_ws import BinanceMarketWS
    from pt_platform.core.types import Candle

    candles: list[Candle] = []
    client = BinanceMarketWS(
        ws_url="wss://example.invalid", exchange_id_to_symbol={"BTCUSDT": "BTC/USDT:USDT"},
        timeframes=("5m",), on_closed_candle=candles.append, on_ticker_update=lambda _: None,
        on_force_order=lambda _: None,
    )
    event = {"e": "kline", "E": 1_700_000_399_999, "k": {
        "s": "BTCUSDT", "i": "5m", "t": 1_700_000_100_000, "T": 1_700_000_399_999,
        "o": "10", "h": "12", "l": "9", "c": "11", "v": "100", "q": "1000",
        "Q": "500", "n": 10,
    }}
    for invalid in ("false", 1, False, None):
        client._handle_payload(event | {"k": event["k"] | {"x": invalid}})
    assert not candles
    client._handle_payload(event | {"k": event["k"] | {"x": True}})
    assert len(candles) == 1 and candles[0].is_closed


def test_futures_klines_retry_heal_and_exclude_open_tail(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncio
    from unittest.mock import AsyncMock

    from ccxt.async_support import NetworkError, RateLimitExceeded

    from pt_platform.collector.backfill import BinanceRestBackfill

    step = TF_MS["5m"]

    def row(i: int) -> list[int | str]:
        return [i * step, "10", "12", "9", "11", "100", (i + 1) * step - 1,
                "1000", 15, "50", "500"]

    async def run() -> None:
        rest = BinanceRestBackfill()
        try:
            malformed = row(2)
            malformed[6] = 3 * step - 2
            reply = AsyncMock(side_effect=[
                RateLimitExceeded("rate limited"),
                NetworkError("interrupted"),
                [row(1), malformed, row(3), row(4), row(5), [1]],
                [row(2)],
            ])
            monkeypatch.setattr(rest._exchange, "fapiPublicGetKlines", reply)
            monkeypatch.setattr(asyncio, "sleep", AsyncMock())
            candles, gaps = await rest.fetch_klines_window(
                symbol="X", exchange_id="XUSDT", tf="5m", limit=4,
                end_ms=5 * step + 100,
            )
            assert gaps == 0
            assert [c.open_ts for c in candles] == [i * step for i in range(1, 5)]
            assert all(c.is_closed and c.close_ts == c.open_ts + step - 1 for c in candles)
            assert all(c.quote_volume == 1000 and c.taker_buy_quote_volume == 500
                       for c in candles)
            requests = [call.args[0] for call in reply.call_args_list]
            assert all(p["endTime"] == 5 * step - 1 for p in requests[:3])
            assert requests[3]["startTime"] == 2 * step
            assert requests[3]["endTime"] == 3 * step - 1
        finally:
            await rest.close()

    asyncio.run(run())


def test_futures_klines_network_failure_and_rate_exhaustion(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncio
    from unittest.mock import AsyncMock

    from ccxt.async_support import NetworkError, RateLimitExceeded

    from pt_platform.collector.backfill import BinanceRestBackfill

    async def run() -> None:
        rest = BinanceRestBackfill()
        try:
            monkeypatch.setattr(asyncio, "sleep", AsyncMock())
            reply = AsyncMock(side_effect=NetworkError("offline"))
            monkeypatch.setattr(rest._exchange, "fapiPublicGetKlines", reply)
            with pytest.raises(NetworkError):
                await rest._request_klines(exchange_id="X", tf="1h", limit=100)
            assert reply.await_count == 3
            limited = AsyncMock(side_effect=RateLimitExceeded("rate"))
            monkeypatch.setattr(rest._exchange, "fapiPublicGetKlines", limited)
            assert await rest._request_klines(exchange_id="X", tf="1h", limit=500) == []
            assert limited.await_count == 3
            monkeypatch.setattr(rest._exchange, "fapiPublicGetKlines", AsyncMock(return_value={}))
            assert await rest._request_klines(exchange_id="X", tf="1h", limit=10) == []
        finally:
            await rest.close()

    asyncio.run(run())


def test_oi_poll_keeps_exchange_time_and_handles_failures(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncio
    from unittest.mock import AsyncMock

    from ccxt.async_support import NetworkError, RateLimitExceeded

    from pt_platform.collector.backfill import BinanceRestBackfill

    async def run() -> None:
        rest = BinanceRestBackfill()
        try:
            monkeypatch.setattr(asyncio, "sleep", AsyncMock())
            monkeypatch.setattr(rest._exchange, "fetch_open_interest", AsyncMock(side_effect=[
                RateLimitExceeded("rate"),
                NetworkError("offline"),
                {"openInterestAmount": 7, "timestamp": 1234},
                {"openInterestAmount": 8, "openInterestValue": 900, "timestamp": 2345},
            ]))
            assert await rest.fetch_open_interest_symbol("X") is None
            assert await rest.fetch_open_interest_symbol("X") is None
            point = await rest.fetch_open_interest_symbol(
                "X", mark_price=10, funding_rate=0.01, index_price=9, next_funding_ts=3456,
            )
            assert point and point.ts_ms == 1234 and point.open_interest == 7
            assert point.open_interest_usdt == 70 and point.funding_rate == 0.01
            assert point.index_price == 9 and point.next_funding_ts == 3456
            source_value = await rest.fetch_open_interest_symbol("X", mark_price=10)
            assert source_value and source_value.open_interest_usdt == 900
        finally:
            await rest.close()

    asyncio.run(run())


def test_funding_bulk_preserves_exchange_fields_and_active_symbols(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncio
    from unittest.mock import AsyncMock

    from pt_platform.collector.backfill import BinanceRestBackfill

    async def run() -> None:
        rest = BinanceRestBackfill()
        try:
            monkeypatch.setattr(rest._exchange, "fetch_funding_rates", AsyncMock(return_value={
                "A": {"timestamp": 100, "fundingTimestamp": 800, "nextFundingTimestamp": 900,
                      "fundingRate": 0.001, "markPrice": 10, "indexPrice": 11},
                "B": {"timestamp": 200, "nextFundingTimestamp": 700},
                "OLD": {},
            }))
            points = await rest.fetch_funding_rates_bulk(active_symbols={"A", "B"})
            assert set(points) == {"A", "B"}
            assert points["A"].ts_ms == 100 and points["A"].next_funding_ts == 800
            assert points["A"].open_interest == 0 and points["A"].funding_rate == 0.001
            assert points["B"].next_funding_ts == 700
            assert set(await rest.fetch_funding_rates_bulk()) == {"A", "B", "OLD"}
        finally:
            await rest.close()

    asyncio.run(run())


def test_oi_rejects_missing_timestamp_and_nonfinite_observation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncio
    from unittest.mock import AsyncMock

    from pt_platform.collector.backfill import BinanceRestBackfill

    async def run() -> None:
        rest = BinanceRestBackfill()
        try:
            monkeypatch.setattr(rest._exchange, "fetch_open_interest", AsyncMock(side_effect=[
                {"openInterestAmount": 7},
                {"openInterestAmount": 7, "timestamp": 0},
                {"openInterestAmount": "nan", "timestamp": 1234},
                {"openInterestAmount": "broken", "timestamp": 1234},
                {"openInterestAmount": 7, "openInterestValue": "inf", "timestamp": 1234},
                {"openInterestAmount": True, "timestamp": 1234},
            ]))
            for _ in range(6):
                assert await rest.fetch_open_interest_symbol("X", mark_price=10) is None
        finally:
            await rest.close()

    asyncio.run(run())


def test_collector_catchup_nonzero_now_and_eval_volume_fallback(tmp_path: Path) -> None:
    from concurrent.futures import Future

    import numpy as np

    from pt_platform.collector.close_batch import Analysis, analyze_closed
    from pt_platform.collector.service import CollectorService
    from pt_platform.config import DatabasePaths, PlatformConfig
    from pt_platform.core.json_codec import loads
    from pt_platform.core.types import Candle, Instrument, MarketSnapshot, TickerSnapshot
    from pt_platform.indicators.common import OHLCVArrays
    from pt_platform.storage.market_store import write_candles
    from pt_platform.storage.schemas import MARKET_SCHEMA_SQL, migrate_market_schema

    paths = DatabasePaths(
        tmp_path / "market.db", tmp_path / "execution.db", tmp_path / "delivery.db"
    )
    cfg = PlatformConfig(tmp_path, paths)
    svc = CollectorService(cfg)
    try:
        svc._writer.init_schema(MARKET_SCHEMA_SQL, migrate_fn=migrate_market_schema)
        tf_ms = TF_MS["15m"]
        base_ts = 1_700_000_000_000 - (1_700_000_000_000 % tf_ms)
        bars_c = [
            Candle(
                "ALT/USDT:USDT",
                "15m",
                base_ts + i * tf_ms,
                base_ts + (i + 1) * tf_ms - 1,
                100.0,
                101.0,
                99.0,
                100.0,
                10.0,
                1000.0,
                500.0,
                10,
                True,
            )
            for i in range(35)
        ]
        write_candles(svc._writer, bars_c)
        svc._writer.execute(
            """INSERT INTO trade_plans VALUES (
                'p_old','ALT/USDT:USDT','15m','profile_strategy',1,'LONG','POST_ONLY',
                100.0,98.0,108.0,?,?,?,?,?
            )""",
            (base_ts + tf_ms - 1, 0, 0.5, "base", '{"policy_version":"profile-2026"}'),
        )
        # Even when _ws is None (last_exchange_event_ms=0) and fallback_ms=0, catch-up advances.
        seeded = svc._catchup_track_signals_sync(0)
        assert seeded == 1
        outcome = svc._writer.fetchone(
            "SELECT status, updated_at_ms FROM signal_outcomes WHERE plan_id='p_old'"
        )
        assert outcome is not None and outcome["status"] == "ACTIVE"
        assert outcome["updated_at_ms"] > 0

        # Evaluate bar with stale (>600s) ticker -> falls back to inst.volume_24h_usdt.
        svc._inst_map["ALT/USDT:USDT"] = Instrument(
            symbol="ALT/USDT:USDT",
            exchange_id="ALTUSDT",
            base="ALT",
            quote="USDT",
            tick_size=0.01,
            step_size=0.1,
            min_qty=0.1,
            min_notional=5.0,
            price_precision=2,
            amount_precision=1,
            volume_24h_usdt=42_000_000.0,
            tradable_on_bingx=True,
            is_active=True,
            updated_at_ms=base_ts,
            tradable_on_bingx_live=True,
            tradable_on_bingx_vst=True,
        )
        now_ms = base_ts + 35 * tf_ms
        svc._latest_tickers["ALT/USDT:USDT"] = TickerSnapshot(
            symbol="ALT/USDT:USDT",
            ts_ms=now_ms - 700_000,
            last_price=100.0,
            mark_price=100.0,
            index_price=100.0,
            funding_rate=0.0,
            next_funding_ts=now_ms + tf_ms,
            volume_24h_usdt=1_000.0,
            price_change_pct_24h=1.0,
            ts_ticker_ms=now_ms - 700_000,
        )
        arr_f = np.full(35, 100.0, dtype=np.float64)
        open_ts_arr = np.array([c.open_ts for c in bars_c], dtype=np.int64)
        snap = MarketSnapshot(
            symbol="ALT/USDT:USDT",
            tf="15m",
            open_ts=open_ts_arr,
            close_ts=open_ts_arr + tf_ms - 1,
            open=arr_f,
            high=arr_f + 1.0,
            low=arr_f - 1.0,
            close=arr_f,
            volume=arr_f,
            quote_volume=arr_f * 100.0,
            taker_buy_quote_volume=arr_f * 50.0,
            oi_value=np.zeros(35, dtype=np.float64),
            oi_ts_ms=np.zeros(35, dtype=np.int64),
            oi_valid=np.zeros(35, dtype=np.bool_),
        )
        fut: Future[Analysis] = Future()
        fut.set_result(analyze_closed(OHLCVArrays.from_snapshot(snap), []))
        svc._batch.pending["ALT/USDT:USDT", "15m", bars_c[-1].open_ts] = (snap, fut)
        svc._evaluate_single_bar_sync(bars_c[-1], now_ms)

        trace_metrics = loads(svc._batch.traces[-1].metrics_json)
        assert trace_metrics["volume_24h_usdt"] == 42_000_000.0
    finally:
        svc._analysis.shutdown(cancel_futures=True)
        svc._writer.close()
        svc._ob_worker.close()


def test_prune_auxiliary_tables_preserves_daily_causal_oi_beyond_7d(tmp_path: Path) -> None:
    import numpy as np

    from pt_platform.core.types import Candle, OiFundingPoint
    from pt_platform.storage.market_store import (
        load_market_snapshot,
        write_candles,
        write_oi_funding,
    )

    day = TF_MS["1d"]
    base_day = 1_700_006_400_000  # 00:00 UTC aligned
    with DBWriter(tmp_path / "market.db") as db:
        db.init_schema(MARKET_SCHEMA_SQL)
        # 45 days of 1D candles (day 0..44); gap day 20 has no OI (must stay invalid, not 0)
        bars_1d = [
            Candle(
                "BTC/USDT:USDT",
                "1d",
                base_day + i * day,
                base_day + (i + 1) * day - 1,
                100.0,
                102.0,
                99.0,
                101.0,
                10.0,
                1000.0,
                500.0,
                10,
            )
            for i in range(45)
        ]
        write_candles(db, bars_1d)
        oi_pts: list[OiFundingPoint] = []
        for i in range(45):
            if i == 20:
                continue
            d_open = base_day + i * day
            # Two intraday OI samples per day -> only the latest per UTC day survives >7d prune
            oi_pts.append(
                OiFundingPoint(
                    "BTC/USDT:USDT",
                    d_open + 3_600_000,
                    1000.0 + i,
                    10_000.0 + i,
                    funding_rate=0.0,
                    mark_price=100.0,
                    index_price=100.0,
                    next_funding_ts=d_open + day,
                )
            )
            oi_pts.append(
                OiFundingPoint(
                    "BTC/USDT:USDT",
                    d_open + 12 * 3_600_000,
                    2000.0 + i,
                    20_000.0 + i,
                    funding_rate=0.0,
                    mark_price=100.0,
                    index_price=100.0,
                    next_funding_ts=d_open + day,
                )
            )
        write_oi_funding(db, oi_pts)

        now_ms = base_day + 45 * day
        deleted, _ = prune_auxiliary_tables(db, now_ms)
        assert deleted > 0

        # Old (>7d) days keep 1 latest OI point/day; recent 7d keeps all intraday points
        kept_rows = db.fetchall(
            "SELECT ts_ms, open_interest FROM market_context "
            "WHERE symbol='BTC/USDT:USDT' AND open_interest IS NOT NULL ORDER BY ts_ms ASC"
        )
        old_kept = [r for r in kept_rows if int(r["ts_ms"]) < now_ms - 7 * day]
        assert len(old_kept) == 37  # 38 days before 7d cutoff minus gapped day 20
        assert all(float(r["open_interest"]) >= 2000.0 for r in old_kept)

        snap = load_market_snapshot(db, "BTC/USDT:USDT", "1d", include_force_orders=False)
        assert snap is not None
        assert int(np.count_nonzero(snap.oi_valid)) > 30
        assert not bool(snap.oi_valid[20]) or float(snap.oi_value[20]) != 0.0
