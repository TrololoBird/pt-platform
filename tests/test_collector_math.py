"""Unit tests for Stage 1 collector math: WS sharding, gap detection, and rolling window pruning."""

from __future__ import annotations

from pathlib import Path

import pytest

from pt_platform.collector.backfill import detect_candle_gaps
from pt_platform.collector.binance_ws import build_market_streams, shard_streams
from pt_platform.core.types import COLLECTOR_TFS, TF_MS
from pt_platform.storage.db import DBWriter
from pt_platform.storage.market_store import prune_candles_window, select_bars_to_keep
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


def test_select_bars_to_keep_and_sqlite_window_pruning(tmp_path: Path) -> None:
    ts_list = [1000 * i for i in range(10)]
    assert select_bars_to_keep(ts_list, 4) == [6000, 7000, 8000, 9000]
    assert select_bars_to_keep(ts_list, 20) == ts_list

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
