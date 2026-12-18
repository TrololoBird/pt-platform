"""Batch SQLite write operations and rolling-window pruning for data/market.db."""

from __future__ import annotations

from collections.abc import Mapping, Sequence

import numpy as np

from pt_platform.core.json_codec import dumps_str
from pt_platform.core.types import (
    Candle,
    CollectorHealthDict,
    ForceOrderEvent,
    Instrument,
    OiFundingPoint,
    TickerSnapshot,
    Timeframe,
    TradePlan,
)
from pt_platform.storage.db import DBWriter


def prune_candles_window(
    writer: DBWriter,
    bar_limits: Mapping[Timeframe, int],
) -> int:
    """Trim candles in market.db so each (symbol, tf) keeps at most bar_limits[tf] latest bars."""
    total_deleted = 0
    with writer.transaction() as conn:
        for tf, limit in bar_limits.items():
            if limit <= 0:
                continue
            cur = conn.execute(
                """
                DELETE FROM candles
                WHERE tf = ?
                  AND (symbol, open_ts) IN (
                      SELECT symbol, open_ts FROM (
                          SELECT symbol, open_ts,
                                 ROW_NUMBER() OVER (
                                     PARTITION BY symbol ORDER BY open_ts DESC
                                 ) AS rn
                          FROM candles
                          WHERE tf = ?
                      )
                      WHERE rn > ?
                  );
                """,
                (tf, tf, limit),
            )
            if cur.rowcount > 0:
                total_deleted += cur.rowcount
    return total_deleted


def write_instruments(writer: DBWriter, instruments: Sequence[Instrument]) -> int:
    rows = [
        (
            i.symbol,
            i.exchange_id,
            i.base,
            i.quote,
            i.tick_size,
            i.step_size,
            i.min_qty,
            i.min_notional,
            i.price_precision,
            i.amount_precision,
            i.volume_24h_usdt,
            1 if i.tradable_on_bingx else 0,
            1 if i.is_active else 0,
            i.updated_at_ms,
        )
        for i in instruments
    ]
    if not rows:
        return 0
    with writer.transaction() as conn:
        conn.executemany(
            """
            INSERT OR REPLACE INTO instruments (
                symbol, exchange_id, base, quote, tick_size, step_size,
                min_qty, min_notional, price_precision, amount_precision,
                volume_24h_usdt, tradable_on_bingx, is_active, updated_at_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
            """,
            rows,
        )
    return len(rows)


def write_candles(writer: DBWriter, candles: Sequence[Candle]) -> int:
    rows = [
        (
            c.symbol,
            c.tf,
            c.open_ts,
            c.close_ts,
            c.open,
            c.high,
            c.low,
            c.close,
            c.volume,
            c.quote_volume,
            c.taker_buy_quote_volume,
            c.trades_count,
        )
        for c in candles
        if c.is_closed
    ]
    if not rows:
        return 0
    with writer.transaction() as conn:
        conn.executemany(
            """
            INSERT OR REPLACE INTO candles (
                symbol, tf, open_ts, close_ts, open, high, low, close,
                volume, quote_volume, taker_buy_quote_volume, trades_count
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
            """,
            rows,
        )
    return len(rows)


def write_ticker_snapshots(writer: DBWriter, snaps: Sequence[TickerSnapshot]) -> int:
    rows = [
        (
            s.symbol,
            s.ts_ms,
            s.last_price,
            s.mark_price,
            s.index_price,
            s.funding_rate,
            s.next_funding_ts,
            s.volume_24h_usdt,
            s.price_change_pct_24h,
        )
        for s in snaps
    ]
    if not rows:
        return 0
    with writer.transaction() as conn:
        conn.executemany(
            """
            INSERT OR REPLACE INTO market_context (
                symbol, ts_ms, last_price, mark_price, index_price,
                funding_rate, next_funding_ts, volume_24h_usdt, price_change_pct_24h
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?);
            """,
            rows,
        )
    return len(rows)


def write_oi_funding(writer: DBWriter, points: Sequence[OiFundingPoint]) -> int:
    rows = [
        (
            p.symbol,
            p.ts_ms,
            p.mark_price,
            p.index_price,
            p.funding_rate,
            p.next_funding_ts,
            p.open_interest if p.open_interest > 0 else None,
            p.open_interest_usdt if p.open_interest_usdt > 0 else None,
        )
        for p in points
    ]
    if not rows:
        return 0
    with writer.transaction() as conn:
        conn.executemany(
            """
            INSERT OR REPLACE INTO market_context (
                symbol, ts_ms, mark_price, index_price, funding_rate,
                next_funding_ts, open_interest, open_interest_usdt
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?);
            """,
            rows,
        )
    return sum(1 for p in points if p.open_interest > 0)


def write_force_orders(writer: DBWriter, events: Sequence[ForceOrderEvent]) -> int:
    rows = [
        (e.symbol, e.ts_ms, e.side, e.price, e.qty, e.quote_qty, e.order_status)
        for e in events
    ]
    if not rows:
        return 0
    with writer.transaction() as conn:
        conn.executemany(
            """
            INSERT INTO force_orders (
                symbol, ts_ms, side, price, qty, quote_qty, order_status
            ) VALUES (?, ?, ?, ?, ?, ?, ?);
            """,
            rows,
        )
    return len(rows)


def get_candle_series_state(writer: DBWriter) -> dict[tuple[str, str], tuple[int, int]]:
    """Return `(count, max_open_ts)` per `(symbol, tf)` for fast incremental backfill."""
    rows = writer.fetchall(
        """
        SELECT symbol, tf, COUNT(*) AS cnt, MAX(open_ts) AS max_ts
        FROM candles
        GROUP BY symbol, tf;
        """
    )
    return {
        (str(r["symbol"]), str(r["tf"])): (int(r["cnt"]), int(r["max_ts"]))
        for r in rows
        if r["max_ts"] is not None
    }


def write_trade_plan_and_alert(
    writer: DBWriter,
    plan: TradePlan,
    *,
    alert_id: str,
    module: str,
    severity: str,
    title: str,
    body: str,
    payload_json: str,
    bar_ts: int,
    created_at_ms: int,
) -> tuple[bool, bool]:
    """Atomically persist TradePlan and its alert in a single market.db transaction."""
    with writer.transaction() as conn:
        p_cur = conn.execute(
            """
            INSERT OR IGNORE INTO trade_plans (
                plan_id, symbol, tf, strategy, strategy_bar_ts, direction, entry_mode,
                entry_price, sl_price, tp_price, created_at_ms, expires_at_ms, risk_scale, reason
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
            """,
            (
                plan.plan_id, plan.symbol, plan.tf, plan.strategy, plan.strategy_bar_ts,
                plan.direction, plan.entry_mode, plan.entry_price, plan.sl_price, plan.tp_price,
                plan.created_at_ms, plan.expires_at_ms, plan.risk_scale, plan.reason,
            ),
        )
        plan_inserted = p_cur.rowcount == 1
        alert_inserted = False
        if plan_inserted:
            a_cur = conn.execute(
                """
                INSERT OR IGNORE INTO alerts (
                    alert_id, symbol, tf, module, severity, title, body,
                    payload_json, bar_ts, created_at_ms
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                """,
                (
                    alert_id, plan.symbol, plan.tf, module, severity, title, body,
                    payload_json, bar_ts, created_at_ms,
                ),
            )
            alert_inserted = a_cur.rowcount == 1
        return plan_inserted, alert_inserted


def write_trade_plan(writer: DBWriter, plan: TradePlan) -> bool:
    """Persist a deterministic TradePlan into market.db (idempotent on plan_id)."""
    with writer.transaction() as conn:
        cur = conn.execute(
            """
            INSERT OR IGNORE INTO trade_plans (
                plan_id, symbol, tf, strategy, strategy_bar_ts, direction, entry_mode,
                entry_price, sl_price, tp_price, created_at_ms, expires_at_ms, risk_scale, reason
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
            """,
            (
                plan.plan_id,
                plan.symbol,
                plan.tf,
                plan.strategy,
                plan.strategy_bar_ts,
                plan.direction,
                plan.entry_mode,
                plan.entry_price,
                plan.sl_price,
                plan.tp_price,
                plan.created_at_ms,
                plan.expires_at_ms,
                plan.risk_scale,
                plan.reason,
            ),
        )
        return cur.rowcount == 1


def write_alert(
    writer: DBWriter,
    *,
    alert_id: str,
    symbol: str,
    tf: str,
    module: str,
    severity: str,
    title: str,
    body: str,
    payload_json: str,
    bar_ts: int,
    created_at_ms: int,
) -> bool:
    """Persist an idempotent alert into market.db."""
    with writer.transaction() as conn:
        cur = conn.execute(
            """
            INSERT OR IGNORE INTO alerts (
                alert_id, symbol, tf, module, severity, title, body,
                payload_json, bar_ts, created_at_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
            """,
            (
                alert_id,
                symbol,
                tf,
                module,
                severity,
                title,
                body,
                payload_json,
                bar_ts,
                created_at_ms,
            ),
        )
        return cur.rowcount == 1


def wal_checkpoint_passive(writer: DBWriter) -> tuple[int, int, int]:
    """Run PRAGMA wal_checkpoint(PASSIVE) and return `(busy, log, checkpointed)`."""
    row = writer.fetchone("PRAGMA wal_checkpoint(PASSIVE);")
    if row is None:
        return (0, 0, 0)
    return (int(row[0]), int(row[1]), int(row[2]))


def load_median_5m_quote_volume(
    writer: DBWriter,
    symbol: str,
    *,
    limit: int = 100,
    fallback_24h_vol: float = 0.0,
) -> float:
    """Compute real median 5m quote_volume for *symbol* from market.db."""
    rows = writer.fetchall(
        """
        SELECT quote_volume FROM candles
        WHERE symbol = ? AND tf = '5m'
        ORDER BY open_ts DESC
        LIMIT ?;
        """,
        (symbol, limit),
    )
    vals = [float(r["quote_volume"]) for r in rows if float(r["quote_volume"]) > 0.0]
    if vals:
        return float(np.median(np.array(vals, dtype=np.float64)))
    if fallback_24h_vol > 0.0:
        return fallback_24h_vol / 288.0
    return 100_000.0


def write_collector_health(
    writer: DBWriter,
    health: CollectorHealthDict,
    *,
    updated_at_ms: int,
) -> None:
    """Persist latest pt-collector runtime telemetry into market.db."""
    with writer.transaction() as conn:
        conn.execute(
            """
            INSERT OR REPLACE INTO collector_health (
                id, updated_at_ms, symbols_total, symbols_bingx,
                ws_shards_connected, ws_shards_total, ws_reconnects,
                candles_written, force_orders_written, oi_points_written,
                cpu_pct, loop_lag_p95_ms, loop_lag_max_ms, gc_pause_max_ms,
                last_exchange_event_ms, backfill_complete, degraded,
                wal_busy, wal_log, wal_checkpointed, runtime_errors_json
            ) VALUES (1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
            """,
            (
                updated_at_ms,
                health["symbols_total"],
                health["symbols_bingx"],
                health["ws_shards_connected"],
                health["ws_shards_total"],
                health["ws_reconnects"],
                health["candles_written"],
                health["force_orders_written"],
                health["oi_points_written"],
                health["cpu_pct"],
                health["loop_lag_p95_ms"],
                health["loop_lag_max_ms"],
                health["gc_pause_max_ms"],
                health["last_exchange_event_ms"],
                1 if health["backfill_complete"] else 0,
                1 if health["degraded"] else 0,
                health["wal_busy"],
                health["wal_log"],
                health["wal_checkpointed"],
                dumps_str(health["runtime_errors"]),
            ),
        )


def prune_auxiliary_tables(
    writer: DBWriter,
    now_ms: int,
) -> tuple[int, tuple[int, int, int]]:
    """Trim old auxiliary rows and return `(deleted_rows, (busy, log, checkpointed))`."""
    ticker_cutoff = now_ms - 1_800_000          # keep 30m of ticker-only rows
    oi_cutoff = now_ms - 7 * 86_400_000         # keep 7d of OI/funding history & force_orders
    alerts_cutoff = now_ms - 14 * 86_400_000    # keep 14d of alerts/plans
    deleted = 0
    with writer.transaction() as conn:
        for sql, param in (
            (
                "DELETE FROM market_context WHERE open_interest IS NULL AND ts_ms < ?;",
                ticker_cutoff,
            ),
            (
                "DELETE FROM market_context WHERE ts_ms < ?;",
                oi_cutoff,
            ),
            (
                "DELETE FROM force_orders WHERE ts_ms < ?;",
                oi_cutoff,
            ),
            (
                "DELETE FROM alerts WHERE created_at_ms < ?;",
                alerts_cutoff,
            ),
            (
                "DELETE FROM trade_plans WHERE created_at_ms < ?;",
                alerts_cutoff,
            ),
        ):
            cur = conn.execute(sql, (param,))
            if cur.rowcount > 0:
                deleted += cur.rowcount
    ckpt = wal_checkpoint_passive(writer)
    return deleted, ckpt
