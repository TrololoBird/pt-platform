"""Unified SQLite write/read operations and MarketSnapshot builder for data/market.db."""

from __future__ import annotations

import logging
import math
import sqlite3
from collections.abc import Mapping, Sequence
from typing import Literal

import numpy as np

from pt_platform.core.json_codec import dumps_str
from pt_platform.core.types import (
    TF_MS,
    Candle,
    CollectorHealthDict,
    DecisionTraceRecord,
    ForceOrderEvent,
    Instrument,
    MarketKind,
    MarketSnapshot,
    OiFundingPoint,
    SpotInstrument,
    TickerSnapshot,
    Timeframe,
    TradePlan,
)
from pt_platform.indicators.common import OHLCVArrays
from pt_platform.storage.db import DBWriter, ReadOnlyPool
from pt_platform.storage.outcome_context import engine_cohort, liquidity_class, plan_metadata

DEFAULT_OI_MAX_AGE_MS = 1_800_000
CANONICAL_CALC_WINDOW = 500
LOGGER = logging.getLogger("pt_platform.storage.market_store")


def prune_candles_for_tf(
    writer: DBWriter,
    tf: Timeframe,
    limit: int,
) -> int:
    """Trim candles per symbol using PK seeks; align 5m retention to 00:00 UTC for >=1d windows."""
    if limit <= 0:
        return 0
    day_ms = TF_MS["1d"]
    align_daily = tf == "5m" and limit >= day_ms // TF_MS["5m"]
    deleted = 0
    with writer.transaction() as conn:
        symbols = [
            str(r[0])
            for r in conn.execute(
                "SELECT DISTINCT symbol FROM candles WHERE tf = ?;", (tf,)
            ).fetchall()
        ]
        for symbol in symbols:
            cutoff_row = conn.execute(
                """
                SELECT open_ts FROM candles
                WHERE symbol = ? AND tf = ?
                ORDER BY open_ts DESC
                LIMIT 1 OFFSET ?;
                """,
                (symbol, tf, limit - 1),
            ).fetchone()
            if cutoff_row is None:
                continue
            cutoff = int(cutoff_row[0])
            if align_daily:
                # Keep full UTC days so native 15m/1h/4h/1d handover never straddles min(5m).
                cutoff = (cutoff // day_ms) * day_ms
            cur = conn.execute(
                """
                DELETE FROM candles
                WHERE symbol = ? AND tf = ? AND open_ts < ?
                  AND NOT EXISTS (
                      SELECT 1 FROM pending_evaluations p
                      WHERE p.symbol=candles.symbol AND p.tf=candles.tf
                        AND p.open_ts=candles.open_ts
                  );
                """,
                (symbol, tf, cutoff),
            )
            if cur.rowcount > 0:
                deleted += cur.rowcount
    return deleted


def prune_candles_window(
    writer: DBWriter,
    bar_limits: Mapping[Timeframe, int],
) -> int:
    """Trim candles in market.db across all timeframes."""
    total_deleted = 0
    for tf, limit in bar_limits.items():
        total_deleted += prune_candles_for_tf(writer, tf, limit)
    return total_deleted


def write_instruments(writer: DBWriter, instruments: Sequence[Instrument]) -> int:
    """Atomically upsert active instruments and deactivate symbols missing from the universe."""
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
            1 if (i.tradable_on_bingx or i.tradable_on_bingx_live) else 0,
            1 if (i.tradable_on_bingx_live or i.tradable_on_bingx) else 0,
            i.bingx_checked_ms,
            1 if i.is_active else 0,
            i.updated_at_ms,
        )
        for i in instruments
    ]
    if not rows:
        return 0
    active_symbols = [i.symbol for i in instruments if i.is_active]
    with writer.transaction() as conn:
        conn.executemany(
            """
            INSERT INTO instruments (
                symbol, exchange_id, base, quote, tick_size, step_size,
                min_qty, min_notional, price_precision, amount_precision,
                volume_24h_usdt, tradable_on_bingx, tradable_on_bingx_live,
                bingx_checked_ms, is_active, updated_at_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(symbol) DO UPDATE SET
                exchange_id = excluded.exchange_id,
                base = excluded.base,
                quote = excluded.quote,
                tick_size = excluded.tick_size,
                step_size = excluded.step_size,
                min_qty = excluded.min_qty,
                min_notional = excluded.min_notional,
                price_precision = excluded.price_precision,
                amount_precision = excluded.amount_precision,
                volume_24h_usdt = excluded.volume_24h_usdt,
                tradable_on_bingx = excluded.tradable_on_bingx,
                tradable_on_bingx_live = excluded.tradable_on_bingx_live,
                bingx_checked_ms = excluded.bingx_checked_ms,
                is_active = excluded.is_active,
                updated_at_ms = excluded.updated_at_ms;
            """,
            rows,
        )
        if active_symbols:
            conn.execute(
                """UPDATE instruments SET is_active = 0
                   WHERE is_active = 1 AND symbol NOT IN (SELECT value FROM json_each(?))""",
                (dumps_str(active_symbols),),
            )
    return len(rows)


def _is_valid_candle(c: Candle) -> bool:
    """Reject impossible or non-finite OHLCV bars before they enter SQLite."""
    vals = (
        c.open,
        c.high,
        c.low,
        c.close,
        c.volume,
        c.quote_volume,
        c.taker_buy_quote_volume,
    )
    if not all(math.isfinite(x) for x in vals):
        return False
    if not all(x > 0.0 for x in (c.open, c.high, c.low, c.close)):
        return False
    if c.low > c.high or c.high < max(c.open, c.close) or c.low > min(c.open, c.close):
        return False
    if c.volume < 0.0 or c.quote_volume < 0.0 or c.taker_buy_quote_volume < 0.0:
        return False
    tol = 1e-9 * max(1.0, c.quote_volume)
    return c.taker_buy_quote_volume <= c.quote_volume + tol


def write_candles(
    writer: DBWriter, candles: Sequence[Candle], *, queue_evaluation: bool = False,
    force_orders: Sequence[ForceOrderEvent] = (),
) -> int:
    rows = []
    for c in candles:
        if not c.is_closed:
            continue
        if not _is_valid_candle(c):
            LOGGER.warning(
                "Skipping invalid OHLCV bar for %s %s open_ts=%d (o=%r h=%r l=%r c=%r q=%r Q=%r)",
                c.symbol, c.tf, c.open_ts, c.open, c.high, c.low, c.close,
                c.quote_volume, c.taker_buy_quote_volume,
            )
            continue
        rows.append(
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
        )
    if not rows and not force_orders:
        return 0
    with writer.transaction() as conn:
        if force_orders:
            conn.executemany(
                """INSERT OR IGNORE INTO force_orders
                   (symbol, ts_ms, side, price, qty, quote_qty, order_status)
                   VALUES (?, ?, ?, ?, ?, ?, ?)""",
                [(e.symbol, e.ts_ms, e.side, e.price, e.qty, e.quote_qty, e.order_status)
                 for e in force_orders],
            )
        conn.executemany(
            """
            INSERT OR REPLACE INTO candles (
                symbol, tf, open_ts, close_ts, open, high, low, close,
                volume, quote_volume, taker_buy_quote_volume, trades_count
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
            """,
            rows,
        )
        if queue_evaluation:
            conn.executemany(
                "INSERT OR IGNORE INTO pending_evaluations (symbol, tf, open_ts) VALUES (?,?,?)",
                [row[:3] for row in rows],
            )
    return len(rows)


def record_eval_failure(
    writer: DBWriter,
    candle: Candle,
    *,
    error_type: str,
    error_message: str,
    max_attempts: int = 3,
    failed_at_ms: int = 0,
) -> bool:
    """Increment retry counter on a pending bar; move to eval_dead_letters once exhausted.

    Returns True when the bar was quarantined into eval_dead_letters.
    """
    msg = error_message[:500]
    with writer.transaction() as conn:
        row = conn.execute(
            "SELECT attempts FROM pending_evaluations WHERE symbol=? AND tf=? AND open_ts=?",
            (candle.symbol, candle.tf, candle.open_ts),
        ).fetchone()
        attempts = (int(row[0]) if row is not None else 0) + 1
        if attempts >= max_attempts:
            conn.execute(
                """
                INSERT OR REPLACE INTO eval_dead_letters (
                    symbol, tf, open_ts, attempts, error_type, error_message, failed_at_ms
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (candle.symbol, candle.tf, candle.open_ts, attempts, error_type, msg, failed_at_ms),
            )
            conn.execute(
                "DELETE FROM pending_evaluations WHERE symbol=? AND tf=? AND open_ts=?",
                (candle.symbol, candle.tf, candle.open_ts),
            )
            return True
        conn.execute(
            """
            UPDATE pending_evaluations
            SET attempts=?, last_error=?
            WHERE symbol=? AND tf=? AND open_ts=?
            """,
            (attempts, f"{error_type}: {msg}", candle.symbol, candle.tf, candle.open_ts),
        )
        return False


def load_pending_evaluations(writer: DBWriter) -> list[Candle]:
    """Only live closes are queued. Historical REST backfills never create trade intents."""
    # CROSS JOIN keeps the tiny queue outermost. A candle scan stalls the sole writer.
    rows = writer.fetchall(
        """SELECT c.* FROM pending_evaluations p
           CROSS JOIN candles c USING(symbol, tf, open_ts)
           ORDER BY p.open_ts, p.symbol, p.tf"""
    )
    return [Candle(**dict(row)) for row in rows]


def finish_evaluations(conn: sqlite3.Connection, candles: Sequence[Candle]) -> None:
    conn.executemany(
        "DELETE FROM pending_evaluations WHERE symbol=? AND tf=? AND open_ts=?",
        [(c.symbol, c.tf, c.open_ts) for c in candles],
    )


def write_ticker_snapshots(writer: DBWriter, snaps: Sequence[TickerSnapshot]) -> int:
    """Upsert ticker/mark context without clobbering OI columns on matching (symbol, ts_ms)."""
    rows = [
        (
            s.symbol,
            s.ts_ms,
            s.last_price if s.last_price > 0 else None,
            s.mark_price if s.mark_price > 0 else None,
            s.index_price if s.index_price > 0 else None,
            s.funding_rate if s.ts_mark_ms > 0 else None,
            s.next_funding_ts if s.next_funding_ts > 0 else None,
            s.volume_24h_usdt if s.ts_ticker_ms > 0 else None,
            s.price_change_pct_24h if s.ts_ticker_ms > 0 else None,
            s.ts_ticker_ms,
            s.ts_mark_ms,
        )
        for s in snaps
    ]
    if not rows:
        return 0
    with writer.transaction() as conn:
        conn.executemany(
            """
            INSERT INTO market_context (
                symbol, ts_ms, last_price, mark_price, index_price,
                funding_rate, next_funding_ts, volume_24h_usdt,
                price_change_pct_24h, ts_ticker_ms, ts_mark_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(symbol, ts_ms) DO UPDATE SET
                last_price = COALESCE(excluded.last_price, market_context.last_price),
                mark_price = COALESCE(excluded.mark_price, market_context.mark_price),
                index_price = COALESCE(excluded.index_price, market_context.index_price),
                funding_rate = COALESCE(excluded.funding_rate, market_context.funding_rate),
                next_funding_ts = CASE
                    WHEN excluded.next_funding_ts IS NOT NULL AND excluded.next_funding_ts > 0
                    THEN excluded.next_funding_ts
                    ELSE market_context.next_funding_ts
                END,
                volume_24h_usdt = COALESCE(
                    excluded.volume_24h_usdt, market_context.volume_24h_usdt
                ),
                price_change_pct_24h = COALESCE(
                    excluded.price_change_pct_24h, market_context.price_change_pct_24h
                ),
                ts_ticker_ms = MAX(excluded.ts_ticker_ms, market_context.ts_ticker_ms),
                ts_mark_ms = MAX(excluded.ts_mark_ms, market_context.ts_mark_ms);
            """,
            rows,
        )
    return len(rows)


def write_latest_quotes_tickers(writer: DBWriter, snaps: Sequence[TickerSnapshot]) -> int:
    """Fast batched UPSERT into compact latest_quotes table (~517 rows, no history growth)."""
    rows = [
        (
            s.symbol,
            s.last_price if s.last_price > 0 else None,
            s.price_change_pct_24h if s.ts_ticker_ms > 0 else None,
            s.volume_24h_usdt if s.ts_ticker_ms > 0 else None,
            s.ts_ticker_ms,
            s.mark_price if s.mark_price > 0 else None,
            s.index_price if s.index_price > 0 else None,
            s.funding_rate if s.ts_mark_ms > 0 else None,
            s.next_funding_ts if s.next_funding_ts > 0 else None,
            s.ts_mark_ms,
        )
        for s in snaps
    ]
    if not rows:
        return 0
    with writer.transaction() as conn:
        conn.executemany(
            """
            INSERT INTO latest_quotes (
                symbol, last_price, price_change_pct_24h, volume_24h_usdt, ts_ticker_ms,
                mark_price, index_price, funding_rate, next_funding_ts, ts_mark_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(symbol) DO UPDATE SET
                last_price = CASE
                    WHEN excluded.ts_ticker_ms >= latest_quotes.ts_ticker_ms
                         AND excluded.last_price IS NOT NULL
                         AND excluded.last_price > 0
                    THEN excluded.last_price
                    ELSE latest_quotes.last_price
                END,
                price_change_pct_24h = CASE
                    WHEN excluded.ts_ticker_ms >= latest_quotes.ts_ticker_ms
                         AND excluded.price_change_pct_24h IS NOT NULL
                    THEN excluded.price_change_pct_24h
                    ELSE latest_quotes.price_change_pct_24h
                END,
                volume_24h_usdt = CASE
                    WHEN excluded.ts_ticker_ms >= latest_quotes.ts_ticker_ms
                         AND excluded.volume_24h_usdt IS NOT NULL
                    THEN excluded.volume_24h_usdt
                    ELSE latest_quotes.volume_24h_usdt
                END,
                ts_ticker_ms = MAX(excluded.ts_ticker_ms, latest_quotes.ts_ticker_ms),
                mark_price = CASE
                    WHEN excluded.ts_mark_ms >= latest_quotes.ts_mark_ms
                         AND excluded.mark_price IS NOT NULL
                         AND excluded.mark_price > 0
                    THEN excluded.mark_price
                    ELSE latest_quotes.mark_price
                END,
                index_price = CASE
                    WHEN excluded.ts_mark_ms >= latest_quotes.ts_mark_ms
                         AND excluded.index_price IS NOT NULL
                         AND excluded.index_price > 0
                    THEN excluded.index_price
                    ELSE latest_quotes.index_price
                END,
                funding_rate = CASE
                    WHEN excluded.ts_mark_ms >= latest_quotes.ts_mark_ms
                         AND excluded.funding_rate IS NOT NULL
                    THEN excluded.funding_rate
                    ELSE latest_quotes.funding_rate
                END,
                next_funding_ts = CASE
                    WHEN excluded.ts_mark_ms >= latest_quotes.ts_mark_ms
                         AND excluded.next_funding_ts IS NOT NULL
                         AND excluded.next_funding_ts > 0
                    THEN excluded.next_funding_ts
                    ELSE latest_quotes.next_funding_ts
                END,
                ts_mark_ms = MAX(excluded.ts_mark_ms, latest_quotes.ts_mark_ms);
            """,
            rows,
        )
    return len(rows)


def write_oi_funding(writer: DBWriter, points: Sequence[OiFundingPoint]) -> int:
    """Upsert OI/funding points into market_context and latest_quotes atomically."""
    # OI requests reuse a previously observed mark to value contracts. Only the
    # bulk funding response is itself a mark observation with its own clock.
    rows = []
    lq_rows = []
    for p in points:
        is_mark = p.is_mark_snapshot and p.mark_price > 0
        mark = p.mark_price if is_mark else None
        index = p.index_price if is_mark and p.index_price > 0 else None
        funding = p.funding_rate if is_mark else None
        next_ts = p.next_funding_ts if is_mark and p.next_funding_ts > 0 else None
        mark_ts = p.ts_ms if is_mark else 0
        oi = p.open_interest if (not p.is_mark_snapshot and p.open_interest >= 0) else None
        usdt = p.open_interest_usdt if oi is not None and p.open_interest_usdt > 0 else None
        if not is_mark and oi is None:
            continue
        rows.append((p.symbol, p.ts_ms, mark, index, funding, next_ts, oi, usdt, mark_ts))
        lq_rows.append((p.symbol, mark, index, funding, next_ts, mark_ts, oi, usdt,
                        p.ts_ms if oi is not None else 0))
    if not rows:
        return 0
    with writer.transaction() as conn:
        conn.executemany(
            """
            INSERT INTO market_context (
                symbol, ts_ms, mark_price, index_price, funding_rate,
                next_funding_ts, open_interest, open_interest_usdt, ts_mark_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(symbol, ts_ms) DO UPDATE SET
                mark_price = COALESCE(excluded.mark_price, market_context.mark_price),
                index_price = COALESCE(excluded.index_price, market_context.index_price),
                funding_rate = COALESCE(excluded.funding_rate, market_context.funding_rate),
                next_funding_ts = CASE
                    WHEN excluded.next_funding_ts IS NOT NULL AND excluded.next_funding_ts > 0
                    THEN excluded.next_funding_ts
                    ELSE market_context.next_funding_ts
                END,
                open_interest = COALESCE(excluded.open_interest, market_context.open_interest),
                open_interest_usdt = COALESCE(
                    excluded.open_interest_usdt, market_context.open_interest_usdt
                ),
                ts_mark_ms = MAX(excluded.ts_mark_ms, market_context.ts_mark_ms);
            """,
            rows,
        )
        conn.executemany(
            """
            INSERT INTO latest_quotes (
                symbol, mark_price, index_price, funding_rate, next_funding_ts,
                ts_mark_ms, open_interest, open_interest_usdt, ts_oi_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(symbol) DO UPDATE SET
                mark_price = CASE
                    WHEN excluded.ts_mark_ms >= latest_quotes.ts_mark_ms
                         AND excluded.mark_price IS NOT NULL
                         AND excluded.mark_price > 0
                    THEN excluded.mark_price
                    ELSE latest_quotes.mark_price
                END,
                index_price = CASE
                    WHEN excluded.ts_mark_ms >= latest_quotes.ts_mark_ms
                         AND excluded.index_price IS NOT NULL
                         AND excluded.index_price > 0
                    THEN excluded.index_price
                    ELSE latest_quotes.index_price
                END,
                funding_rate = CASE
                    WHEN excluded.ts_mark_ms >= latest_quotes.ts_mark_ms
                         AND excluded.funding_rate IS NOT NULL
                    THEN excluded.funding_rate
                    ELSE latest_quotes.funding_rate
                END,
                next_funding_ts = CASE
                    WHEN excluded.ts_mark_ms >= latest_quotes.ts_mark_ms
                         AND excluded.next_funding_ts IS NOT NULL
                         AND excluded.next_funding_ts > 0
                    THEN excluded.next_funding_ts
                    ELSE latest_quotes.next_funding_ts
                END,
                ts_mark_ms = MAX(excluded.ts_mark_ms, latest_quotes.ts_mark_ms),
                open_interest = CASE
                    WHEN excluded.ts_oi_ms >= latest_quotes.ts_oi_ms
                         AND excluded.open_interest IS NOT NULL
                    THEN excluded.open_interest
                    ELSE latest_quotes.open_interest
                END,
                open_interest_usdt = CASE
                    WHEN excluded.ts_oi_ms >= latest_quotes.ts_oi_ms AND excluded.ts_oi_ms > 0
                    THEN excluded.open_interest_usdt
                    ELSE latest_quotes.open_interest_usdt
                END,
                ts_oi_ms = MAX(excluded.ts_oi_ms, latest_quotes.ts_oi_ms);
            """,
            lq_rows,
        )
    return sum(1 for p in points if p.open_interest > 0)


def get_candle_series_state(writer: DBWriter) -> dict[tuple[str, str], tuple[int, int]]:
    """Return `(count, max_open_ts)` per `(symbol, tf)` for incremental backfill."""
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


def get_series_max_open_ts(
    writer: DBWriter,
    series_list: Sequence[tuple[str, Timeframe]],
) -> dict[tuple[str, Timeframe], int]:
    """Lookup latest `open_ts` per requested `(symbol, tf)` via PK seeks."""
    out: dict[tuple[str, Timeframe], int] = {}
    for sym, tf in dict.fromkeys(series_list):
        row = writer.fetchone(
            "SELECT MAX(open_ts) AS mx FROM candles WHERE symbol = ? AND tf = ?;",
            (sym, tf),
        )
        if row is not None and row["mx"] is not None:
            out[(sym, tf)] = int(row["mx"])
    return out


def insert_decision_trace_conn(
    conn: sqlite3.Connection,
    trace: DecisionTraceRecord,
) -> None:
    """Persist DecisionTrace without ever overwriting an already-committed PLAN_FORMED trace."""
    conn.execute(
        """
        INSERT INTO decision_traces (
            trace_id, symbol, market, tf, bar_open_ts, bar_close_ts,
            evaluated_at_ms, verdict, plan_id, expires_at_ms,
            observations_json, reasons_json, metrics_json, calc_window
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(trace_id) DO UPDATE SET
            bar_close_ts = excluded.bar_close_ts,
            evaluated_at_ms = excluded.evaluated_at_ms,
            verdict = excluded.verdict,
            plan_id = excluded.plan_id,
            expires_at_ms = excluded.expires_at_ms,
            observations_json = excluded.observations_json,
            reasons_json = excluded.reasons_json,
            metrics_json = excluded.metrics_json,
            calc_window = excluded.calc_window
        WHERE decision_traces.verdict != 'PLAN_FORMED';
        """,
        (
            trace.trace_id,
            trace.symbol,
            trace.market,
            trace.tf,
            trace.bar_open_ts,
            trace.bar_close_ts,
            trace.evaluated_at_ms,
            trace.verdict,
            trace.plan_id,
            trace.expires_at_ms,
            trace.observations_json,
            trace.reasons_json,
            trace.metrics_json,
            trace.calc_window,
        ),
    )


def write_decision_trace(writer: DBWriter, trace: DecisionTraceRecord) -> None:
    """Persist an authoritative DecisionTrace record into market.db."""
    with writer.transaction() as conn:
        insert_decision_trace_conn(conn, trace)


def load_latest_decision_trace(
    db: DBWriter | ReadOnlyPool,
    symbol: str,
    market: MarketKind,
    tf: str,
) -> sqlite3.Row | None:
    """Fetch the most recent authoritative DecisionTrace for `(symbol, market, tf)`."""
    return db.fetchone(
        """
        SELECT * FROM decision_traces
        WHERE symbol = ? AND market = ? AND tf = ?
        ORDER BY bar_open_ts DESC
        LIMIT 1;
        """,
        (symbol, market, tf),
    )


def load_decision_trace_by_plan_id(
    db: DBWriter | ReadOnlyPool,
    plan_id: str,
) -> sqlite3.Row | None:
    """Fetch the authoritative DecisionTrace linked to *plan_id*."""
    return db.fetchone(
        """
        SELECT * FROM decision_traces
        WHERE plan_id = ? AND verdict='PLAN_FORMED'
        ORDER BY evaluated_at_ms DESC
        LIMIT 1;
        """,
        (plan_id,),
    )


def load_decision_trace_by_bar(
    db: DBWriter | ReadOnlyPool,
    symbol: str,
    market: MarketKind,
    tf: str,
    bar_open_ts: int,
) -> sqlite3.Row | None:
    """Fetch the authoritative DecisionTrace for an exact closed bar."""
    return db.fetchone(
        """
        SELECT * FROM decision_traces
        WHERE symbol = ? AND market = ? AND tf = ? AND bar_open_ts = ?
        LIMIT 1;
        """,
        (symbol, market, tf, bar_open_ts),
    )


def seed_signal_outcomes(conn: sqlite3.Connection, now_ms: int, plan_id: str | None = None) -> int:
    """Snapshot plan metadata and catalog eligibility on publication or initial catch-up."""
    if plan_id is None:
        plans = conn.execute(
            """SELECT p.*, COALESCE(i.tradable_on_bingx,0) AS bx FROM trade_plans p
               LEFT JOIN instruments i ON i.symbol=p.symbol
               WHERE NOT EXISTS (SELECT 1 FROM signal_outcomes o WHERE o.plan_id=p.plan_id)"""
        )
    else:
        plans = conn.execute(
            """SELECT p.*, COALESCE(i.tradable_on_bingx,0) AS bx FROM trade_plans p
               LEFT JOIN instruments i ON i.symbol=p.symbol WHERE p.plan_id=?""",
            (plan_id,),
        )
    rows = []
    for p in plans:
        meta = plan_metadata(p["meta_json"])
        rr = meta.get("planned_net_rr", meta.get("net_rr"))
        structure = meta.get("structure_type") or meta.get("setup_type") or "UNKNOWN"
        rows.append((
            p["plan_id"], p["symbol"], p["tf"], p["direction"], p["strategy"], structure,
            meta.get("entry_source") or meta.get("entry_origin"),
            meta.get("tp_source") or meta.get("target_source"), p["bx"],
            p["entry_price"], p["sl_price"], meta.get("tp1_price"), p["tp_price"],
            rr, p["created_at_ms"], p["expires_at_ms"], now_ms,
            engine_cohort(p["strategy"], meta.get("policy_version")),
            liquidity_class(p["symbol"], meta.get("volume_24h_usdt",0)),
            "AUTO_LIMIT",
        ))
    conn.executemany(
        """INSERT INTO signal_outcomes (
            plan_id,symbol,tf,direction,strategy,structure_type,entry_source,tp_source,
            tradable_on_bingx,entry_price,sl_price,tp1_price,tp_price,planned_net_rr,
            created_at_ms,expires_at_ms,updated_at_ms,engine_cohort,liquidity_class,entry_mode
        ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""", rows,
    )
    return len(rows)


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
    trace: DecisionTraceRecord,
) -> tuple[bool, bool]:
    """Atomically persist TradePlan, its alert, and DecisionTrace in one transaction."""
    if (
        trace.plan_id != plan.plan_id or trace.verdict != "PLAN_FORMED"
        or trace.symbol != plan.symbol or trace.tf != plan.tf
        or trace.bar_open_ts != plan.strategy_bar_ts or trace.market != "futures"
        or bar_ts != plan.strategy_bar_ts or trace.expires_at_ms != plan.expires_at_ms
        or trace.trace_id != DecisionTraceRecord.make_trace_id(
            symbol=plan.symbol, market="futures", tf=plan.tf, bar_open_ts=bar_ts
        )
    ):
        raise ValueError("Plan and decision trace must describe the same closed bar")
    with writer.transaction() as conn:
        if conn.execute(
            "SELECT 1 FROM decision_traces WHERE trace_id=? AND verdict='PLAN_FORMED'",
            (trace.trace_id,),
        ).fetchone():
            return False, False
        conn.execute(
            """
            UPDATE trade_plans
            SET expires_at_ms = COALESCE(
                (
                    SELECT o.resolved_at_ms
                    FROM signal_outcomes o
                    WHERE o.plan_id = trade_plans.plan_id
                ),
                NULLIF(created_at_ms, 0),
                1
            )
            WHERE symbol = ? AND tf = ? AND direction = ? AND expires_at_ms = 0
              AND COALESCE(json_extract(meta_json, '$.zone_id'), '') =
                  COALESCE(json_extract(?, '$.zone_id'), '')
              AND COALESCE(json_extract(meta_json, '$.zone_epoch'), '') =
                  COALESCE(json_extract(?, '$.zone_epoch'), '')
              AND plan_id IN (
                  SELECT plan_id FROM signal_outcomes
                  WHERE status = 'CANCELLED_BEFORE_FILL'
                    AND cancel_reason IN ('STALE_ORDER', 'CONTEXT_CHANGED')
              );
            """,
            (plan.symbol, plan.tf, plan.direction, plan.meta_json, plan.meta_json),
        )
        p_cur = conn.execute(
            """
            INSERT OR IGNORE INTO trade_plans (
                plan_id, symbol, tf, strategy, strategy_bar_ts, direction, entry_mode,
                entry_price, sl_price, tp_price, created_at_ms, expires_at_ms,
                risk_scale, reason, meta_json
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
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
                plan.meta_json,
            ),
        )
        plan_inserted = p_cur.rowcount == 1
        alert_inserted = False
        if plan_inserted:
            seed_signal_outcomes(conn, created_at_ms, plan.plan_id)
            a_cur = conn.execute(
                """
                INSERT INTO alerts (
                    alert_id, plan_id, symbol, tf, module, severity, title, body,
                    payload_json, bar_ts, expires_at_ms, created_at_ms
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                """,
                (
                    alert_id,
                    plan.plan_id,
                    plan.symbol,
                    plan.tf,
                    module,
                    severity,
                    title,
                    body,
                    payload_json,
                    bar_ts,
                    plan.expires_at_ms,
                    created_at_ms,
                ),
            )
            alert_inserted = a_cur.rowcount == 1
            insert_decision_trace_conn(conn, trace)
        return plan_inserted, alert_inserted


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
    plan_id: str | None = None,
    expires_at_ms: int = 0,
) -> bool:
    """Persist an idempotent alert into market.db with monotonic seq_id."""
    with writer.transaction() as conn:
        cur = conn.execute(
            """
            INSERT OR IGNORE INTO alerts (
                alert_id, plan_id, symbol, tf, module, severity, title, body,
                payload_json, bar_ts, expires_at_ms, created_at_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
            """,
            (
                alert_id,
                plan_id,
                symbol,
                tf,
                module,
                severity,
                title,
                body,
                payload_json,
                bar_ts,
                expires_at_ms,
                created_at_ms,
            ),
        )
        return cur.rowcount == 1


def load_median_5m_quote_volume(
    writer: DBWriter,
    symbol: str,
    *,
    limit: int = 100,
    after_close_ms: int = 0,
) -> tuple[int, float] | None:
    """Return the latest committed close and median only when this symbol advances."""
    last = writer.fetchone(
        "SELECT close_ts FROM candles WHERE symbol=? AND tf='5m' ORDER BY open_ts DESC LIMIT 1",
        (symbol,),
    )
    if last is None or int(last["close_ts"]) <= after_close_ms:
        return None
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
    return int(last["close_ts"]), float(np.median(vals)) if vals else 0.0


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
                candles_written, force_orders_written, force_orders_dropped,
                oi_points_written, oi_errors,
                cpu_pct, loop_lag_p95_ms, loop_lag_max_ms, gc_pause_max_ms,
                last_exchange_event_ms, backfill_complete, degraded, degraded_reasons_json,
                wal_busy, wal_log, wal_checkpointed,
                runtime_errors_json, channel_ages_json, orderbook_status_json,
                spot_1d_ready, spot_symbols_total, tf_last_close_json, tf_batch_state_json,
                close_metrics_json, build_info_json,
                worker_errors, dead_letter_count, pending_evaluations
            ) VALUES (
                1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                ?, ?, ?
            );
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
                health["force_orders_dropped"],
                health["oi_points_written"],
                health["oi_errors"],
                health["cpu_pct"],
                health["loop_lag_p95_ms"],
                health["loop_lag_max_ms"],
                health["gc_pause_max_ms"],
                health["last_exchange_event_ms"],
                1 if health["backfill_complete"] else 0,
                1 if health["degraded"] else 0,
                dumps_str(health["degraded_reasons"]),
                health["wal_busy"],
                health["wal_log"],
                health["wal_checkpointed"],
                dumps_str(health["runtime_errors"]),
                dumps_str(health["channel_ages_ms"]),
                dumps_str(health["orderbook_status"]),
                1 if health.get("spot_1d_ready", False) else 0,
                int(health.get("spot_symbols_total", 0)),
                dumps_str(health.get("tf_last_close_ms", {})),
                dumps_str(health.get("tf_batch_state", {})),
                dumps_str(health.get("close_metrics", {})),
                dumps_str(health.get("build_info", {})),
                int(health.get("worker_errors", 0)),
                int(health.get("dead_letter_count", 0)),
                int(health.get("pending_evaluations", 0)),
            ),
        )


def registered_zones(
    writer: DBWriter, symbol: str, tf: str
) -> dict[tuple[str, str], tuple[str, str, float]]:
    rows = writer.fetchall(
        """SELECT json_extract(p.meta_json,'$.zone_id') AS zone,
                  COALESCE(json_extract(p.meta_json,'$.zone_epoch'), '') AS epoch,
                  p.direction, p.plan_id,
                  COALESCE(o.status,'PENDING') AS status,
                  COALESCE(o.cancel_reason,'') AS cancel_reason,
                  p.entry_price
           FROM trade_plans p LEFT JOIN signal_outcomes o USING(plan_id)
           WHERE p.symbol=? AND p.tf=?
             AND NOT (
                 COALESCE(o.status,'') = 'CANCELLED_BEFORE_FILL'
                 AND COALESCE(o.cancel_reason,'') IN ('STALE_ORDER', 'CONTEXT_CHANGED')
             )
           ORDER BY p.created_at_ms ASC""",
        (symbol, tf),
    )
    return {
        (f"{r['zone']}@{r['epoch']}" if r["epoch"] else r["zone"], r["direction"]): (
            r["plan_id"],
            r["status"],
            r["entry_price"],
        )
        for r in rows if r["zone"]
    }


def prune_auxiliary_tables(
    writer: DBWriter,
    now_ms: int,
) -> tuple[int, tuple[int, int, int]]:
    """Trim old auxiliary rows while keeping 1 daily causal OI point per UTC day up to 500d."""
    ticker_cutoff = now_ms - 1_800_000           # 30m of ticker-only rows
    oi_cutoff = now_ms - 7 * 86_400_000          # 7d of high-freq OI/funding & force_orders
    daily_oi_cutoff = now_ms - 500 * 86_400_000  # 500d of 1 daily OI point for 1D history
    alerts_cutoff = now_ms - 14 * 86_400_000     # 14d of alerts & decision_traces
    deleted = 0
    with writer.transaction() as conn:
        for sql, params in (
            (
                "DELETE FROM market_context WHERE open_interest IS NULL AND ts_ms < ?;",
                (ticker_cutoff,),
            ),
            ("DELETE FROM market_context WHERE ts_ms < ?;", (daily_oi_cutoff,)),
            (
                """
                DELETE FROM market_context
                WHERE ts_ms < ?
                  AND (
                      open_interest IS NULL
                      OR open_interest <= 0
                      OR ts_ms < (
                          SELECT MAX(m2.ts_ms)
                          FROM market_context m2
                          WHERE m2.symbol = market_context.symbol
                            AND m2.ts_ms >= (market_context.ts_ms / 86400000) * 86400000
                            AND m2.ts_ms < ((market_context.ts_ms / 86400000) + 1) * 86400000
                            AND m2.ts_ms < ?
                            AND m2.open_interest IS NOT NULL
                            AND m2.open_interest > 0
                      )
                  );
                """,
                (oi_cutoff, oi_cutoff),
            ),
            ("DELETE FROM force_orders WHERE ts_ms < ?;", (oi_cutoff,)),
            ("DELETE FROM htf_cache WHERE close_ms < ?", (alerts_cutoff,)),
            ("DELETE FROM decision_traces WHERE evaluated_at_ms < ?;", (alerts_cutoff,)),
            ("DELETE FROM alerts WHERE created_at_ms < ?;", (alerts_cutoff,)),
        ):
            cur = conn.execute(sql, params)
            if cur.rowcount > 0:
                deleted += cur.rowcount
    ckpt = writer.wal_checkpoint_passive()
    return deleted, ckpt


def write_spot_instruments(writer: DBWriter, instruments: Sequence[SpotInstrument]) -> int:
    """Atomically upsert active Binance Spot USDT instruments."""
    rows = [
        (
            i.symbol,
            i.exchange_id,
            i.base,
            i.quote,
            i.futures_symbol,
            1 if i.is_active else 0,
            i.updated_at_ms,
        )
        for i in instruments
    ]
    if not rows:
        return 0
    active_syms = [i.symbol for i in instruments if i.is_active]
    with writer.transaction() as conn:
        conn.executemany(
            """
            INSERT INTO spot_instruments (
                symbol, exchange_id, base, quote, futures_symbol, is_active, updated_at_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(symbol) DO UPDATE SET
                exchange_id = excluded.exchange_id,
                base = excluded.base,
                quote = excluded.quote,
                futures_symbol = excluded.futures_symbol,
                is_active = excluded.is_active,
                updated_at_ms = excluded.updated_at_ms;
            """,
            rows,
        )
        if active_syms:
            conn.execute(
                """UPDATE spot_instruments SET is_active = 0
                   WHERE is_active = 1 AND symbol NOT IN (SELECT value FROM json_each(?))""",
                (dumps_str(active_syms),),
            )
    return len(rows)


def write_spot_candles_1d(writer: DBWriter, candles: Sequence[Candle]) -> int:
    """Persist closed Binance Spot 1D candles into spot_candles_1d."""
    rows = [
        (
            c.symbol,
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
        if c.is_closed and _is_valid_candle(c)
    ]
    if not rows:
        return 0
    with writer.transaction() as conn:
        conn.executemany(
            """
            INSERT OR REPLACE INTO spot_candles_1d (
                symbol, open_ts, close_ts, open, high, low, close,
                volume, quote_volume, taker_buy_quote_volume, trades_count
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
            """,
            rows,
        )
    return len(rows)


def get_spot_1d_series_state(writer: DBWriter) -> dict[str, tuple[int, int]]:
    """Return `(count, max_open_ts)` per spot symbol for incremental 1D backfill."""
    rows = writer.fetchall(
        """
        SELECT symbol, COUNT(*) AS cnt, MAX(open_ts) AS max_ts
        FROM spot_candles_1d
        GROUP BY symbol;
        """
    )
    return {
        str(r["symbol"]): (int(r["cnt"]), int(r["max_ts"]))
        for r in rows
        if r["max_ts"] is not None
    }


def get_spot_1d_gaps(writer: DBWriter, expected_open: int, limit: int) -> set[str]:
    """Return spot symbols with gaps or invalid alignment inside `[win_start, expected_open]`."""
    step = TF_MS["1d"]
    win_start = expected_open - max(limit - 1, 0) * step
    win_rows = writer.fetchall_tuples(
        """
        SELECT c.symbol,
               SUM(CASE WHEN c.open_ts >= ? THEN 1 ELSE 0 END) AS n_win,
               MIN(CASE WHEN c.open_ts >= ? THEN c.open_ts END) AS first_open,
               MAX(c.open_ts) AS last_open,
               MAX(CASE WHEN c.open_ts < ? THEN 1 ELSE 0 END) AS has_older,
               COUNT(
                   CASE WHEN c.open_ts >= ? AND c.close_ts = c.open_ts + ? - 1 AND c.open_ts % ? = 0
                        THEN 1 END
               ) AS valid_win
        FROM spot_candles_1d c
        INNER JOIN spot_instruments si ON si.symbol = c.symbol AND si.is_active = 1
        WHERE c.open_ts <= ?
        GROUP BY c.symbol
        HAVING n_win > 0;
        """,
        (win_start, win_start, win_start, win_start, step, step, expected_open),
    )
    gapped: set[str] = set()
    for sym_raw, n_raw, first_raw, last_raw, older_raw, valid_raw in win_rows:
        sym = str(sym_raw)
        n_win = int(n_raw)
        first_open = int(first_raw)
        last_open = int(last_raw)
        valid_win = int(valid_raw)
        leading_gap = bool(older_raw) and first_open > win_start
        if leading_gap or n_win != valid_win or n_win != ((last_open - first_open) // step + 1):
            gapped.add(sym)
    return gapped


def resolve_spot_symbol(
    db: DBWriter | ReadOnlyPool,
    symbol: str,
) -> str | None:
    """Resolve either a Spot symbol (`BTC/USDT`) or Futures symbol (`BTC/USDT:USDT`) to Spot."""
    row = db.fetchone(
        """
        SELECT symbol FROM spot_instruments
        WHERE is_active = 1 AND (symbol = ? OR futures_symbol = ?)
        ORDER BY (symbol = ?) DESC, symbol ASC
        LIMIT 1;
        """,
        (symbol, symbol, symbol),
    )
    if row is not None:
        return str(row["symbol"])
    # Fallback: check if candles already exist directly under spot symbol (or multiplier-stripped)
    candidate = symbol.split(":", 1)[0] if ":" in symbol else symbol
    candidates = [candidate]
    if "/" in candidate:
        base, quote = candidate.split("/", 1)
        for prefix in ("1000000", "1000", "1M"):
            if base.startswith(prefix) and len(base) > len(prefix):
                candidates.append(f"{base[len(prefix):]}/{quote}")
                break
    for cand in candidates:
        c_row = db.fetchone(
            "SELECT symbol FROM spot_candles_1d WHERE symbol = ? LIMIT 1;",
            (cand,),
        )
        if c_row is not None:
            return str(c_row["symbol"])
    return None


def load_spot_market_snapshot(
    db: DBWriter | ReadOnlyPool,
    symbol: str,
    *,
    limit: int = CANONICAL_CALC_WINDOW,
    as_of_open_ts: int | None = None,
    version: int = 0,
) -> MarketSnapshot | None:
    """Load real Binance Spot 1D candles strictly from `spot_candles_1d` (never Futures)."""
    spot_sym = resolve_spot_symbol(db, symbol)
    if spot_sym is None:
        return None
    if as_of_open_ts is not None:
        rows: list[sqlite3.Row] = db.fetchall(
            """
            SELECT open_ts, close_ts, open, high, low, close,
                   volume, quote_volume, taker_buy_quote_volume
            FROM spot_candles_1d
            WHERE symbol = ? AND open_ts <= ?
            ORDER BY open_ts DESC
            LIMIT ?;
            """,
            (spot_sym, as_of_open_ts, limit),
        )
    else:
        rows = db.fetchall(
            """
            SELECT open_ts, close_ts, open, high, low, close,
                   volume, quote_volume, taker_buy_quote_volume
            FROM spot_candles_1d
            WHERE symbol = ?
            ORDER BY open_ts DESC
            LIMIT ?;
            """,
            (spot_sym, limit),
        )
    if not rows:
        return None
    rows.reverse()

    n = len(rows)
    open_ts = np.fromiter((int(r["open_ts"]) for r in rows), dtype=np.int64, count=n)
    close_ts = np.fromiter((int(r["close_ts"]) for r in rows), dtype=np.int64, count=n)
    open_ = np.fromiter((float(r["open"]) for r in rows), dtype=np.float64, count=n)
    high = np.fromiter((float(r["high"]) for r in rows), dtype=np.float64, count=n)
    low = np.fromiter((float(r["low"]) for r in rows), dtype=np.float64, count=n)
    close = np.fromiter((float(r["close"]) for r in rows), dtype=np.float64, count=n)
    volume = np.fromiter((float(r["volume"]) for r in rows), dtype=np.float64, count=n)
    quote_volume = np.fromiter((float(r["quote_volume"]) for r in rows), dtype=np.float64, count=n)
    taker_buy_quote_volume = np.fromiter(
        (float(r["taker_buy_quote_volume"]) for r in rows), dtype=np.float64, count=n
    )
    return MarketSnapshot(
        symbol=spot_sym,
        tf="1d",
        open_ts=open_ts,
        close_ts=close_ts,
        open=open_,
        high=high,
        low=low,
        close=close,
        volume=volume,
        quote_volume=quote_volume,
        taker_buy_quote_volume=taker_buy_quote_volume,
        oi_value=np.full(n, np.nan, dtype=np.float64),
        oi_ts_ms=np.zeros(n, dtype=np.int64),
        oi_valid=np.zeros(n, dtype=np.bool_),
        force_orders=[],
        closed_through_ms=int(close_ts[-1]),
        version=version,
    )


def load_force_order_points(
    db: DBWriter | ReadOnlyPool,
    symbol: str,
    first_open_ts: int,
    last_close_ts: int,
) -> list[tuple[int, float, str]]:
    """Fetch `(ts_ms, price, side)` via covering index without ForceOrderEvent hydration."""
    return db.fetchall_tuples(
        """
        SELECT ts_ms, price, side
        FROM force_orders
        WHERE symbol = ? AND ts_ms >= ? AND ts_ms <= ?
        ORDER BY ts_ms ASC;
        """,
        (symbol, first_open_ts, last_close_ts),
    )


_FRVP_LOWER_TFS: dict[str, tuple[Timeframe, ...]] = {
    "15m": ("5m",),
    "1h": ("5m",),
    "4h": ("5m", "15m"),
    "1d": ("15m", "1h"),
}


def load_frvp_source_bars(
    db: DBWriter | ReadOnlyPool,
    symbol: str,
    native_tf: Timeframe,
    *,
    min_open_ts: int,
    max_close_ts: int,
) -> tuple[OHLCVArrays | None, str]:
    """Load finest closed lower-TF candles from market.db covering `[min_open_ts, max_close_ts]`."""
    candidates = _FRVP_LOWER_TFS.get(native_tf, ())
    req_span = max(max_close_ts - min_open_ts, 1)
    best: tuple[int, OHLCVArrays, str] | None = None
    for ltf in candidates:
        rows = db.fetchall(
            """
            SELECT open_ts, close_ts, open, high, low, close,
                   volume, quote_volume, taker_buy_quote_volume
            FROM candles
            WHERE symbol = ? AND tf = ? AND open_ts >= ? AND close_ts <= ?
            ORDER BY open_ts DESC
            LIMIT 25000;
            """,
            (symbol, ltf, min_open_ts, max_close_ts),
        )
        if not rows:
            continue
        rows.reverse()
        cols = tuple(zip(*rows, strict=True))
        open_ts = np.asarray(cols[0], dtype=np.int64)
        close_ts = np.asarray(cols[1], dtype=np.int64)
        open_, high, low, close, volume, quote_vol, tb_vol = (
            np.asarray(col, dtype=np.float64) for col in cols[2:]
        )
        arr = OHLCVArrays(
            open_ts=open_ts,
            close_ts=close_ts,
            open=open_,
            high=high,
            low=low,
            close=close,
            volume=volume,
            quote_volume=quote_vol,
            taker_buy_quote_volume=tb_vol,
        )
        covered = int(close_ts[-1]) - int(open_ts[0]) + 1
        step = TF_MS[ltf]
        full_cov = (
            int(open_ts[0]) <= min_open_ts + step
            and int(close_ts[-1]) >= max_close_ts - step
        )
        if full_cov or covered >= 0.9 * req_span:
            return arr, ltf
        if best is None or covered > best[0]:
            best = (covered, arr, ltf)
    if best is not None:
        return best[1], best[2]
    return None, native_tf


def load_market_snapshot(
    db: DBWriter | ReadOnlyPool,
    symbol: str,
    tf: Timeframe,
    *,
    limit: int = CANONICAL_CALC_WINDOW,
    include_oi: bool = True,
    include_force_orders: bool = True,
    max_oi_age_ms: int | None = None,
    as_of_open_ts: int | None = None,
    version: int = 0,
) -> MarketSnapshot | None:
    """Unified builder of MarketSnapshot (OHLCV + per-bar OI validity mask + force_orders).

    Never substitutes 0.0 for missing OI; sets `oi_valid[i] = False` and `oi_value[i] = np.nan`.
    Force orders are strictly bounded by `ts_ms <= last_close_ts`.
    When `as_of_open_ts` is set, loads the canonical window ending at `open_ts <= as_of_open_ts`.
    """
    if as_of_open_ts is not None:
        rows: list[sqlite3.Row] = db.fetchall(
            """
            SELECT open_ts, close_ts, open, high, low, close,
                   volume, quote_volume, taker_buy_quote_volume
            FROM candles
            WHERE symbol = ? AND tf = ? AND open_ts <= ?
            ORDER BY open_ts DESC
            LIMIT ?;
            """,
            (symbol, tf, as_of_open_ts, limit),
        )
    else:
        rows = db.fetchall(
            """
            SELECT open_ts, close_ts, open, high, low, close,
                   volume, quote_volume, taker_buy_quote_volume
            FROM candles
            WHERE symbol = ? AND tf = ?
            ORDER BY open_ts DESC
            LIMIT ?;
            """,
            (symbol, tf, limit),
        )
    if not rows:
        return None
    rows.reverse()

    n = len(rows)
    # SQLite columns are projected in the same order in both SELECTs above.
    # Transpose once instead of doing nine named lookups per candle.
    columns = tuple(zip(*rows, strict=True))
    open_ts = np.asarray(columns[0], dtype=np.int64)
    close_ts = np.asarray(columns[1], dtype=np.int64)
    open_, high, low, close, volume, quote_volume, taker_buy_quote_volume = (
        np.asarray(col, dtype=np.float64) for col in columns[2:]
    )

    oi_value = np.full(n, np.nan, dtype=np.float64)
    oi_ts_ms = np.zeros(n, dtype=np.int64)
    oi_valid = np.zeros(n, dtype=np.bool_)
    oi_prev_value = np.full(n, np.nan, dtype=np.float64)
    oi_prev_ts_ms = np.zeros(n, dtype=np.int64)
    oi_prev_valid = np.zeros(n, dtype=np.bool_)

    first_open_ts = int(open_ts[0])
    last_close_ts = int(close_ts[-1])
    age_limit = (
        max_oi_age_ms
        if max_oi_age_ms is not None
        else max(TF_MS[tf] * 3, DEFAULT_OI_MAX_AGE_MS)
    )

    if include_oi:
        oi_rows: list[sqlite3.Row] = db.fetchall(
            """
            SELECT ts_ms, open_interest
            FROM market_context
            WHERE symbol = ? AND open_interest IS NOT NULL AND open_interest > 0
              AND ts_ms >= ? AND ts_ms <= ?
            ORDER BY ts_ms ASC;
            """,
            (symbol, first_open_ts - age_limit, last_close_ts),
        )
        if oi_rows:
            oi_ts_arr = np.fromiter(
                (int(r["ts_ms"]) for r in oi_rows), dtype=np.int64, count=len(oi_rows)
            )
            oi_vals_arr = np.fromiter(
                (float(r["open_interest"]) for r in oi_rows),
                dtype=np.float64,
                count=len(oi_rows),
            )
            # Match latest OI point strictly with ts_ms <= close_ts[i]
            pos = np.searchsorted(oi_ts_arr, close_ts, side="right") - 1
            # The previous observation may be in the same candle, especially on 1h/4h.
            paired = np.flatnonzero(pos >= 1)
            prev = pos[paired] - 1
            oi_prev_value[paired] = oi_vals_arr[prev]
            oi_prev_ts_ms[paired] = oi_ts_arr[prev]
            oi_prev_valid[paired] = close_ts[paired] - oi_ts_arr[prev] <= age_limit
            has_pt = pos >= 0
            valid_indices = np.nonzero(has_pt)[0]
            if valid_indices.size > 0:
                matched_ts = oi_ts_arr[pos[valid_indices]]
                ages = close_ts[valid_indices] - matched_ts
                fresh_mask = (ages >= 0) & (ages <= age_limit)
                fresh_bars = valid_indices[fresh_mask]
                if fresh_bars.size > 0:
                    oi_value[fresh_bars] = oi_vals_arr[pos[fresh_bars]]
                    oi_ts_ms[fresh_bars] = matched_ts[fresh_mask]
                    oi_valid[fresh_bars] = True

    force_orders: list[ForceOrderEvent] = []
    if include_force_orders:
        fo_rows: list[sqlite3.Row] = db.fetchall(
            """
            SELECT symbol, ts_ms, side, price, qty, quote_qty, order_status
            FROM force_orders
            WHERE symbol = ? AND ts_ms >= ? AND ts_ms <= ?
            ORDER BY ts_ms ASC;
            """,
            (symbol, first_open_ts, last_close_ts),
        )
        for r in fo_rows:
            side_lit: Literal["BUY", "SELL"] = "BUY" if str(r["side"]) == "BUY" else "SELL"
            force_orders.append(
                ForceOrderEvent(
                    symbol=str(r["symbol"]),
                    ts_ms=int(r["ts_ms"]),
                    side=side_lit,
                    price=float(r["price"]),
                    qty=float(r["qty"]),
                    quote_qty=float(r["quote_qty"]),
                    order_status=str(r["order_status"]),
                )
            )

    return MarketSnapshot(
        symbol=symbol,
        tf=tf,
        open_ts=open_ts,
        close_ts=close_ts,
        open=open_,
        high=high,
        low=low,
        close=close,
        volume=volume,
        quote_volume=quote_volume,
        taker_buy_quote_volume=taker_buy_quote_volume,
        oi_value=oi_value,
        oi_ts_ms=oi_ts_ms,
        oi_valid=oi_valid,
        oi_prev_value=oi_prev_value,
        oi_prev_ts_ms=oi_prev_ts_ms,
        oi_prev_valid=oi_prev_valid,
        force_orders=force_orders,
        closed_through_ms=last_close_ts,
        version=version,
    )
