"""Closed-bar scanner projections shared by live evaluation and startup backfill."""

from __future__ import annotations

import sqlite3
from collections.abc import Sequence
from typing import Any, Literal

from pt_platform.core.json_codec import dumps_str
from pt_platform.core.types import Candle, MarketSnapshot, Timeframe
from pt_platform.indicators.common import OHLCVArrays
from pt_platform.indicators.divergences import DivergenceResult, compute_divergences
from pt_platform.indicators.peak_dump import PeakDumpResult, compute_peak_dump
from pt_platform.indicators.reversal_zones import ReversalZonesResult
from pt_platform.storage.db import DBWriter
from pt_platform.storage.market_store import load_market_snapshot

Scanner = Literal["divergences", "peak_dump", "reversal_1d"]


_UPSERT_SUFFIX = (
    " (symbol, tf, bar_open_ms, bar_close_ms, items_json) VALUES (?, ?, ?, ?, ?) "
    "ON CONFLICT(symbol, tf) DO UPDATE SET "
    "bar_open_ms=excluded.bar_open_ms, bar_close_ms=excluded.bar_close_ms, "
    "items_json=excluded.items_json WHERE excluded.bar_open_ms >= bar_open_ms"
)
_UPSERT_SQL: dict[Scanner, str] = {
    "divergences": f"INSERT INTO scanner_divergences{_UPSERT_SUFFIX}",
    "peak_dump": f"INSERT INTO scanner_peak_dump{_UPSERT_SUFFIX}",
    "reversal_1d": f"INSERT INTO scanner_reversal_1d{_UPSERT_SUFFIX}",
}


def _upsert(
    conn: sqlite3.Connection, name: Scanner, snap: MarketSnapshot, items: list[dict[str, Any]]
) -> None:
    # A delayed warmup or retry must never replace a newer live close.
    conn.execute(
        _UPSERT_SQL[name],
        (snap.symbol, snap.tf, int(snap.open_ts[-1]), int(snap.close_ts[-1]), dumps_str(items)),
    )


def publish_futures(
    writer: DBWriter, snap: MarketSnapshot, div: DivergenceResult, peak: PeakDumpResult
) -> None:
    with writer.transaction() as conn:
        project_futures(conn, snap, div, peak)


def project_futures(
    conn: sqlite3.Connection, snap: MarketSnapshot, div: DivergenceResult, peak: PeakDumpResult
) -> None:
    divergences = [
        {
            "symbol": snap.symbol,
            "tf": snap.tf,
            "kind": sig.kind,
            "metric": sig.metric,
            "pivot1_time": sig.pivot1_ts // 1000,
            "pivot2_time": sig.pivot2_ts // 1000,
            "confirmed_time": sig.confirmed_ts // 1000,
            "price1": sig.price1,
            "price2": sig.price2,
            "osc1": round(sig.osc1, 4),
            "osc2": round(sig.osc2, 4),
            "strength": sig.strength,
        }
        for sig in div.signals
        if sig.confirmed_idx >= snap.n_bars - 35
    ]
    peaks = [
        {
            "symbol": snap.symbol,
            "tf": snap.tf,
            "side": ev.side,
            "grade": ev.grade,
            "time": ev.open_ts // 1000,
            "price": ev.price,
            "z_dev": ev.z_dev,
            "rsi7": ev.rsi7,
            "v_spike": ev.v_spike,
            "status": peak.status,
        }
        for ev in peak.events[-1:]
        if ev.bar_idx >= snap.n_bars - 12
    ]
    _upsert(conn, "divergences", snap, divergences)
    _upsert(conn, "peak_dump", snap, peaks)


def publish_spot(
    writer: DBWriter, snap: MarketSnapshot, futures_symbol: str | None, res: ReversalZonesResult
) -> None:
    cap = float(res.capitulation_index[-1])
    touch = bool(res.touch_signal[-1])
    accum = bool(res.accumulation_bar[-1])
    interesting = res.regime in ("NEAR_FLOOR", "BELOW_FLOOR", "RECLAIM")
    items: list[dict[str, Any]] = []
    if snap.n_bars >= 180 and (cap >= 45.0 or touch or accum or interesting):
        items.append(
            {
                "symbol": snap.symbol,
                "futures_symbol": futures_symbol,
                "close": float(snap.close[-1]),
                "macro_floor": float(res.macro_floor[-1]),
                "drawdown_pct": round(float(res.drawdown_pct[-1]), 2),
                "distance_atr": round(float(res.distance_atr[-1]), 2),
                "capitulation": round(cap, 2),
                "touch": touch,
                "accumulation": accum,
                "regime": res.regime,
                "status": res.status,
            }
        )
    with writer.transaction() as conn:
        _upsert(conn, "reversal_1d", snap, items)


def refresh_futures(writer: DBWriter, series: Sequence[tuple[str, Timeframe]]) -> list[Candle]:
    """Refresh materialized views without sending historical alerts or trade plans."""
    completed: list[Candle] = []
    for symbol, tf in series:
        row = writer.fetchone(
            """SELECT c.* FROM candles c WHERE c.symbol=? AND c.tf=?
               AND NOT EXISTS (
                  SELECT 1 FROM pending_evaluations p WHERE p.symbol=c.symbol AND p.tf=c.tf
               )
               ORDER BY c.open_ts DESC LIMIT 1""",
            (symbol, tf),
        )
        if row is None:
            continue
        bar = Candle(**dict(row))
        snap = load_market_snapshot(
            writer, symbol, tf, include_force_orders=False, as_of_open_ts=bar.open_ts
        )
        if snap is None:
            continue
        data = OHLCVArrays.from_snapshot(snap)
        div = compute_divergences(data, confirmations_from=max(0, len(data) - 35))
        publish_futures(writer, snap, div, compute_peak_dump(data))
        completed.append(bar)
    return completed
