"""Publication and timing of closed Futures bars. All durations start at UTC close."""

import math
from collections.abc import Sequence
from concurrent.futures import Future, ProcessPoolExecutor
from dataclasses import dataclass, field

from pt_platform.collector.scanners import project_futures
from pt_platform.core.types import Candle, DecisionTraceRecord, MarketSnapshot
from pt_platform.indicators.common import OHLCVArrays
from pt_platform.indicators.divergences import DivergenceResult, compute_divergences
from pt_platform.indicators.liq_heatmap import HeatmapResult, compute_liq_heatmap
from pt_platform.indicators.peak_dump import PeakDumpResult, compute_peak_dump
from pt_platform.storage.db import DBWriter
from pt_platform.storage.market_store import (
    finish_evaluations,
    insert_decision_trace_conn,
    load_force_order_points,
    load_market_snapshot,
)

PRIORITY = {"1d": 0, "4h": 1, "1h": 2, "15m": 3, "30m": 4, "5m": 5}
QueueItem = tuple[bool, int, int, bool, float, tuple[str, str, int]]


@dataclass
class Analysis:
    div: DivergenceResult
    peak: PeakDumpResult
    heatmap: HeatmapResult | None


def analyze_closed(bars: OHLCVArrays, orders: list[tuple[int, float, str]] | None) -> Analysis:
    """CPU worker receives closed arrays only. No DB connection or trading state."""
    return Analysis(
        compute_divergences(bars, confirmations_from=len(bars) - 35),
        compute_peak_dump(bars),
        compute_liq_heatmap(bars, force_orders=orders) if orders is not None else None,
    )


@dataclass
class CloseBatch:
    """Only non-plan traces wait for the chunk. Plan publication has its own atomic commit."""

    projections: list[tuple[MarketSnapshot, DivergenceResult, PeakDumpResult]] = field(
        default_factory=list
    )
    traces: list[DecisionTraceRecord] = field(default_factory=list)

    pending: dict[tuple[str, str, int], tuple[MarketSnapshot, Future[Analysis]]] = field(
        default_factory=dict
    )

    def prepare(self, writer: DBWriter, pool: ProcessPoolExecutor, bar: Candle) -> None:
        trading = bar.tf not in ("5m", "30m")
        snap = load_market_snapshot(
            writer, bar.symbol, bar.tf, include_force_orders=False, as_of_open_ts=bar.open_ts
        )
        if snap is None or int(snap.open_ts[-1]) != bar.open_ts:
            raise ValueError(f"Missing live bar {bar.symbol} {bar.tf} {bar.open_ts}")
        orders = (
            load_force_order_points(
                writer, bar.symbol, int(snap.open_ts[0]), int(snap.close_ts[-1])
            )
            if trading
            else None
        )
        job = pool.submit(analyze_closed, OHLCVArrays.from_snapshot(snap), orders)
        self.pending[bar.symbol, bar.tf, bar.open_ts] = (snap, job)

    def publish(self, writer: DBWriter, completed: Sequence[Candle]) -> None:
        with writer.transaction() as conn:
            for trace in self.traces:
                insert_decision_trace_conn(conn, trace)
            for snap, div, peak in self.projections:
                project_futures(conn, snap, div, peak)
            finish_evaluations(conn, completed)


@dataclass
class CloseTiming:
    close: int = 0
    write_ms: int = 0
    sqlite_write_ms: int = 0
    last_received: int = 0
    arrival_ms: int = 0
    elapsed: list[int] = field(default_factory=list)
    maximum: int = 0

    def received(self, bar: Candle, now: int) -> None:
        if (bar.close_ts + 1) % 900_000 == 0 and bar.close_ts >= self.last_received:
            self.last_received = bar.close_ts
            self.arrival_ms = max(0, now - self.last_received - 1)

    def written(
        self,
        bars: Sequence[Candle],
        now: int,
        depth: int,
        *,
        sqlite_write_ms: int = 0,
    ) -> None:
        for bar in bars:
            if not bar.is_closed or bar.tf not in ("4h", "1h", "15m"):
                continue
            if bar.close_ts > self.close:
                self.close = bar.close_ts
                self.elapsed.clear()
                self.write_ms = 0
                self.sqlite_write_ms = 0
                self.maximum = 0
        if self.close and any(b.close_ts == self.close for b in bars):
            self.write_ms = max(self.write_ms, now - self.close - 1)
            self.sqlite_write_ms += max(0, sqlite_write_ms)
        self.maximum = max(self.maximum, depth)

    def evaluated(self, bars: Sequence[Candle], now: int) -> None:
        for bar in bars:
            if bar.close_ts == self.close and bar.tf in ("4h", "1h", "15m"):
                self.elapsed.append(max(0, now - self.close - 1))

    def snapshot(self, depth: int) -> dict[str, int]:
        samples = sorted(self.elapsed)
        return dict(
            eval_queue_depth=depth,
            eval_queue_max=self.maximum,
            last_close_ts_ms=self.close,
            last_close_write_ms=self.write_ms,
            sqlite_write_ms=self.sqlite_write_ms,
            last_close_sqlite_write_ms=self.sqlite_write_ms,
            last_close_arrival_ms=self.arrival_ms if self.last_received == self.close else 0,
            last_close_eval_count=len(samples),
            last_close_eval_p50_ms=samples[math.ceil(len(samples) * 0.5) - 1] if samples else 0,
            last_close_eval_p95_ms=samples[math.ceil(len(samples) * 0.95) - 1] if samples else 0,
            last_close_eval_max_ms=samples[-1] if samples else 0,
        )
