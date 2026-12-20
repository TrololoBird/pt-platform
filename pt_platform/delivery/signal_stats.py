"""Forward outcomes of published signals. Floating R never enters realized returns."""

from __future__ import annotations

import sqlite3
from collections import defaultdict
from dataclasses import dataclass

from pt_platform.delivery.schemas import (
    SignalGroupDto,
    SignalOutcomeDto,
    SignalStatsResponse,
    SignalSummaryDto,
)
from pt_platform.storage.db import ReadOnlyPool


def _ratio(value: float, count: float) -> float | None:
    return value / count if count else None


@dataclass(slots=True)
class _Totals:
    five: int = 0
    native: int = 0
    total: int = 0
    pending: int = 0
    missed: int = 0
    active: int = 0
    tp: int = 0
    sl: int = 0
    timed_out: int = 0
    conflicts: int = 0
    tp1: int = 0
    gains: float = 0
    losses: float = 0
    mfe: float = 0
    mae: float = 0

    def add(self, row: sqlite3.Row) -> None:
        count = row["n"]
        self.total += count
        match row["status"]:
            case "PENDING":
                self.pending += count
                return
            case "EXPIRED_NO_FILL":
                self.missed += count
                return
            case "ACTIVE":
                self.active += count
            case "HIT_TP":
                self.tp += count
            case "HIT_SL":
                self.sl += count
            case "EXPIRED_OPEN":
                self.timed_out += count
            case other:
                raise ValueError(f"Unknown outcome status {other}")
        if row["status"] != "ACTIVE":
            self.five += row["five"]
            self.native += row["native"]
            self.gains += row["gains"]
            self.losses += row["losses"]
        self.tp1 += row["tp1"]
        self.conflicts += row["conflicts"]
        self.mfe += row["mfe"]
        self.mae += row["mae"]

    def group(self, key: str) -> SignalGroupDto:
        closed = self.tp + self.sl + self.timed_out
        filled = closed + self.active
        return SignalGroupDto(
            key=key,
            profit_factor_r=_ratio(self.gains, self.losses),
            filled=filled,
            closed=closed,
            winrate_pct=_ratio(100 * self.tp, self.tp + self.sl),
            total_net_r=self.gains - self.losses,
            avg_mfe_r=_ratio(self.mfe, filled),
        )

    def summary(self) -> SignalSummaryDto:
        g = self.group("all")
        return SignalSummaryDto(
            five_minute_count=self.five,
            native_count=self.native,
            total_signals=self.total,
            pending_count=self.pending,
            expired_no_fill_count=self.missed,
            filled_count=g.filled,
            fill_rate_pct=_ratio(100 * g.filled, self.total),
            active_count=self.active,
            closed_count=g.closed,
            tp_count=self.tp,
            sl_count=self.sl,
            expired_open_count=self.timed_out,
            same_bar_conflict_count=self.conflicts,
            tp1_hit_count=self.tp1,
            tp1_rate_pct=_ratio(100 * self.tp1, g.filled),
            winrate_pct=g.winrate_pct,
            total_net_r=g.total_net_r,
            avg_net_r=_ratio(g.total_net_r, g.closed),
            profit_factor_r=_ratio(self.gains, self.losses),
            avg_mfe_r=g.avg_mfe_r,
            avg_mae_r=_ratio(self.mae, g.filled),
        )


def load_signal_stats(
    pool: ReadOnlyPool,
    *,
    since_ms: int,
    tf: str,
    vst_only: bool,
    limit: int,
    cohort: str = "all",
) -> SignalStatsResponse:
    where = "o.created_at_ms >= ?"
    params: list[int | str] = [since_ms]
    if cohort != "all":
        where += " AND o.engine_cohort = ?"
        params.append(cohort)
    if tf != "all":
        where += " AND o.tf = ?"
        params.append(tf)
    if vst_only:
        where += " AND o.tradable_on_bingx_vst = 1"
    # One WAL snapshot for all groups and the independently limited detail page.
    with pool.connection() as conn:
        conn.execute("BEGIN")
        try:
            rows = conn.execute(
                f"""
                SELECT tf, direction, structure_type, status, symbol, liquidity_class, entry_mode,
                       CASE WHEN ROUND(100*ABS(entry_price-sl_price)/entry_price,8)<1 THEN '<1%'
                            WHEN ROUND(100*ABS(entry_price-sl_price)/entry_price,8)<2 THEN '1–2%'
                            WHEN ROUND(100*ABS(entry_price-sl_price)/entry_price,8)<=4 THEN '2–4%'
                            ELSE '>4%' END AS stop_band,
                       COUNT(*) AS n, COUNT(*) FILTER(WHERE resolution_tf='5m') AS five,
                       COUNT(*) FILTER(WHERE resolution_tf!='5m') AS native,
                       SUM(tp1_hit) AS tp1, SUM(same_bar_conflict) AS conflicts,
                       SUM(MAX(result_r, 0)) AS gains, SUM(MAX(-result_r, 0)) AS losses,
                       SUM(mfe_r) AS mfe, SUM(mae_r) AS mae
                FROM signal_outcomes o WHERE {where}
                GROUP BY tf, direction, structure_type, status, symbol, liquidity_class,
                         entry_mode, stop_band
            """,
                params,
            ).fetchall()
            items = conn.execute(
                f"""
                SELECT o.*, p.strategy_bar_ts FROM signal_outcomes o
                JOIN trade_plans p USING(plan_id)
                WHERE {where} AND o.status IN ('ACTIVE','HIT_TP','HIT_SL','EXPIRED_OPEN')
                ORDER BY o.created_at_ms DESC, o.plan_id LIMIT ?
            """,
                (*params, limit),
            ).fetchall()
        finally:
            conn.rollback()
    total = _Totals()
    groups: dict[str, dict[str, _Totals]] = {
        field: defaultdict(_Totals)
        for field in (
            "entry_mode",
            "tf",
            "direction",
            "structure_type",
            "liquidity_class",
            "stop_band",
            "symbol",
        )
    }
    for row in rows:
        total.add(row)
        for field, buckets in groups.items():
            buckets[row[field] or "—"].add(row)

    def breakdown(field: str) -> list[SignalGroupDto]:
        return [v.group(k) for k, v in sorted(groups[field].items())]

    ranked = sorted(breakdown("symbol"), key=lambda group: group.total_net_r)
    return SignalStatsResponse(
        cohort=cohort,
        by_liquidity=breakdown("liquidity_class"),
        by_stop=breakdown("stop_band"),
        top_losers=[g for g in ranked if g.total_net_r < 0][:5],
        top_winners=[g for g in reversed(ranked) if g.total_net_r > 0][:5],
        summary=total.summary(),
        by_entry_mode=breakdown("entry_mode"),
        by_tf=breakdown("tf"),
        by_direction=breakdown("direction"),
        by_structure=breakdown("structure_type"),
        items=[SignalOutcomeDto(**dict(r)) for r in items],
    )
