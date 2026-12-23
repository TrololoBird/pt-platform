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
    cancelled: int = 0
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
    excursion_count: int = 0
    legacy_excursion_count: int = 0

    def add(self, row: sqlite3.Row) -> None:
        count = row["n"]
        self.total += count
        match row["status"]:
            case "PENDING":
                self.pending += count
                return
            case "CANCELLED_BEFORE_FILL":
                self.cancelled += count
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
            self.mfe += row["mfe"]
            self.mae += row["mae"]
            self.excursion_count += row["excursion_count"]
            self.legacy_excursion_count += row["legacy_excursion_count"]
        self.tp1 += row["tp1"]
        self.conflicts += row["conflicts"]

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
            avg_mfe_r=_ratio(self.mfe, self.excursion_count),
        )

    def summary(self) -> SignalSummaryDto:
        g = self.group("all")
        return SignalSummaryDto(
            five_minute_count=self.five,
            native_count=self.native,
            total_signals=self.total,
            pending_count=self.pending,
            cancelled_before_fill_count=self.cancelled,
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
            avg_mae_r=_ratio(self.mae, self.excursion_count),
            excursion_count=self.excursion_count,
            legacy_excursion_count=self.legacy_excursion_count,
        )


def load_signal_stats(
    pool: ReadOnlyPool,
    *,
    since_ms: int,
    tf: str,
    vst_only: bool,
    limit: int,
) -> SignalStatsResponse:
    params = (since_ms, tf, tf, vst_only)
    # One WAL snapshot for all groups and the independently limited detail page.
    with pool.connection() as conn:
        conn.execute("BEGIN")
        try:
            rows = conn.execute(
                """
                SELECT tf, direction, structure_type, status, symbol, liquidity_class,
                       CASE WHEN ROUND(100*ABS(entry_price-sl_price)/NULLIF(entry_price,0),8)
                                 <1 THEN '<1%'
                            WHEN ROUND(100*ABS(entry_price-sl_price)/NULLIF(entry_price,0),8)
                                 <2 THEN '1–2%'
                            WHEN ROUND(100*ABS(entry_price-sl_price)/NULLIF(entry_price,0),8)
                                 <=4 THEN '2–4%'
                            ELSE '>4%' END AS stop_band,
                       COUNT(*) AS n, COUNT(*) FILTER(WHERE resolution_tf='5m') AS five,
                       COUNT(*) FILTER(WHERE resolution_tf!='5m') AS native,
                       COALESCE(SUM(tp1_hit),0) AS tp1,
                       COALESCE(SUM(same_bar_conflict),0) AS conflicts,
                       COALESCE(SUM(MAX(result_r, 0)),0) AS gains,
                       COALESCE(SUM(MAX(-result_r, 0)),0) AS losses,
                       COUNT(*) FILTER(WHERE excursion_formula='price_risk_v2'
                           AND mfe_r IS NOT NULL AND mae_r IS NOT NULL) AS excursion_count,
                       COUNT(*) FILTER(WHERE excursion_formula!='price_risk_v2')
                           AS legacy_excursion_count,
                       COALESCE(SUM(mfe_r) FILTER(WHERE excursion_formula='price_risk_v2'
                           AND mfe_r IS NOT NULL AND mae_r IS NOT NULL),0) AS mfe,
                       COALESCE(SUM(mae_r) FILTER(WHERE excursion_formula='price_risk_v2'
                           AND mfe_r IS NOT NULL AND mae_r IS NOT NULL),0) AS mae
                FROM signal_outcomes o WHERE o.created_at_ms >= ?
                  AND (? = 'all' OR o.tf = ?)
                  AND (NOT ? OR o.tradable_on_bingx_vst = 1)
                GROUP BY tf, direction, structure_type, status, symbol, liquidity_class,
                         stop_band
            """,
                params,
            ).fetchall()
            items = conn.execute(
                """
                SELECT o.entry_mode, o.resolution_tf, o.liquidity_class, o.plan_id, o.symbol,
                       o.tf, o.direction, o.structure_type, o.status, o.entry_price, o.sl_price,
                       o.tp1_price, o.tp_price, COALESCE(o.result_r,0.0) AS result_r,
                       o.mfe_r, o.mae_r, o.excursion_formula,
                       o.tp1_hit, o.same_bar_conflict, p.strategy_bar_ts,
                       o.created_at_ms, o.resolved_at_ms, o.filled_bar_ts, o.filled_at_ms,
                       o.resolved_price, o.tp1_hit_at_ms
                FROM signal_outcomes o
                JOIN trade_plans p USING(plan_id)
                WHERE o.created_at_ms >= ?
                  AND (? = 'all' OR o.tf = ?)
                  AND (NOT ? OR o.tradable_on_bingx_vst = 1)
                  AND o.status IN ('ACTIVE','HIT_TP','HIT_SL','EXPIRED_OPEN')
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
        by_liquidity=breakdown("liquidity_class"),
        by_stop=breakdown("stop_band"),
        top_losers=[g for g in ranked if g.total_net_r < 0][:5],
        top_winners=[g for g in reversed(ranked) if g.total_net_r > 0][:5],
        summary=total.summary(),
        by_tf=breakdown("tf"),
        by_direction=breakdown("direction"),
        by_structure=breakdown("structure_type"),
        items=[SignalOutcomeDto(**dict(r)) for r in items],
    )
