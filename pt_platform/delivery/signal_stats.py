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
    incomplete: int = 0
    active: int = 0
    tp: int = 0
    sl: int = 0
    timed_out: int = 0
    conflicts: int = 0
    tp1: int = 0
    gains: float = 0
    losses: float = 0
    oms_gains: float = 0
    oms_losses: float = 0
    oms_be_saved: int = 0
    oms_covered: int = 0
    oms_paired_gains: float = 0
    oms_paired_losses: float = 0
    mfe: float = 0
    mae: float = 0
    excursion_count: int = 0
    fee_denom_excursion_count: int = 0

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
            case "INCOMPLETE":
                self.incomplete += count
                return
            case other:
                raise ValueError(f"Unknown outcome status {other}")
        if row["status"] != "ACTIVE":
            vals = dict(row)
            self.five += int(vals["five"])
            self.native += int(vals["native"])
            self.gains += float(vals["gains"])
            self.losses += float(vals["losses"])
            self.oms_gains += float(vals["oms_gains"])
            self.oms_losses += float(vals["oms_losses"])
            self.oms_be_saved += int(vals["oms_be_saved"])
            self.oms_covered += int(vals["oms_covered"])
            self.oms_paired_gains += float(vals["oms_paired_gains"])
            self.oms_paired_losses += float(vals["oms_paired_losses"])
            self.mfe += float(vals["mfe"])
            self.mae += float(vals["mae"])
            self.excursion_count += int(vals["excursion_count"])
            self.fee_denom_excursion_count += int(vals["fee_denom_excursion_count"])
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
            oms_total_net_r=self.oms_gains - self.oms_losses,
            oms_profit_factor_r=_ratio(self.oms_gains, self.oms_losses),
            oms_covered=self.oms_covered,
            oms_paired_static_net_r=self.oms_paired_gains - self.oms_paired_losses,
            oms_paired_static_profit_factor_r=_ratio(
                self.oms_paired_gains, self.oms_paired_losses
            ),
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
            incomplete_count=self.incomplete,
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
            fee_denom_excursion_count=self.fee_denom_excursion_count,
            oms_total_net_r=self.oms_gains - self.oms_losses,
            oms_avg_net_r=_ratio(self.oms_gains - self.oms_losses, self.oms_covered),
            oms_profit_factor_r=_ratio(self.oms_gains, self.oms_losses),
            oms_be_saved_count=self.oms_be_saved,
            oms_covered_count=self.oms_covered,
            oms_paired_static_net_r=self.oms_paired_gains - self.oms_paired_losses,
            oms_paired_static_profit_factor_r=_ratio(
                self.oms_paired_gains, self.oms_paired_losses
            ),
        )


_STOP_BAND_ORDER: dict[str, int] = {"<1%": 0, "1–2%": 1, "2–4%": 2, ">4%": 3}
_TARGET_SOURCE_ORDER: dict[str, int] = {"SAME_TF_POC": 0, "HTF_POC": 1, "PP": 2, "UNKNOWN": 3}
_EXCHANGE_ORDER: dict[str, int] = {"BINGX": 0, "BINANCE_ONLY": 1}
_SQUEEZE_ORDER: dict[str, int] = {"SQUEEZE": 0, "NO_SQUEEZE": 1, "UNKNOWN": 2}
_TF_ORDER: dict[str, int] = {"5m": 0, "15m": 1, "30m": 2, "1h": 3, "4h": 4, "1d": 5}


def load_signal_stats(
    pool: ReadOnlyPool,
    *,
    since_ms: int,
    tf: str,
    bingx_only: bool,
    limit: int,
) -> SignalStatsResponse:
    params = (since_ms, tf, tf, bingx_only)
    # One WAL snapshot for all groups and the independently limited detail page.
    with pool.connection() as conn:
        conn.execute("BEGIN")
        try:
            rows = conn.execute(
                """
                SELECT o.tf, o.direction, o.structure_type, o.status, o.symbol, o.liquidity_class,
                       o.tf || '|' || o.structure_type AS tf_structure,
                       CASE WHEN o.tradable_on_bingx = 1 THEN 'BINGX'
                            ELSE 'BINANCE_ONLY' END AS exchange_bucket,
                       CASE WHEN p.meta_json IS NOT NULL AND json_valid(p.meta_json)
                                 AND coalesce(
                                     json_extract(p.meta_json, '$.target_source'),
                                     json_extract(p.meta_json, '$.tp_source')
                                 ) IN ('SAME_TF_POC', 'HTF_POC', 'PP', 'RANGE_BOUNDARY')
                            THEN coalesce(
                                json_extract(p.meta_json, '$.target_source'),
                                json_extract(p.meta_json, '$.tp_source')
                            )
                            ELSE 'UNKNOWN' END AS target_source,
                       CASE WHEN p.meta_json IS NOT NULL AND json_valid(p.meta_json) THEN
                            CASE json_extract(p.meta_json, '$.bb_squeeze')
                                 WHEN 1 THEN 'SQUEEZE'
                                 WHEN 0 THEN 'NO_SQUEEZE'
                                 ELSE 'UNKNOWN' END
                            ELSE 'UNKNOWN' END AS bb_squeeze,
                       CASE WHEN p.meta_json IS NOT NULL AND json_valid(p.meta_json) THEN
                            CASE json_extract(p.meta_json, '$.htf_1d_bb_squeeze')
                                 WHEN 1 THEN 'SQUEEZE'
                                 WHEN 0 THEN 'NO_SQUEEZE'
                                 ELSE 'UNKNOWN' END
                            ELSE 'UNKNOWN' END AS htf_1d_bb_squeeze,
                       CASE WHEN ROUND(100*ABS(o.entry_price-o.sl_price)/NULLIF(o.entry_price,0),8)
                                 <1 THEN '<1%'
                            WHEN ROUND(100*ABS(o.entry_price-o.sl_price)/NULLIF(o.entry_price,0),8)
                                 <2 THEN '1–2%'
                            WHEN ROUND(100*ABS(o.entry_price-o.sl_price)/NULLIF(o.entry_price,0),8)
                                 <=4 THEN '2–4%'
                            ELSE '>4%' END AS stop_band,
                       COUNT(*) AS n, COUNT(*) FILTER(WHERE o.resolution_tf='5m') AS five,
                       COUNT(*) FILTER(WHERE o.resolution_tf!='5m') AS native,
                       COALESCE(SUM(o.tp1_hit),0) AS tp1,
                       COALESCE(SUM(o.same_bar_conflict),0) AS conflicts,
                       COALESCE(SUM(MAX(o.result_r, 0)),0) AS gains,
                       COALESCE(SUM(MAX(-o.result_r, 0)),0) AS losses,
                       COALESCE(
                           SUM(MAX(o.oms_result_r, 0)) FILTER(WHERE o.oms_result_r IS NOT NULL), 0
                       ) AS oms_gains,
                       COALESCE(
                           SUM(MAX(-o.oms_result_r, 0)) FILTER(WHERE o.oms_result_r IS NOT NULL), 0
                       ) AS oms_losses,
                       COUNT(*) FILTER(WHERE o.oms_result_r IS NOT NULL) AS oms_covered,
                       COALESCE(
                           SUM(MAX(o.result_r, 0)) FILTER(WHERE o.oms_result_r IS NOT NULL), 0
                       ) AS oms_paired_gains,
                       COALESCE(
                           SUM(MAX(-o.result_r, 0)) FILTER(WHERE o.oms_result_r IS NOT NULL), 0
                       ) AS oms_paired_losses,
                       COALESCE(SUM(COALESCE(o.oms_be_hit, 0)),0) AS oms_be_saved,
                       COUNT(*) FILTER(WHERE o.excursion_formula='price_risk'
                           AND o.mfe_r IS NOT NULL AND o.mae_r IS NOT NULL) AS excursion_count,
                       COUNT(*) FILTER(WHERE o.excursion_formula!='price_risk')
                           AS fee_denom_excursion_count,
                       COALESCE(SUM(o.mfe_r) FILTER(WHERE o.excursion_formula='price_risk'
                           AND o.mfe_r IS NOT NULL AND o.mae_r IS NOT NULL),0) AS mfe,
                       COALESCE(SUM(o.mae_r) FILTER(WHERE o.excursion_formula='price_risk'
                           AND o.mfe_r IS NOT NULL AND o.mae_r IS NOT NULL),0) AS mae
                FROM signal_outcomes o
                LEFT JOIN trade_plans p USING(plan_id)
                WHERE o.created_at_ms >= ?
                  AND (? = 'all' OR o.tf = ?)
                  AND (NOT ? OR o.tradable_on_bingx = 1)
                GROUP BY o.tf, o.direction, o.structure_type, o.status, o.symbol,
                         o.liquidity_class, tf_structure, exchange_bucket, target_source,
                         bb_squeeze, htf_1d_bb_squeeze, stop_band
            """,
                params,
            ).fetchall()
            items = conn.execute(
                """
                SELECT o.entry_mode, o.resolution_tf, o.liquidity_class, o.plan_id, o.symbol,
                       o.tf, o.direction, o.structure_type, o.status, o.entry_price, o.sl_price,
                       o.tp1_price, o.tp_price, COALESCE(o.result_r,0.0) AS result_r,
                       o.oms_result_r AS oms_result_r,
                       COALESCE(o.oms_be_hit, 0) AS oms_be_hit,
                       o.mfe_r, o.mae_r, o.excursion_formula,
                       o.tp1_hit, o.same_bar_conflict, p.strategy_bar_ts,
                       o.created_at_ms, o.resolved_at_ms, o.filled_bar_ts, o.filled_at_ms,
                       o.resolved_price, o.tp1_hit_at_ms
                FROM signal_outcomes o
                JOIN trade_plans p USING(plan_id)
                WHERE o.created_at_ms >= ?
                  AND (? = 'all' OR o.tf = ?)
                  AND (NOT ? OR o.tradable_on_bingx = 1)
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
            "tf_structure",
            "target_source",
            "exchange_bucket",
            "bb_squeeze",
            "htf_1d_bb_squeeze",
        )
    }
    for row in rows:
        total.add(row)
        for field, buckets in groups.items():
            buckets[row[field] or "—"].add(row)

    def breakdown(field: str, order: dict[str, int] | None = None) -> list[SignalGroupDto]:
        items_sorted = (
            sorted(groups[field].items(), key=lambda kv: (order.get(kv[0], 99), kv[0]))
            if order is not None
            else sorted(groups[field].items())
        )
        return [v.group(k) for k, v in items_sorted]

    def _tf_struct_key(kv: tuple[str, _Totals]) -> tuple[int, str]:
        tf_part, _, rest = kv[0].partition("|")
        return (_TF_ORDER.get(tf_part, 99), rest)

    by_tf_structure = [
        v.group(k)
        for k, v in sorted(groups["tf_structure"].items(), key=_tf_struct_key)
        if v.group(k).filled > 0
    ]
    ranked = sorted(breakdown("symbol"), key=lambda group: group.total_net_r)
    return SignalStatsResponse(
        by_liquidity=breakdown("liquidity_class"),
        by_stop=breakdown("stop_band", _STOP_BAND_ORDER),
        top_losers=[g for g in ranked if g.total_net_r < 0][:5],
        top_winners=[g for g in reversed(ranked) if g.total_net_r > 0][:5],
        summary=total.summary(),
        by_tf=breakdown("tf", _TF_ORDER),
        by_direction=breakdown("direction"),
        by_structure=breakdown("structure_type"),
        by_tf_structure=by_tf_structure,
        by_target_source=breakdown("target_source", _TARGET_SOURCE_ORDER),
        by_exchange=breakdown("exchange_bucket", _EXCHANGE_ORDER),
        by_bb_squeeze=breakdown("bb_squeeze", _SQUEEZE_ORDER),
        by_htf_1d_bb_squeeze=breakdown("htf_1d_bb_squeeze", _SQUEEZE_ORDER),
        items=[SignalOutcomeDto(**dict(r)) for r in items],
    )
