"""Authoritative DecisionTrace reader & explainability contract for pt-delivery.

Hard invariant:
- pt-delivery NEVER invents `PLAN_FORMED`, `plan_id`, or `expires_at_ms`.
- All trading verdicts on `15m`, `1d`, `1h`, `4h` come strictly from `decision_traces`
  and `trade_plans` persisted by `pt-collector` in `market.db`.
- Non-trading timeframes (`5m`, `30m`) and `spot` market return `NO_STRATEGY_TF` with
  canonical 500-bar indicator observations and zero synthetic plans.
"""

from __future__ import annotations

import logging
import math
import re
import sqlite3
import time
from typing import Any, cast

from fastapi import HTTPException

from pt_platform.core.json_codec import loads
from pt_platform.core.types import TF_MS, MarketKind, Timeframe, is_timeframe
from pt_platform.delivery.market_context import load_market_context
from pt_platform.delivery.runtime import DeliveryRuntime, IndicatorBundle
from pt_platform.delivery.schemas import (
    DecisionFactDto,
    DecisionTraceResponse,
    LiveSignalDto,
    StrategyDecisionDto,
    TargetZoneDto,
)
from pt_platform.indicators.common import OHLCVArrays
from pt_platform.indicators.liquidity_detector import (
    compute_liquidity_detector,
    current_accumulation,
)
from pt_platform.indicators.profile_context import closed_weeks
from pt_platform.storage.db import ReadOnlyPool
from pt_platform.storage.market_store import (
    CANONICAL_CALC_WINDOW,
    load_decision_trace_by_bar,
    load_decision_trace_by_plan_id,
    load_latest_decision_trace,
    load_market_snapshot,
)
from pt_platform.strategies.btc_context import btc_context
from pt_platform.strategies.common import (
    build_indicator_facts_and_metrics,
    zone_count,
)
from pt_platform.strategies.higher_timeframes import cached_summary

LOGGER = logging.getLogger(__name__)


TRADING_TFS: frozenset[str] = frozenset({"15m", "1h", "4h", "1d"})

_REASON_LABELS: dict[str, str] = {
    "INVALIDATED_WICK": "Свеча уже пробила стоп-уровень зоны",
    "STOP_TOO_FEW_TICKS": "До стопа меньше пяти тиков",
    "NEAR_OBSTACLE": "Близкое встречное препятствие не даёт требуемого R:R",
    "WIDE_CANDLE": "Аномально широкая свеча относительно предыдущего ATR",
    "CONFLICT_RESOLVED": "Конфликт стратегий разрешён в пользу более приоритетного плана",
    "MICRO_BASE_SKIPPED": "Только микро-базы вне старшей конструкции",
    "WEAK_REACTION": "Первое касание зоны без подтверждённой свечной реакции",
    "NO_CANDIDATE_ZONES": "Нет активных нерасторгованных зон ликвидности",
    "DIAMOND_ONLY": "Только грейд DIAMOND (вход от GOLDEN/SNIPER)",
    "NO_PEAK_DUMP_EVENT": "Нет экстремума истощения Peak & Dump",
    "TF_NOT_ALLOWED": "Таймфрейм не используется стратегией",
}

_VERDICT_LABELS: dict[str, str] = {
    "PLAN_FORMED": "План ожидает входа",
    "WATCH": "Наблюдение",
    "REJECTED": "Отклонено фильтром риска",
    "CONFLICT": "Конфликт стратегий",
    "NO_SETUP": "Нет торгового сетапа",
    "NO_STRATEGY_TF": "Неторговый ТФ (только анализ)",
    "NO_DATA": "Нет решения на этом закрытии",
}


def decision_label(verdict: str, plan: LiveSignalDto | None, metrics: dict[str, Any]) -> str:
    if plan:
        status = plan.outcome_status
        if status in ("HIT_SL", "HIT_TP"):
            r = plan.outcome_r
            return "Закрыт по " + status[4:] + (f" {r:+.1f}R" if r is not None else "")
        return {
            "ACTIVE": "Позиция в работе",
            "CANCELLED_BEFORE_FILL": "Отменён до входа",
            "PENDING": "План ожидает входа",
        }.get(status or "", "Архив")
    code = metrics.get("peak_dump_code") or 0
    if code:
        sign = 1 if code < 0 else -1
        if metrics.get("outer_break") == sign or sign * (metrics.get("disbalance") or 0) >= 55:
            return (
                "Перегрев пампа" if sign > 0 else "Перепроданность дампа"
            ) + " · ждать проторговку или слом"
    return _VERDICT_LABELS.get(verdict, verdict)


def _persisted_target(meta: dict[str, Any], created_ms: int) -> TargetZoneDto | None:
    tf, source, zone_id = (
        meta.get("target_tf"),
        meta.get("target_source") or meta.get("tp_source"),
        meta.get("target_zone_id"),
    )
    if not all(isinstance(v, str) and v for v in (tf, source, zone_id)):
        return None
    try:
        bottom, top, poc = (float(meta[k]) for k in ("target_bottom", "target_top", "target_poc"))
        start, confirmed = (int(meta[k]) for k in ("target_start_ts", "target_confirmed_ts"))
    except KeyError, TypeError, ValueError, OverflowError:
        return None
    if not (
        all(math.isfinite(v) for v in (bottom, top, poc))
        and 0 < bottom <= poc <= top
        and 0 <= start <= confirmed <= created_ms
    ):
        return None
    return TargetZoneDto(
        tf=str(tf),
        source=str(source),
        zone_id=str(zone_id),
        bottom=bottom,
        top=top,
        poc=poc,
        start_time=start // 1000,
        confirmed_time=confirmed // 1000,
    )


def _recover_target(pool: ReadOnlyPool, plan: LiveSignalDto) -> TargetZoneDto | None:
    """Resolve the exact historical ID and price only using closed bars at publication."""
    if plan.target_zone is not None:
        return plan.target_zone
    tf, source, zone_id = (
        plan.meta.get("target_tf"),
        plan.meta.get("target_source") or plan.meta.get("tp_source"),
        plan.meta.get("target_zone_id"),
    )
    if not all(isinstance(v, str) and v for v in (tf, source, zone_id)):
        return None
    native = "1d" if tf == "1w" else tf
    if not is_timeframe(native):
        return None
    step = TF_MS[native]
    cutoff = (plan.created_at_ms + 1) // step * step - step
    snap = load_market_snapshot(
        pool,
        plan.symbol,
        native,
        as_of_open_ts=cutoff,
        limit=CANONICAL_CALC_WINDOW,
        include_oi=False,
        include_force_orders=False,
    )
    if snap is None:
        return None
    bars = OHLCVArrays.from_snapshot(snap, include_oi=False)
    if tf == "1w":
        bars = closed_weeks(bars)
    if len(bars) == 0 or bars.close_ts is None or bars.close_ts[-1] > plan.created_at_ms:
        return None
    if tf != "1w" and int(bars.open_ts[-1]) != cutoff:
        return None
    zones = compute_liquidity_detector(bars, symbol=plan.symbol, tf=str(tf)).zones
    z = next((z for z in zones if z.zone_id == zone_id), None)
    if z is None:
        return None
    if source == "PP":
        if z.kind != "PP":
            return None
        price = z.bottom if plan.direction == "LONG" else z.top
    elif source in ("SAME_TF_POC", "HTF_POC") and z.kind != "PP":
        price = z.poc
    else:
        return None
    inst = pool.fetchone("SELECT tick_size FROM instruments WHERE symbol=?", (plan.symbol,))
    tolerance = float(inst["tick_size"]) / 2 + 1e-12 if inst else 1e-12
    if abs(price - plan.tp_price) > tolerance:
        return None
    return TargetZoneDto(
        tf=str(tf),
        source=str(source),
        zone_id=z.zone_id,
        bottom=z.bottom,
        top=z.top,
        poc=z.poc,
        start_time=z.start_ts // 1000,
        confirmed_time=z.confirmed_ts // 1000,
        reconstructed=True,
    )


def plan_row_to_dto(
    row: sqlite3.Row,
    execution: tuple[str, float] | None = None,
) -> tuple[LiveSignalDto, str]:
    entry = float(row["entry_price"])
    sl = float(row["sl_price"])
    stop_pct = abs(entry - sl) / entry * 100 if entry > 0 else 0.0
    meta_dict: dict[str, Any] = {}
    try:
        raw_meta = loads(str(row["meta_json"] or "{}"))
        if isinstance(raw_meta, dict):
            meta_dict = raw_meta
    except (ValueError, TypeError) as exc:
        LOGGER.warning("Invalid plan metadata: %s", exc)

    keys = row.keys()
    exec_status, filled = execution if execution else (None, 0.0)
    outcome = row["outcome_status"] if "outcome_status" in keys else None
    plan_status = outcome or (
        "ARCHIVED" if meta_dict.get("policy_version") != "profile-2026" else "PENDING"
    )
    price = row["last_price"] if "last_price" in keys else None
    atr = meta_dict.get("atr")
    dto = LiveSignalDto(
        plan_id=str(row["plan_id"]),
        symbol=str(row["symbol"]),
        tf=str(row["tf"]),
        strategy=str(row["strategy"]),
        strategy_bar_ts=int(row["strategy_bar_ts"]),
        direction=str(row["direction"]),
        entry_mode=meta_dict.get("entry_mode", str(row["entry_mode"])),
        entry_price=entry,
        sl_price=sl,
        tp_price=float(row["tp_price"]),
        stop_pct=stop_pct,
        price_precision=row["price_precision"] if "price_precision" in keys else None,
        created_at_ms=int(row["created_at_ms"]),
        is_active=plan_status in ("ACTIVE", "PENDING"),
        cancel_reason=row["cancel_reason"] if "cancel_reason" in keys else None,
        distance_pct=abs(price - entry) * 100 / price if price else meta_dict.get("distance_pct"),
        distance_atr=abs(price - entry) / atr if price and atr else meta_dict.get("distance_atr"),
        execution_status=exec_status,
        outcome_status=row["outcome_status"] if "outcome_status" in keys else None,
        outcome_r=row["outcome_r"] if "outcome_r" in keys else None,
        outcome_tp1_hit="outcome_tp1_hit" in keys and bool(row["outcome_tp1_hit"]),
        same_bar_conflict="same_bar_conflict" in keys and bool(row["same_bar_conflict"]),
        filled_bar_ts=row["filled_bar_ts"] if "filled_bar_ts" in keys else None,
        filled_at_ms=row["filled_at_ms"] if "filled_at_ms" in keys else None,
        resolved_at_ms=row["resolved_at_ms"] if "resolved_at_ms" in keys else None,
        resolved_price=row["resolved_price"] if "resolved_price" in keys else None,
        tp1_hit_at_ms=row["tp1_hit_at_ms"] if "tp1_hit_at_ms" in keys else None,
        target_zone=_persisted_target(meta_dict, int(row["created_at_ms"])),
        filled_amount=filled,
        reason=str(row["reason"]),
        meta=meta_dict,
    )
    return dto, plan_status


def _facts_from_bundle(
    bundle: IndicatorBundle, precision: int
) -> tuple[list[DecisionFactDto], dict[str, Any]]:
    """Build exact indicator observations & metrics via the single canonical projection."""
    raw_facts, metrics = build_indicator_facts_and_metrics(
        ohlcv=bundle.ohlcv,
        liq=bundle.liq,
        hm=bundle.hm,
        neon=bundle.neon,
        disb=bundle.disb,
        div=bundle.div,
        pd_res=bundle.pd_res,
        oi_valid_last=bool(bundle.oi_available),
        rev=bundle.rev,
        market=bundle.market,
        tf=bundle.tf,
        price_precision=precision,
    )
    facts = [
        DecisionFactDto(
            module=str(f["module"]),
            label=str(f["label"]),
            detail=str(f["detail"]),
            tone=str(f.get("tone", "neutral")),
        )
        for f in raw_facts
    ]
    if bundle.market == "spot":
        facts.sort(key=lambda fact: "Зоны разворота" not in fact.module)
    return facts, metrics


def _parse_facts(raw_json: str, precision: int) -> list[DecisionFactDto]:
    try:
        items = loads(raw_json)
        if not isinstance(items, list):
            return []
        for item in items:
            if not isinstance(item, dict):
                continue
            if item.get("module") == "Liquidity":
                item["detail"] = re.sub(
                    r"^(\d+) нерасторгованных",
                    lambda m: zone_count(int(m[1])),
                    str(item.get("detail", "")),
                )
            if item.get("module") in ("BB(20,2)", "MA / EMA 200"):
                item["detail"] = re.sub(
                    r"\d+(?:\.\d+)?(?:[eE][+-]?\d+)?",
                    lambda m: f"{float(m[0]):.{precision}f}",
                    str(item.get("detail", "")),
                )
        return [
            DecisionFactDto(
                module=str(it.get("module", "")),
                label=str(it.get("label", "")),
                detail=str(it.get("detail", "")),
                tone=str(it.get("tone", "neutral")),
            )
            for it in items
            if isinstance(it, dict)
        ]
    except (ValueError, TypeError, OverflowError) as exc:
        LOGGER.warning("Invalid decision facts: %s", exc)
        return []


def _parse_reasons(raw_json: str, precision: int | None = None) -> list[dict[str, Any]]:
    try:
        items = loads(raw_json)
    except (TypeError, ValueError) as exc:
        LOGGER.warning("Invalid decision reasons: %s", exc)
        return []
    reasons = [it for it in items if isinstance(it, dict)] if isinstance(items, list) else []
    for reason in reasons:
        detail = reason.get("detail")
        if precision is not None and isinstance(detail, str) and " POC " in detail:
            # Historical traces predate instrument-specific formatting.
            reason["detail"] = re.sub(
                r"(?<= POC )\d+(?:\.\d+)?(?:[eE][+-]?\d+)?",
                lambda match: f"{float(match[0]):.{precision}f}",
                detail,
            )
    return reasons


def _parse_metrics(raw_json: str) -> dict[str, Any]:
    try:
        obj = loads(raw_json)
        return obj if isinstance(obj, dict) else {}
    except (TypeError, ValueError) as exc:
        LOGGER.warning("Invalid decision metrics: %s", exc)
        return {}


def _build_strategy_summaries(
    *,
    tf: str,
    verdict: str,
    reasons: list[dict[str, Any]],
    active_plan: LiveSignalDto | None,
) -> list[StrategyDecisionDto]:
    """Translate structured per-strategy collector decisions into human-readable cards."""
    out: list[StrategyDecisionDto] = []
    by_strategy: dict[str, dict[str, Any]] = {}
    general_codes: list[str] = []
    for r in reasons:
        strat = r.get("strategy")
        if isinstance(strat, str) and strat:
            by_strategy[strat] = r
        elif r.get("code"):
            general_codes.append(str(r["code"]))
    fallback_code = "NO_SETUP" if verdict == "NO_SETUP" else "WATCH"
    general_reason = general_codes[0] if general_codes else fallback_code

    for strat_key, label, allowed in (
        ("profile_strategy", "Профиль рынка", ("15m", "1h", "4h", "1d")),
    ):
        if active_plan is not None and active_plan.strategy == strat_key:
            net_rr_raw = active_plan.meta.get("net_rr")
            net_rr = float(net_rr_raw) if isinstance(net_rr_raw, (int, float)) else None
            out.append(
                StrategyDecisionDto(
                    strategy=strat_key,
                    label=label,
                    status="PLAN_FORMED",
                    direction=active_plan.direction,
                    reason_code="PLAN_FORMED",
                    reason_text=active_plan.reason,
                    detail=active_plan.reason,
                    setup_class=active_plan.meta.get("setup_class"),
                    best_candidate_zone_id=active_plan.meta.get("zone_id"),
                    nearest_obstacle_price=active_plan.meta.get("nearest_obstacle_price"),
                    nearest_obstacle_r=active_plan.meta.get("nearest_obstacle_r"),
                    observed=by_strategy.get(strat_key, {}).get("observed") or {},
                    threshold=by_strategy.get(strat_key, {}).get("threshold") or {},
                    entry_price=active_plan.entry_price,
                    sl_price=active_plan.sl_price,
                    tp_price=active_plan.tp_price,
                    net_rr=net_rr,
                    zone_id=(
                        str(active_plan.meta["zone_id"])
                        if active_plan.meta.get("zone_id")
                        else None
                    ),
                    trigger_type=(
                        str(active_plan.meta["trigger_type"])
                        if active_plan.meta.get("trigger_type")
                        else None
                    ),
                    linked_plan_id=active_plan.plan_id,
                )
            )
            continue

        rec = by_strategy.get(strat_key)
        if rec is not None:
            code = str(rec.get("code") or fallback_code)
            detail = str(rec.get("detail") or "") or _REASON_LABELS.get(
                code, _VERDICT_LABELS.get(verdict, verdict)
            )
            out.append(
                StrategyDecisionDto(
                    strategy=strat_key,
                    label=label,
                    status=str(rec.get("status") or "WATCH"),
                    direction=str(rec["direction"]) if rec.get("direction") else None,
                    reason_code=code,
                    reason_text=detail,
                    detail=detail,
                    observed=rec.get("observed") or {},
                    threshold=rec.get("threshold") or {},
                    best_candidate_zone_id=rec.get("best_candidate_zone_id") or rec.get("zone_id"),
                    nearest_obstacle_price=rec.get("nearest_obstacle_price"),
                    nearest_obstacle_r=rec.get("nearest_obstacle_r"),
                    setup_class=rec.get("setup_class"),
                    zone_id=str(rec["zone_id"]) if rec.get("zone_id") else None,
                    trigger_type=str(rec["trigger_type"]) if rec.get("trigger_type") else None,
                    linked_plan_id=(
                        str(rec["linked_plan_id"]) if rec.get("linked_plan_id") else None
                    ),
                )
            )
        elif tf not in allowed:
            out.append(
                StrategyDecisionDto(
                    strategy=strat_key,
                    label=label,
                    status="NO_STRATEGY_TF",
                    reason_code="TF_NOT_ALLOWED",
                    reason_text=f"ТФ {tf} не используется стратегией ({'/'.join(allowed)})",
                )
            )
        else:
            out.append(
                StrategyDecisionDto(
                    strategy=strat_key,
                    label=label,
                    status=verdict if verdict in ("REJECTED", "CONFLICT") else "WATCH",
                    reason_code=general_reason,
                    reason_text=_REASON_LABELS.get(
                        general_reason, _VERDICT_LABELS.get(verdict, verdict)
                    ),
                )
            )
    return out


def indicator_range(pool: ReadOnlyPool, bundle: IndicatorBundle) -> dict[str, Any]:
    """Project only the recorded decision for this exact candle into the chart."""
    if bundle.market != "futures" or bundle.tf not in TRADING_TFS:
        return {}
    row = load_decision_trace_by_bar(
        pool, bundle.symbol, bundle.market, bundle.tf, bundle.bar_open_ts
    )
    if row is None:
        return {}
    return _range_fields(_parse_reasons(row["reasons_json"]), bundle)


def _range_fields(
    reasons: list[dict[str, Any]],
    bundle: IndicatorBundle | None = None,
) -> dict[str, Any]:
    for record in reasons:
        if record.get("code") != "RANGE_MIDDLE":
            continue
        observed = record.get("observed") or {}
        keys = ("range_top", "range_bottom", "range_start_ts")
        if all(observed.get(k) is not None for k in keys):
            return {k: observed[k] for k in keys}
        # Pre-migration traces recorded only the normalized position.
        if bundle is not None and (box := current_accumulation(bundle.ohlcv)):
            return {
                "range_top": box.top,
                "range_bottom": box.bottom,
                "range_start_ts": int(bundle.ohlcv.open_ts[box.start_idx]),
            }
    return {}


def build_decision_trace(
    rt: DeliveryRuntime,
    *,
    symbol: str | None = None,
    market: MarketKind = "futures",
    tf: str = "1h",
    plan_id: str | None = None,
    bar_ts: int | None = None,
) -> DecisionTraceResponse:
    """Return authoritative DecisionTrace from market.db (current bar OR historical event)."""
    now_ms = int(time.time() * 1000)

    # Mode 1: Historical event lookup by plan_id
    if plan_id:
        plan_row = rt.market_pool.fetchone(
            "SELECT p.*,o.status AS outcome_status,o.result_r AS outcome_r,o.cancel_reason,"
            "o.tp1_hit AS outcome_tp1_hit,o.same_bar_conflict,o.filled_bar_ts,o.filled_at_ms,"
            "o.resolved_at_ms,o.resolved_price,o.tp1_hit_at_ms,"
            " q.last_price FROM trade_plans p LEFT JOIN latest_quotes q USING(symbol) "
            "LEFT JOIN signal_outcomes o USING(plan_id) WHERE p.plan_id = ? LIMIT 1;",
            (plan_id,),
        )
        trace_row = load_decision_trace_by_plan_id(rt.market_pool, plan_id)
        source_row = plan_row if plan_row is not None else trace_row
        if source_row is None:
            raise HTTPException(status_code=404, detail=f"Plan {plan_id} not found")

        eff_sym = str(source_row["symbol"])
        eff_tf = str(source_row["tf"])
        eff_market: MarketKind = (
            "spot" if (trace_row is not None and str(trace_row["market"]) == "spot") else "futures"
        )
        tf_lit: Timeframe = eff_tf if is_timeframe(eff_tf) else "1h"
        bar_open_ms = (
            int(trace_row["bar_open_ts"])
            if trace_row is not None
            else int(source_row["strategy_bar_ts"])
        )
        bar_close_ms = (
            int(trace_row["bar_close_ts"])
            if trace_row is not None
            else bar_open_ms + TF_MS[tf_lit] - 1
        )
        mctx = load_market_context(rt.market_pool, eff_sym)
        mctx.btc = btc_context(rt.market_pool, bar_close_ms)
        exec_status = rt.get_plan_execution_status(plan_id)

        active_plan: LiveSignalDto | None = None
        plan_status: str | None = None
        if plan_row is not None:
            active_plan, plan_status = plan_row_to_dto(plan_row, exec_status)
            active_plan.target_zone = _recover_target(rt.market_pool, active_plan)

        if trace_row is not None:
            facts = _parse_facts(str(trace_row["observations_json"]), mctx.price_precision)
            reasons = _parse_reasons(str(trace_row["reasons_json"]), mctx.price_precision)
            metrics = _parse_metrics(str(trace_row["metrics_json"]))
            verdict = str(trace_row["verdict"])
            evaluated_at_ms = int(trace_row["evaluated_at_ms"])
            calc_window = int(trace_row["calc_window"])
        else:
            # Historical historical plan persisted before decision_traces table existed
            facts = []
            metrics = {}
            try:
                bundle = rt.get_or_compute_indicators(
                    eff_sym, eff_tf, market=eff_market, as_of_open_ts=bar_open_ms
                )
                facts, metrics = _facts_from_bundle(bundle, mctx.price_precision)
            except HTTPException as exc:
                LOGGER.warning(
                    "Historical candle context unavailable for %s: %s", plan_id, exc.detail
                )
            reasons = []
            verdict = "PLAN_FORMED"
            evaluated_at_ms = int(plan_row["created_at_ms"]) if plan_row is not None else 0
            calc_window = CANONICAL_CALC_WINDOW

        trace_source = "collector" if trace_row is not None else "reconstructed"
        return DecisionTraceResponse(
            symbol=eff_sym,
            market=eff_market,
            tf=eff_tf,
            mode="historical",
            source=trace_source,
            **_range_fields(reasons),
            bar_time=bar_open_ms // 1000,
            bar_close_time=bar_close_ms // 1000,
            evaluated_at_ms=evaluated_at_ms,
            calc_window=calc_window,
            verdict=verdict,
            verdict_label=decision_label(verdict, active_plan, metrics),
            plan_id=plan_id,
            plan_status=plan_status,
            facts=facts,
            strategies=_build_strategy_summaries(
                tf=eff_tf, verdict=verdict, reasons=reasons, active_plan=active_plan
            ),
            active_plan=active_plan,
            metrics=metrics,
            market_context=mctx,
        )

    if not symbol:
        raise HTTPException(status_code=400, detail="Either symbol or plan_id is required")

    mctx = load_market_context(rt.market_pool, symbol)
    eff_tf = "1d" if market == "spot" else tf
    as_of_ms = bar_ts * 1000 if (bar_ts is not None and bar_ts < 10_000_000_000) else bar_ts
    mode = "historical" if as_of_ms is not None else "latest"

    bundle = rt.get_or_compute_indicators(
        symbol,
        eff_tf,
        market=market,
        limit=CANONICAL_CALC_WINDOW,
        as_of_open_ts=as_of_ms,
    )
    bar_open_ms = bundle.bar_open_ts
    bar_close_ms = bundle.bar_close_ts
    if market == "futures":
        mctx.btc = btc_context(rt.market_pool, bar_close_ms)
    bundle_facts, bundle_metrics = _facts_from_bundle(bundle, mctx.price_precision)

    if market == "futures" and eff_tf in TF_MS and eff_tf not in TRADING_TFS:
        bundle_metrics["higher_timeframes"] = cached_summary(
            rt.market_pool,
            symbol,
            cast(Timeframe, eff_tf),
            bar_close_ms,
            float(bundle_metrics["close"]),
        )

    # Non-trading TFs (5m, 30m) or Spot market: never form plans
    if market == "spot" or eff_tf not in TRADING_TFS:
        return DecisionTraceResponse(
            symbol=bundle.symbol if market == "spot" else symbol,
            market=market,
            tf=eff_tf,
            mode=mode,
            source="indicator_only",
            bar_time=bar_open_ms // 1000,
            bar_close_time=bar_close_ms // 1000,
            evaluated_at_ms=now_ms,
            calc_window=CANONICAL_CALC_WINDOW,
            verdict="NO_STRATEGY_TF",
            verdict_label=decision_label("NO_STRATEGY_TF", None, bundle_metrics)
            if market == "futures"
            else _VERDICT_LABELS["NO_STRATEGY_TF"],
            plan_id=None,
            plan_status=None,
            facts=bundle_facts,
            strategies=_build_strategy_summaries(
                tf=eff_tf, verdict="NO_STRATEGY_TF", reasons=[], active_plan=None
            ),
            active_plan=None,
            metrics=bundle_metrics,
            market_context=mctx,
        )

    # Trading TF on futures: read authoritative trace from market.db
    trace_row = load_decision_trace_by_bar(rt.market_pool, symbol, "futures", eff_tf, bar_open_ms)
    if trace_row is None and mode == "latest":
        latest_tr = load_latest_decision_trace(rt.market_pool, symbol, "futures", eff_tf)
        if latest_tr is not None and int(latest_tr["bar_open_ts"]) == bar_open_ms:
            trace_row = latest_tr

    if trace_row is not None:
        verdict = str(trace_row["verdict"])
        tr_plan_id = str(trace_row["plan_id"]) if trace_row["plan_id"] is not None else None
        active_plan = None
        plan_status = None
        if tr_plan_id:
            plan_row = rt.market_pool.fetchone(
                "SELECT p.*,o.status AS outcome_status,o.result_r AS outcome_r,o.cancel_reason,"
                "o.tp1_hit AS outcome_tp1_hit,o.same_bar_conflict,o.filled_bar_ts,o.filled_at_ms,"
                "o.resolved_at_ms,o.resolved_price,o.tp1_hit_at_ms,"
                " q.last_price FROM trade_plans p LEFT JOIN latest_quotes q USING(symbol) "
                "LEFT JOIN signal_outcomes o USING(plan_id) WHERE p.plan_id = ? LIMIT 1;",
                (tr_plan_id,),
            )
            if plan_row is not None:
                exec_status = rt.get_plan_execution_status(tr_plan_id)
                active_plan, plan_status = plan_row_to_dto(plan_row, exec_status)
                active_plan.target_zone = _recover_target(rt.market_pool, active_plan)
            else:
                # Hard invariant: never show PLAN_FORMED if the plan row doesn't exist in market.db
                verdict = "NO_DATA"
                tr_plan_id = None
        facts = (
            _parse_facts(str(trace_row["observations_json"]), mctx.price_precision) or bundle_facts
        )
        reasons = _parse_reasons(str(trace_row["reasons_json"]), mctx.price_precision)
        metrics = _parse_metrics(str(trace_row["metrics_json"]))
        if "bb_percentile" not in metrics:
            # Preserve the recorded verdict. Enrich historical bars from closed data as of that bar.
            metrics = {**metrics, **bundle_metrics}
            facts = bundle_facts
            metrics["higher_timeframes"] = cached_summary(
                rt.market_pool,
                symbol,
                cast(Timeframe, eff_tf),
                bar_close_ms,
                float(bundle_metrics["close"]),
            )
        return DecisionTraceResponse(
            symbol=symbol,
            market="futures",
            tf=eff_tf,
            mode=mode,
            source="collector",
            **_range_fields(reasons, bundle),
            bar_time=bar_open_ms // 1000,
            bar_close_time=bar_close_ms // 1000,
            evaluated_at_ms=int(trace_row["evaluated_at_ms"]),
            calc_window=int(trace_row["calc_window"]),
            verdict=verdict,
            verdict_label=decision_label(verdict, active_plan, metrics),
            plan_id=tr_plan_id,
            plan_status=plan_status,
            facts=facts,
            strategies=_build_strategy_summaries(
                tf=eff_tf, verdict=verdict, reasons=reasons, active_plan=active_plan
            ),
            active_plan=active_plan,
            metrics=metrics,
            market_context=mctx,
        )

    bundle_metrics["higher_timeframes"] = cached_summary(
        rt.market_pool,
        symbol,
        cast(Timeframe, eff_tf),
        bar_close_ms,
        float(bundle_metrics["close"]),
    )
    # Check if a real persisted trade_plan exists for this exact bar (pre-upgrade plan)
    plan_row = rt.market_pool.fetchone(
        """
        SELECT p.*,o.status AS outcome_status,o.result_r AS outcome_r,o.cancel_reason,
               o.tp1_hit AS outcome_tp1_hit,o.same_bar_conflict,o.filled_bar_ts,o.filled_at_ms,
               o.resolved_at_ms,o.resolved_price,o.tp1_hit_at_ms,q.last_price
        FROM trade_plans p LEFT JOIN latest_quotes q USING(symbol)
        LEFT JOIN signal_outcomes o USING(plan_id)
        WHERE p.symbol = ? AND p.tf = ? AND p.strategy_bar_ts = ?
        ORDER BY p.created_at_ms DESC
        LIMIT 1;
        """,
        (symbol, eff_tf, bar_open_ms),
    )
    if plan_row is not None:
        pid = str(plan_row["plan_id"])
        exec_status = rt.get_plan_execution_status(pid)
        active_plan, plan_status = plan_row_to_dto(plan_row, exec_status)
        active_plan.target_zone = _recover_target(rt.market_pool, active_plan)
        return DecisionTraceResponse(
            symbol=symbol,
            market="futures",
            tf=eff_tf,
            mode=mode,
            source="reconstructed",
            bar_time=bar_open_ms // 1000,
            bar_close_time=bar_close_ms // 1000,
            evaluated_at_ms=active_plan.created_at_ms,
            calc_window=CANONICAL_CALC_WINDOW,
            verdict="PLAN_FORMED",
            verdict_label=decision_label("PLAN_FORMED", active_plan, bundle_metrics),
            plan_id=pid,
            plan_status=plan_status,
            facts=bundle_facts,
            strategies=_build_strategy_summaries(
                tf=eff_tf, verdict="PLAN_FORMED", reasons=[], active_plan=active_plan
            ),
            active_plan=active_plan,
            metrics=bundle_metrics,
            market_context=mctx,
        )

    # No collector trace or persisted plan on this bar -> honest NO_DATA (never PLAN_FORMED)
    return DecisionTraceResponse(
        symbol=symbol,
        market="futures",
        tf=eff_tf,
        mode=mode,
        source="no_data",
        bar_time=bar_open_ms // 1000,
        bar_close_time=bar_close_ms // 1000,
        evaluated_at_ms=0,
        calc_window=CANONICAL_CALC_WINDOW,
        verdict="NO_DATA",
        verdict_label=decision_label("NO_DATA", None, bundle_metrics),
        plan_id=None,
        plan_status=None,
        facts=bundle_facts,
        strategies=_build_strategy_summaries(
            tf=eff_tf, verdict="NO_DATA", reasons=[], active_plan=None
        ),
        active_plan=None,
        metrics=bundle_metrics,
        market_context=mctx,
    )
