"""Authoritative DecisionTrace reader & explainability contract for pt-delivery.

Hard invariant:
- pt-delivery NEVER invents `PLAN_FORMED`, `plan_id`, or `expires_at_ms`.
- All trading verdicts on `15m`, `1d`, `1h`, `4h` come strictly from `decision_traces`
  and `trade_plans` persisted by `pt-collector` in `market.db`.
- Non-trading timeframes (`5m`, `30m`) and `spot` market return `NO_STRATEGY_TF` with
  canonical 500-bar indicator observations and zero synthetic plans.
"""

from __future__ import annotations

import re
import sqlite3
import time
from typing import TYPE_CHECKING, Any, cast

from fastapi import HTTPException

from pt_platform.core.json_codec import loads
from pt_platform.core.types import TF_MS, MarketKind, Timeframe
from pt_platform.delivery.schemas import (
    DecisionFactDto,
    DecisionTraceResponse,
    LiveSignalDto,
    MarketContextDto,
    StrategyDecisionDto,
)
from pt_platform.indicators.liquidity_detector import current_accumulation
from pt_platform.storage.db import ReadOnlyPool
from pt_platform.storage.market_store import (
    CANONICAL_CALC_WINDOW,
    load_decision_trace_by_bar,
    load_decision_trace_by_plan_id,
    load_latest_decision_trace,
)
from pt_platform.strategies.btc_context import btc_context
from pt_platform.strategies.common import (
    StrategyPolicy,
    build_indicator_facts_and_metrics,
    is_direction_allowed,
    zone_count,
)
from pt_platform.strategies.higher_timeframes import HigherTimeframes

if TYPE_CHECKING:
    from pt_platform.delivery.runtime import DeliveryRuntime, IndicatorBundle

TRADING_TFS: frozenset[str] = frozenset({"15m", "1h", "4h", "1d"})

_REASON_LABELS: dict[str, str] = {
    "SHORT_LOW_VOLUME": "SHORT отклонён: объём 24ч ниже порога",
    "STALE_MARKET_DATA": "Нет свежего объёма за 24ч",
    "NO_CONFLUENCE": "Зона TRAP без подтверждения (нет дивергенции / Neon / Disbalance)",
    "INVALIDATED_WICK": "Свеча уже пробила стоп-уровень зоны",
    "STOP_TOO_FEW_TICKS": "До стопа меньше пяти тиков",
    "STOP_OR_RR": "Стоп-лосс вне [0.5%..7%] или чистый R:R ниже 1.5",
    "NEAR_OBSTACLE": "Близкое встречное препятствие не даёт требуемого R:R",
    "FALLING_KNIFE": "Защита от контртрендового LONG на свече обвала без удержания",
    "COOLDOWN": "Активен кулдаун по зоне/направлению",
    "WIDE_CANDLE": "Аномально широкая свеча относительно предыдущего ATR",
    "CONFLICT_RESOLVED": "Конфликт стратегий разрешён в пользу более приоритетного плана",
    "EXPIRED_BEFORE_PUBLISH": "Срок сигнала истёк до публикации",
    "ZONE_TOO_FAR": "Цена далеко от активных зон (ожидание подхода)",
    "MICRO_BASE_SKIPPED": "Только микро-базы вне старшей конструкции",
    "WEAK_REACTION": "Первое касание зоны без подтверждённой свечной реакции",
    "NO_CANDIDATE_ZONES": "Нет активных нерасторгованных зон ликвидности",
    "DIAMOND_ONLY": "Только грейд DIAMOND (вход от GOLDEN/SNIPER)",
    "NO_PEAK_DUMP_EVENT": "Нет экстремума истощения Peak & Dump",
    "TF_NOT_ALLOWED": "Таймфрейм не используется стратегией",
}

_VERDICT_LABELS: dict[str, str] = {
    "PLAN_FORMED": "Торговый план сформирован",
    "WATCH": "Наблюдение",
    "REJECTED": "Отклонено фильтром риска",
    "COOLDOWN": "Кулдаун по паре",
    "CONFLICT": "Конфликт стратегий",
    "NO_SETUP": "Нет торгового сетапа",
    "NO_STRATEGY_TF": "Неторговый ТФ (только анализ)",
    "NO_DATA": "Ожидание закрытия свечи коллектором",
}


_VOLUME_FRESHNESS_MAX_AGE_MS = 600_000


def load_market_context(
    market_pool: ReadOnlyPool,
    symbol: str,
    policy: StrategyPolicy | None = None,
) -> MarketContextDto:
    """Load live market context with separate ticker/mark/OI clocks and strict SHORT freshness."""
    pol = policy or StrategyPolicy()
    now_ms = int(time.time() * 1000)

    # Resolve futures symbol if a spot symbol like BTC/USDT was passed
    lookup_sym = symbol if ":" in symbol else f"{symbol}:USDT"
    inst = market_pool.fetchone(
        """
        SELECT tradable_on_bingx, tradable_on_bingx_live,
               tradable_on_bingx_vst, price_precision, updated_at_ms
        FROM instruments WHERE symbol = ?;
        """,
        (lookup_sym,),
    )
    bingx = bool(inst["tradable_on_bingx"]) if inst is not None else False
    bingx_live = bool(inst["tradable_on_bingx_live"]) if inst is not None else False
    bingx_vst = bool(inst["tradable_on_bingx_vst"]) if inst is not None else False

    vol_24h = 0.0
    ts_ticker_ms = 0
    ts_mark_ms = 0
    ts_oi_ms = 0
    last_price: float | None = None
    pct_24h: float | None = None
    funding_rate: float | None = None
    next_funding_ts: int | None = None
    oi: float | None = None
    oi_usdt: float | None = None

    lq = market_pool.fetchone(
        """
        SELECT last_price, price_change_pct_24h, volume_24h_usdt, ts_ticker_ms,
               mark_price, index_price, funding_rate, next_funding_ts, ts_mark_ms,
               open_interest, open_interest_usdt, ts_oi_ms
        FROM latest_quotes
        WHERE symbol = ?;
        """,
        (lookup_sym,),
    )
    if lq is not None:
        ts_ticker_ms = int(lq["ts_ticker_ms"] or 0)
        ts_mark_ms = int(lq["ts_mark_ms"] or 0)
        ts_oi_ms = int(lq["ts_oi_ms"] or 0)
        if lq["last_price"] is not None:
            last_price = float(lq["last_price"])
        if lq["price_change_pct_24h"] is not None:
            pct_24h = float(lq["price_change_pct_24h"])
        if lq["volume_24h_usdt"] is not None and float(lq["volume_24h_usdt"]) > 0:
            vol_24h = float(lq["volume_24h_usdt"])
        if lq["funding_rate"] is not None:
            funding_rate = float(lq["funding_rate"])
        if lq["next_funding_ts"] is not None:
            next_funding_ts = int(lq["next_funding_ts"])
        if lq["open_interest"] is not None:
            oi = float(lq["open_interest"])
        if lq["open_interest_usdt"] is not None:
            oi_usdt = float(lq["open_interest_usdt"])
    oi_delta_pct: float | None = None
    oi_rows = market_pool.fetchall(
        """
        SELECT open_interest, open_interest_usdt, ts_ms FROM market_context
        WHERE symbol = ? AND open_interest IS NOT NULL AND open_interest > 0
        ORDER BY ts_ms DESC
        LIMIT 30;
        """,
        (lookup_sym,),
    )
    if oi is not None and len(oi_rows) >= 2:
        newest_oi = oi
        oldest_oi = float(oi_rows[-1]["open_interest"])
        if oldest_oi > 0:
            oi_delta_pct = round(((newest_oi - oldest_oi) / oldest_oi) * 100.0, 2)

    vol_age_ms = max(now_ms - ts_ticker_ms, 0) if ts_ticker_ms > 0 else 0
    volume_fresh = (
        0 < ts_ticker_ms <= now_ms
        and vol_24h > 0.0
        and vol_age_ms <= _VOLUME_FRESHNESS_MAX_AGE_MS
    )
    if not volume_fresh:
        short_allowed = False
        short_block_reason = "STALE_VOLUME"
    elif not is_direction_allowed(direction="SHORT", volume_24h_usdt=vol_24h, policy=pol):
        short_allowed = False
        short_block_reason = "LOW_VOLUME"
    else:
        short_allowed = True
        short_block_reason = ""

    return MarketContextDto(
        symbol=symbol,
        last_price=last_price,
        last_price_ts_ms=ts_ticker_ms,
        price_change_pct_24h=pct_24h,
        volume_24h_usdt=vol_24h,
        volume_age_ms=vol_age_ms,
        volume_fresh=volume_fresh,
        ts_ticker_ms=ts_ticker_ms,
        ts_mark_ms=ts_mark_ms,
        ts_oi_ms=ts_oi_ms,
        open_interest=oi,
        open_interest_usdt=oi_usdt,
        oi_delta_pct=oi_delta_pct,
        funding_rate=funding_rate,
        next_funding_ts_ms=next_funding_ts,
        price_precision=int(inst["price_precision"]) if inst else 8,
        short_allowed=short_allowed,
        short_block_reason=short_block_reason,
        short_min_volume_usdt=pol.min_short_volume_24h_usdt,
        tradable_on_bingx=bingx,
        tradable_on_bingx_live=bingx_live,
        tradable_on_bingx_vst=bingx_vst,
    )


def plan_row_to_dto(
    row: sqlite3.Row,
    now_ms: int,
    execution: tuple[str, float] | None = None,
) -> tuple[LiveSignalDto, str]:
    entry = float(row["entry_price"])
    sl = float(row["sl_price"])
    expires_at_ms = int(row["expires_at_ms"])
    stop_pct = round(abs(entry - sl) / max(entry, 1e-12) * 100.0, 2)
    meta_dict: dict[str, Any] = {}
    try:
        raw_meta = loads(str(row["meta_json"] or "{}"))
        if isinstance(raw_meta, dict):
            meta_dict = raw_meta
    except Exception:
        meta_dict = {}

    exec_status, filled = execution if execution else (None, 0.0)
    if exec_status not in (None, "UNAVAILABLE"):
        plan_status = "CONSUMED"
    elif meta_dict.get("policy_version") != "profile-2026":
        plan_status = "ARCHIVED"
    elif expires_at_ms > now_ms:
        plan_status = "ACTIVE"
    else:
        plan_status = "EXPIRED"

    keys = row.keys()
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
        expires_at_ms=expires_at_ms,
        is_active=(plan_status == "ACTIVE"),
        execution_status=exec_status,
        outcome_status=row["outcome_status"] if "outcome_status" in keys else None,
        outcome_r=row["outcome_r"] if "outcome_r" in keys else None,
        outcome_tp1_hit="outcome_tp1_hit" in keys and bool(row["outcome_tp1_hit"]),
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
    except Exception:
        return []


def _parse_reasons(raw_json: str, precision: int | None = None) -> list[dict[str, Any]]:
    try:
        items = loads(raw_json)
    except (TypeError, ValueError):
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
    except Exception:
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
    legacy_codes: list[str] = []
    for r in reasons:
        strat = r.get("strategy")
        if isinstance(strat, str) and strat:
            by_strategy[strat] = r
        elif r.get("code"):
            legacy_codes.append(str(r["code"]))
    fallback_code = "NO_SETUP" if verdict == "NO_SETUP" else "WATCH"
    legacy_top = legacy_codes[0] if legacy_codes else fallback_code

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
                    cooldown_remaining_ms=int(rec.get("cooldown_remaining_ms") or 0),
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
                    status=verdict if verdict in ("REJECTED", "COOLDOWN", "CONFLICT") else "WATCH",
                    reason_code=legacy_top,
                    reason_text=_REASON_LABELS.get(
                        legacy_top, _VERDICT_LABELS.get(verdict, verdict)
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
    reasons: list[dict[str, Any]], bundle: IndicatorBundle | None = None,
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
                "range_top": box.top, "range_bottom": box.bottom,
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
            "SELECT * FROM trade_plans WHERE plan_id = ? LIMIT 1;",
            (plan_id,),
        )
        trace_row = load_decision_trace_by_plan_id(rt.market_pool, plan_id)
        if plan_row is None and trace_row is None:
            raise HTTPException(status_code=404, detail=f"Plan {plan_id} not found")

        eff_sym = str(plan_row["symbol"]) if plan_row is not None else str(trace_row["symbol"])  # type: ignore[index]
        eff_tf = str(plan_row["tf"]) if plan_row is not None else str(trace_row["tf"])  # type: ignore[index]
        eff_market: MarketKind = (
            "spot" if (trace_row is not None and str(trace_row["market"]) == "spot") else "futures"
        )
        tf_lit: Timeframe = eff_tf if eff_tf in TF_MS else "1h"  # type: ignore[assignment]
        bar_open_ms = (
            int(trace_row["bar_open_ts"])
            if trace_row is not None
            else int(plan_row["strategy_bar_ts"])  # type: ignore[index]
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
        expires_at_ms = 0
        if plan_row is not None:
            active_plan, plan_status = plan_row_to_dto(plan_row, now_ms, exec_status)
            expires_at_ms = active_plan.expires_at_ms

        if trace_row is not None:
            facts = _parse_facts(str(trace_row["observations_json"]), mctx.price_precision)
            reasons = _parse_reasons(str(trace_row["reasons_json"]), mctx.price_precision)
            metrics = _parse_metrics(str(trace_row["metrics_json"]))
            verdict = str(trace_row["verdict"])
            evaluated_at_ms = int(trace_row["evaluated_at_ms"])
            calc_window = int(trace_row["calc_window"])
        else:
            # Legacy historical plan persisted before decision_traces table existed
            facts = []
            metrics = {}
            try:
                bundle = rt.get_or_compute_indicators(
                    eff_sym, eff_tf, market=eff_market, as_of_open_ts=bar_open_ms
                )
                facts, metrics = _facts_from_bundle(bundle, mctx.price_precision)
            except HTTPException:
                pass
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
            verdict_label=_VERDICT_LABELS.get(verdict, verdict),
            plan_id=plan_id,
            plan_status=plan_status,
            expires_at_ms=expires_at_ms,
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
        bundle_metrics["higher_timeframes"] = HigherTimeframes(rt.market_pool).load(
            symbol, cast(Timeframe, eff_tf), bar_close_ms
        ).summary()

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
            verdict_label=_VERDICT_LABELS["NO_STRATEGY_TF"],
            plan_id=None,
            plan_status=None,
            expires_at_ms=0,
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
        expires_at_ms = int(trace_row["expires_at_ms"] or 0)
        if tr_plan_id:
            plan_row = rt.market_pool.fetchone(
                "SELECT * FROM trade_plans WHERE plan_id = ? LIMIT 1;",
                (tr_plan_id,),
            )
            if plan_row is not None:
                exec_status = rt.get_plan_execution_status(tr_plan_id)
                active_plan, plan_status = plan_row_to_dto(plan_row, now_ms, exec_status)
                expires_at_ms = active_plan.expires_at_ms
            else:
                # Hard invariant: never show PLAN_FORMED if the plan row doesn't exist in market.db
                verdict = "NO_DATA"
                tr_plan_id = None
                expires_at_ms = 0
        facts = _parse_facts(
            str(trace_row["observations_json"]), mctx.price_precision
        ) or bundle_facts
        reasons = _parse_reasons(str(trace_row["reasons_json"]), mctx.price_precision)
        metrics = _parse_metrics(str(trace_row["metrics_json"]))
        if "bb_percentile" not in metrics:
            # Preserve the recorded verdict. Enrich legacy bars from closed data as of that bar.
            metrics = {**metrics, **bundle_metrics}
            facts = bundle_facts
            metrics["higher_timeframes"] = HigherTimeframes(rt.market_pool).load(
                symbol, cast(Timeframe, eff_tf), bar_close_ms
            ).summary()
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
            verdict_label=_VERDICT_LABELS.get(verdict, verdict),
            plan_id=tr_plan_id,
            plan_status=plan_status,
            expires_at_ms=expires_at_ms,
            facts=facts,
            strategies=_build_strategy_summaries(
                tf=eff_tf, verdict=verdict, reasons=reasons, active_plan=active_plan
            ),
            active_plan=active_plan,
            metrics=metrics,
            market_context=mctx,
        )

    bundle_metrics["higher_timeframes"] = HigherTimeframes(rt.market_pool).load(
        symbol, cast(Timeframe, eff_tf), bar_close_ms
    ).summary()
    # Check if a real persisted trade_plan exists for this exact bar (pre-upgrade plan)
    plan_row = rt.market_pool.fetchone(
        """
        SELECT * FROM trade_plans
        WHERE symbol = ? AND tf = ? AND strategy_bar_ts = ?
        ORDER BY created_at_ms DESC
        LIMIT 1;
        """,
        (symbol, eff_tf, bar_open_ms),
    )
    if plan_row is not None:
        pid = str(plan_row["plan_id"])
        exec_status = rt.get_plan_execution_status(pid)
        active_plan, plan_status = plan_row_to_dto(plan_row, now_ms, exec_status)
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
            verdict_label=_VERDICT_LABELS["PLAN_FORMED"],
            plan_id=pid,
            plan_status=plan_status,
            expires_at_ms=active_plan.expires_at_ms,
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
        verdict_label=_VERDICT_LABELS["NO_DATA"],
        plan_id=None,
        plan_status=None,
        expires_at_ms=0,
        facts=bundle_facts,
        strategies=_build_strategy_summaries(
            tf=eff_tf, verdict="NO_DATA", reasons=[], active_plan=None
        ),
        active_plan=None,
        metrics=bundle_metrics,
        market_context=mctx,
    )
