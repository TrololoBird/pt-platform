"""Authoritative DecisionTrace reader & explainability contract for pt-delivery.

Hard invariant:
- pt-delivery NEVER invents `PLAN_FORMED`, `plan_id`, or `expires_at_ms`.
- All trading verdicts on `15m`, `30m`, `1h`, `4h` come strictly from `decision_traces`
  and `trade_plans` persisted by `pt-collector` in `market.db`.
- Non-trading timeframes (`5m`, `1d`) and `spot` market return `NO_STRATEGY_TF` with
  canonical 500-bar indicator observations and zero synthetic plans.
"""

from __future__ import annotations

import sqlite3
import time
from typing import TYPE_CHECKING, Any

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
from pt_platform.storage.db import ReadOnlyPool
from pt_platform.storage.market_store import (
    CANONICAL_CALC_WINDOW,
    load_decision_trace_by_bar,
    load_decision_trace_by_plan_id,
    load_latest_decision_trace,
)
from pt_platform.strategies.common import StrategyPolicy, is_direction_allowed

if TYPE_CHECKING:
    from pt_platform.delivery.runtime import DeliveryRuntime, IndicatorBundle

TRADING_TFS: frozenset[str] = frozenset({"15m", "30m", "1h", "4h"})

_REASON_LABELS: dict[str, str] = {
    "SHORT_LOW_VOL": "SHORT заблокирован: объём 24ч ниже порога ликвидности",
    "NO_CONFLUENCE": "Зона TRAP без подтверждения (нет дивергенции / Neon / Disbalance)",
    "INVALIDATED_WICK": "Свеча уже пробила стоп-уровень зоны",
    "STOP_OR_RR": "Стоп-лосс вне [0.5%..7%] или чистый R:R ниже 1.5",
    "COOLDOWN": "Активен анти-спам кулдаун по паре и направлению",
    "WIDE_CANDLE": "Аномально широкая свеча относительно предыдущего ATR",
    "CONFLICT_RESOLVED": "Конфликт стратегий разрешён в пользу более приоритетного плана",
    "EXPIRED_BEFORE_PUBLISH": "Срок сигнала истёк до публикации",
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
        SELECT volume_24h_usdt, tradable_on_bingx, tradable_on_bingx_live,
               tradable_on_bingx_vst, updated_at_ms
        FROM instruments WHERE symbol = ?;
        """,
        (lookup_sym,),
    )
    vol_inst = float(inst["volume_24h_usdt"]) if inst is not None else 0.0
    bingx = bool(inst["tradable_on_bingx"]) if inst is not None else False
    bingx_live = bool(inst["tradable_on_bingx_live"]) if inst is not None else False
    bingx_vst = bool(inst["tradable_on_bingx_vst"]) if inst is not None else False

    vol_24h = vol_inst
    ts_ticker_ms = 0
    ts_mark_ms = 0
    ts_oi_ms = 0
    last_price: float | None = None
    pct_24h: float | None = None
    funding_rate: float | None = None
    next_funding_ts: int | None = None
    oi: float | None = None
    oi_usdt: float | None = None

    lq = None
    try:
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
    except Exception:
        lq = None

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
    else:
        # Fallback for v3 DBs before latest_quotes is populated: separate channel lookups
        t_row = market_pool.fetchone(
            """
            SELECT last_price, price_change_pct_24h, volume_24h_usdt, ts_ticker_ms, ts_ms
            FROM market_context
            WHERE symbol = ? AND last_price IS NOT NULL
            ORDER BY ts_ms DESC LIMIT 1;
            """,
            (lookup_sym,),
        )
        if t_row is not None:
            last_price = float(t_row["last_price"])
            ts_ticker_ms = int(t_row["ts_ticker_ms"] or t_row["ts_ms"] or 0)
            if t_row["price_change_pct_24h"] is not None:
                pct_24h = float(t_row["price_change_pct_24h"])
            if t_row["volume_24h_usdt"] is not None and float(t_row["volume_24h_usdt"]) > 0:
                vol_24h = float(t_row["volume_24h_usdt"])
        m_row = market_pool.fetchone(
            """
            SELECT funding_rate, next_funding_ts, ts_mark_ms, ts_ms
            FROM market_context
            WHERE symbol = ? AND funding_rate IS NOT NULL
            ORDER BY ts_ms DESC LIMIT 1;
            """,
            (lookup_sym,),
        )
        if m_row is not None:
            funding_rate = float(m_row["funding_rate"])
            ts_mark_ms = int(m_row["ts_mark_ms"] or m_row["ts_ms"] or 0)
            if m_row["next_funding_ts"] is not None:
                next_funding_ts = int(m_row["next_funding_ts"])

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
    if oi_rows:
        if oi is None:
            oi = float(oi_rows[0]["open_interest"])
        if oi_usdt is None and oi_rows[0]["open_interest_usdt"] is not None:
            oi_usdt = float(oi_rows[0]["open_interest_usdt"])
        if ts_oi_ms == 0:
            ts_oi_ms = int(oi_rows[0]["ts_ms"] or 0)
        if len(oi_rows) >= 2:
            newest_oi = float(oi_rows[0]["open_interest"])
            oldest_oi = float(oi_rows[-1]["open_interest"])
            if oldest_oi > 0:
                oi_delta_pct = round(((newest_oi - oldest_oi) / oldest_oi) * 100.0, 2)

    vol_age_ms = max(now_ms - ts_ticker_ms, 0) if ts_ticker_ms > 0 else 0
    volume_fresh = (
        ts_ticker_ms > 0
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
        short_allowed=short_allowed,
        short_block_reason=short_block_reason,
        short_min_volume_usdt=pol.min_short_volume_24h_usdt,
        tradable_on_bingx=bingx,
        tradable_on_bingx_live=bingx_live,
        tradable_on_bingx_vst=bingx_vst,
    )


def _plan_row_to_dto(
    row: sqlite3.Row,
    now_ms: int,
    exec_status: str | None = None,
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

    if exec_status is not None:
        plan_status = "CONSUMED"
    elif expires_at_ms > now_ms:
        plan_status = "ACTIVE"
    else:
        plan_status = "EXPIRED"

    dto = LiveSignalDto(
        plan_id=str(row["plan_id"]),
        symbol=str(row["symbol"]),
        tf=str(row["tf"]),
        strategy=str(row["strategy"]),
        strategy_bar_ts=int(row["strategy_bar_ts"]),
        direction=str(row["direction"]),
        entry_mode=str(row["entry_mode"]),
        entry_price=entry,
        sl_price=sl,
        tp_price=float(row["tp_price"]),
        stop_pct=stop_pct,
        created_at_ms=int(row["created_at_ms"]),
        expires_at_ms=expires_at_ms,
        is_active=(plan_status == "ACTIVE"),
        execution_status=exec_status,
        reason=str(row["reason"]),
        meta=meta_dict,
    )
    return dto, plan_status


def _facts_from_bundle(bundle: IndicatorBundle) -> tuple[list[DecisionFactDto], dict[str, Any]]:
    """Build exact indicator observations & metrics from the shared canonical 500-bar bundle."""
    ohlcv = bundle.ohlcv
    last_idx = len(ohlcv) - 1
    facts: list[DecisionFactDto] = []

    active_zones = [z for z in bundle.liq.zones if z.state != "MITIGATED"]
    ft_last = [ft for ft in bundle.liq.first_touch_events if ft.bar_idx == last_idx]
    if ft_last:
        ft0 = ft_last[-1]
        facts.append(
            DecisionFactDto(
                module="Liquidity",
                label="Первое касание зоны",
                detail=f"{ft0.zone.kind} ({ft0.zone.construct}, {ft0.zone.direction})",
                tone="bull" if ft0.zone.direction == "BULL" else "bear",
            )
        )
    elif active_zones:
        traps = sum(1 for z in active_zones if "TRAP" in z.state)
        facts.append(
            DecisionFactDto(
                module="Liquidity",
                label="Активные зоны",
                detail=f"{len(active_zones)} нерасторгованных (ловушек: {traps})",
                tone="neutral",
            )
        )

    active_hm = [b for b in bundle.hm.bands if b.state == "ACTIVE"]
    if active_hm:
        high_cnt = sum(1 for b in active_hm if b.tier == "HIGH")
        facts.append(
            DecisionFactDto(
                module="Heatmap",
                label="Пулы ликвидности",
                detail=f"{len(active_hm)} активных (HIGH: {high_cnt})",
                tone="warn" if high_cnt > 0 else "neutral",
            )
        )

    disb_val = round(float(bundle.disb.score[last_idx]), 2)
    disb_sig = int(bundle.disb.signal[last_idx])
    disb_tone = "bull" if disb_val <= -55.0 else ("bear" if disb_val >= 55.0 else "neutral")
    facts.append(
        DecisionFactDto(
            module="Disbalance",
            label=f"Дисбаланс {disb_val:+.1f}",
            detail=bundle.disb.status + (" (сигнал)" if disb_sig != 0 else ""),
            tone=disb_tone,
        )
    )

    neon_low = bundle.neon.status.lower()
    neon_tone = "bull" if "ниже" in neon_low else ("bear" if "выше" in neon_low else "neutral")
    facts.append(
        DecisionFactDto(
            module="Neon",
            label="Неоновый канал",
            detail=bundle.neon.status,
            tone=neon_tone,
        )
    )

    pd_code = int(bundle.pd_res.grade_code[last_idx])
    if pd_code != 0:
        grade_map = {1: "DIAMOND", 2: "GOLDEN", 3: "SNIPER"}
        side_lbl = "LONG" if pd_code > 0 else "SHORT"
        z_val = float(bundle.pd_res.z_dev[last_idx])
        vs_val = float(bundle.pd_res.v_spike[last_idx])
        facts.append(
            DecisionFactDto(
                module="Peak & Dump",
                label=f"{grade_map.get(abs(pd_code), 'EVENT')} {side_lbl}",
                detail=f"Z={z_val:+.2f}, V={vs_val:.1f}x",
                tone="bull" if pd_code > 0 else "bear",
            )
        )

    div_last = [s for s in bundle.div.signals if s.confirmed_idx == last_idx]
    if div_last:
        d0 = div_last[-1]
        facts.append(
            DecisionFactDto(
                module="Дивергенции",
                label=f"{d0.kind} ({d0.metric})",
                detail=f"Сила {d0.strength:.1f}",
                tone="bull" if "BULL" in d0.kind else "bear",
            )
        )

    if bundle.rev is not None:
        rv = bundle.rev
        cap = float(rv.capitulation_index[last_idx])
        dist = float(rv.distance_atr[last_idx])
        extra = "" if len(ohlcv) >= 180 else f" (мало истории: {len(ohlcv)}/180 дн.)"
        facts.append(
            DecisionFactDto(
                module="Зоны разворота",
                label=f"Макро-дно ({'Spot 1D' if bundle.market == 'spot' else '1D'})",
                detail=(
                    f"Капитуляция {cap:.1f} · {rv.regime} ({dist:+.2f} ATR) · "
                    f"{rv.status}{extra}"
                ),
                tone="bull" if bool(rv.accumulation_bar[last_idx]) else "neutral",
            )
        )

    metrics: dict[str, Any] = {
        "close": float(ohlcv.close[last_idx]),
        "disbalance": disb_val,
        "rsi": round(float(bundle.div.rsi[last_idx]), 2),
        "neon_mid": round(float(bundle.neon.mid[last_idx]), 6),
        "neon_status": bundle.neon.status,
        "active_zones": len(active_zones),
        "active_heatmap": len(active_hm),
        "peak_dump_code": pd_code,
        "oi_valid": bool(bundle.oi_available),
        "bars_used": len(ohlcv),
    }
    return facts, metrics


def _parse_facts(raw_json: str) -> list[DecisionFactDto]:
    try:
        items = loads(raw_json)
        if not isinstance(items, list):
            return []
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


def _parse_reasons(raw_json: str) -> list[dict[str, Any]]:
    try:
        items = loads(raw_json)
        return [it for it in items if isinstance(it, dict)] if isinstance(items, list) else []
    except Exception:
        return []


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
    """Translate collector verdict + reasons into human-readable per-strategy cards."""
    out: list[StrategyDecisionDto] = []
    reason_codes = [str(r.get("code", "")) for r in reasons if r.get("code")]
    fallback_code = "NO_SETUP" if verdict == "NO_SETUP" else "WATCH"
    top_code = reason_codes[0] if reason_codes else fallback_code
    top_text = _REASON_LABELS.get(top_code, _VERDICT_LABELS.get(verdict, verdict))

    for strat_key, label, allowed in (
        ("profile_strategy", "Профиль рынка", ("15m", "1h", "4h")),
        ("peak_dump_strategy", "Peak & Dump", ("15m", "30m")),
    ):
        if tf not in allowed:
            out.append(
                StrategyDecisionDto(
                    strategy=strat_key,
                    label=label,
                    status="NO_STRATEGY_TF",
                    reason_code="TF_NOT_ALLOWED",
                    reason_text=f"ТФ {tf} не используется стратегией ({'/'.join(allowed)})",
                )
            )
        elif active_plan is not None and active_plan.strategy == strat_key:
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
                    entry_price=active_plan.entry_price,
                    sl_price=active_plan.sl_price,
                    tp_price=active_plan.tp_price,
                    net_rr=net_rr,
                )
            )
        else:
            out.append(
                StrategyDecisionDto(
                    strategy=strat_key,
                    label=label,
                    status=verdict if verdict in ("REJECTED", "COOLDOWN", "CONFLICT") else "WATCH",
                    reason_code=top_code,
                    reason_text=top_text,
                )
            )
    return out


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
        exec_status = rt.get_plan_execution_status(plan_id)

        active_plan: LiveSignalDto | None = None
        plan_status: str | None = None
        expires_at_ms = 0
        if plan_row is not None:
            active_plan, plan_status = _plan_row_to_dto(plan_row, now_ms, exec_status)
            expires_at_ms = active_plan.expires_at_ms

        if trace_row is not None:
            facts = _parse_facts(str(trace_row["observations_json"]))
            reasons = _parse_reasons(str(trace_row["reasons_json"]))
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
                facts, metrics = _facts_from_bundle(bundle)
            except HTTPException:
                pass
            reasons = []
            verdict = "PLAN_FORMED"
            evaluated_at_ms = int(plan_row["created_at_ms"]) if plan_row is not None else 0
            calc_window = CANONICAL_CALC_WINDOW

        return DecisionTraceResponse(
            symbol=eff_sym,
            market=eff_market,
            tf=eff_tf,
            mode="historical",
            source="collector",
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
    bundle_facts, bundle_metrics = _facts_from_bundle(bundle)

    # Non-trading TFs (5m, 1d) or Spot market: never form plans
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
                active_plan, plan_status = _plan_row_to_dto(plan_row, now_ms, exec_status)
                expires_at_ms = active_plan.expires_at_ms
            else:
                # Hard invariant: never show PLAN_FORMED if the plan row doesn't exist in market.db
                verdict = "NO_DATA"
                tr_plan_id = None
                expires_at_ms = 0
        facts = _parse_facts(str(trace_row["observations_json"])) or bundle_facts
        reasons = _parse_reasons(str(trace_row["reasons_json"]))
        metrics = _parse_metrics(str(trace_row["metrics_json"])) or bundle_metrics
        return DecisionTraceResponse(
            symbol=symbol,
            market="futures",
            tf=eff_tf,
            mode=mode,
            source="collector",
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
        active_plan, plan_status = _plan_row_to_dto(plan_row, now_ms, exec_status)
        return DecisionTraceResponse(
            symbol=symbol,
            market="futures",
            tf=eff_tf,
            mode=mode,
            source="collector",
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
