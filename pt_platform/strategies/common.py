"""Shared strategy rules: per-leg fees, zone registry, publish."""

from __future__ import annotations

import hashlib
import math
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass, field
from decimal import ROUND_CEILING, ROUND_FLOOR, ROUND_HALF_EVEN, Decimal
from typing import Any, Literal

from pt_platform.core.json_codec import dumps_str
from pt_platform.core.types import (
    DecisionTraceRecord,
    Direction,
    GridWeightingMode,
    Timeframe,
    TradePlan,
)
from pt_platform.indicators.common import OHLCVArrays, atr_wilder
from pt_platform.indicators.disbalance_zones import DisbalanceResult
from pt_platform.indicators.divergences import DivergenceResult, rsi_trendline_last
from pt_platform.indicators.liq_heatmap import HeatmapResult
from pt_platform.indicators.liquidity_detector import LiquidityDetectorResult
from pt_platform.indicators.neon_channel import NeonChannelResult
from pt_platform.indicators.peak_dump import PeakDumpResult
from pt_platform.indicators.profile_context import course_factors, ma_confluence
from pt_platform.indicators.reversal_zones import ReversalZonesResult
from pt_platform.storage.db import DBWriter
from pt_platform.storage.market_store import write_trade_plan_and_alert


@dataclass(frozen=True, slots=True)
class StrategyPolicy:
    """Shared strategy risk, per-leg fee, obstacle, and anti-spam parameters."""

    max_stop_pct: float = 0.10
    min_net_rr: float = 2.5
    maker_fee_rate: float = 0.0002
    taker_fee_rate: float = 0.0005
    spread_cost_rate: float = 0.0002
    min_stop_pct: float = 0.005
    counter_trend_risk_scale: float = 0.5
    enable_setup2_range: bool = False
    setup2_min_rr: float = 3.0
    setup2_enforce_first_touch_side: bool = True
    enable_pp_early: bool = False
    enable_mtf_retest_entry: bool = False
    enable_multi_order_grid: bool = True
    cancel_unfilled_grid_on_be: bool = True
    grid_weighting_mode: GridWeightingMode = "notional_asymmetric"

    @property
    def round_trip_cost_rate(self) -> float:
        """Total 1-round-trip cost: maker entry + spread + taker exit (9 bps)."""
        return self.maker_fee_rate + self.spread_cost_rate + self.taker_fee_rate

    @property
    def fee_floor(self) -> float:
        """Double round-trip threshold (18 bps) separating noise stops from fee erosion."""
        return 2.0 * self.round_trip_cost_rate


def round_tick(
    price: float, tick_size: float, *, mode: Literal["floor", "ceil", "nearest"] = "nearest"
) -> float:
    """Round on the exact decimal exchange grid; do not erase a positive price."""
    if not math.isfinite(price) or not math.isfinite(tick_size):
        raise ValueError("price and tick_size must be finite")
    if tick_size <= 0:
        return price
    tick = Decimal(str(tick_size))
    rounding = {"floor": ROUND_FLOOR, "ceil": ROUND_CEILING, "nearest": ROUND_HALF_EVEN}[mode]
    rounded = float((Decimal(str(price)) / tick).to_integral_value(rounding=rounding) * tick)
    return max(rounded, tick_size) if price > 0 else rounded


@dataclass(frozen=True, slots=True)
class GridAllocation:
    """Single entry leg allocation with exact risk and notional contributions."""

    leg: int
    price: float
    qty: float
    notional_usdt: float
    risk_usdt: float


def compute_grid_allocations(
    *,
    legs: Sequence[Mapping[str, float | int]],
    sl_price: float,
    direction: Direction,
    total_risk_usdt: float,
    round_trip_cost_rate: float,
    stop_slippage_rate: float,
    weighting_mode: GridWeightingMode,
) -> list[GridAllocation]:
    """Compute grid leg quantities under 'equal_risk' vs 'notional_asymmetric' (non-equivalent)."""
    if (
        not legs
        or not math.isfinite(sl_price)
        or sl_price <= 0.0
        or not math.isfinite(total_risk_usdt)
        or total_risk_usdt <= 0.0
        or not math.isfinite(round_trip_cost_rate)
        or round_trip_cost_rate < 0.0
        or not math.isfinite(stop_slippage_rate)
        or stop_slippage_rate < 0.0
        or stop_slippage_rate >= 1.0
    ):
        return []
    sign = 1 if direction == "LONG" else -1
    eff_sl = sl_price * (1.0 - sign * stop_slippage_rate)
    risk_per_unit: list[float] = []
    prices: list[float] = []
    weights: list[float] = []
    for item in legs:
        p = float(item["price"])
        raw_w = item.get("weight", 1.0)
        if isinstance(raw_w, bool):
            return []
        w = float(raw_w)
        if (
            not math.isfinite(p)
            or p <= 0.0
            or sign * (p - sl_price) <= 0.0
            or not math.isfinite(w)
            or w <= 0.0
        ):
            return []
        per_unit = abs(p - eff_sl) + p * round_trip_cost_rate
        if per_unit <= 0.0 or not math.isfinite(per_unit):
            return []
        prices.append(p)
        risk_per_unit.append(per_unit)
        weights.append(w)

    k = len(prices)
    if weighting_mode == "equal_risk":
        leg_risk = total_risk_usdt / k
        return [
            GridAllocation(
                leg=idx + 1,
                price=prices[idx],
                qty=leg_risk / risk_per_unit[idx],
                notional_usdt=(leg_risk / risk_per_unit[idx]) * prices[idx],
                risk_usdt=leg_risk,
            )
            for idx in range(k)
        ]

    w_sum = sum(weights)
    if w_sum <= 0.0:
        return []
    norm_w = [w / w_sum for w in weights]
    loss_per_dollar = sum(norm_w[i] * (risk_per_unit[i] / prices[i]) for i in range(k))
    if loss_per_dollar <= 0.0:
        return []
    total_notional = total_risk_usdt / loss_per_dollar
    return [
        GridAllocation(
            leg=i + 1,
            price=prices[i],
            qty=(total_notional * norm_w[i]) / prices[i],
            notional_usdt=total_notional * norm_w[i],
            risk_usdt=((total_notional * norm_w[i]) / prices[i]) * risk_per_unit[i],
        )
        for i in range(k)
    ]


def build_price_grid_legs(
    *,
    entry_price: float,
    anchor_price: float,
    sl_price: float,
    tf: Timeframe,
    tick_size: float,
    weighting_mode: GridWeightingMode,
    enable_multi_order_grid: bool,
) -> tuple[dict[str, float | int], ...]:
    """Build 2-3 leg entry price grid on 4h/1d preserving monotonic prices outside SL."""
    if not enable_multi_order_grid or tf not in ("4h", "1d"):
        return ()
    if abs(entry_price - sl_price) <= 0.0:
        return ()
    sign = 1 if entry_price > sl_price else -1
    deep_bound = anchor_price if sign * (anchor_price - sl_price) > 0 else sl_price
    mid_raw = 0.5 * (entry_price + deep_bound)
    e2 = round_tick(mid_raw, tick_size)
    if sign * (e2 - sl_price) <= 0 or sign * (entry_price - e2) <= 0:
        e2 = round_tick(entry_price - sign * 0.25 * abs(entry_price - sl_price), tick_size)
    prices: list[float] = [entry_price]
    if sign * (e2 - sl_price) > 0 and abs(e2 - entry_price) > tick_size:
        prices.append(e2)
    if tf == "1d" and len(prices) == 2:
        e3_raw = 0.5 * (prices[1] + sl_price + sign * 0.1 * abs(entry_price - sl_price))
        e3 = round_tick(e3_raw, tick_size)
        if (
            sign * (e3 - sl_price) > 0
            and sign * (prices[1] - e3) > 0
            and abs(e3 - prices[1]) > tick_size
        ):
            prices.append(e3)
    if len(prices) < 2:
        return ()
    k = len(prices)
    if weighting_mode == "equal_risk":
        weights = [1.0 / k] * k
    elif k == 2:
        weights = [0.30, 0.70]
    else:
        weights = [0.20, 0.30, 0.50]
    return tuple(
        {"leg": idx + 1, "price": p, "weight": round(w, 6)}
        for idx, (p, w) in enumerate(zip(prices, weights, strict=True))
    )


def stop_too_few_ticks(distance: float, tick_size: float) -> bool:
    """Allow equality despite floating-point subtraction of nearby prices."""
    if not math.isfinite(distance) or not math.isfinite(tick_size) or distance <= 0:
        return True
    return tick_size > 0 and distance / tick_size < 5 - 1e-9


@dataclass(frozen=True, slots=True)
class StrategyEvaluation:
    """Structured per-strategy evaluation outcome for transparent DecisionTrace."""

    strategy: str
    status: str  # PLAN_FORMED | REJECTED | WATCH | NO_SETUP | NO_STRATEGY_TF
    reason_code: str
    direction: Direction | None = None
    observed: dict[str, Any] = field(default_factory=dict)
    threshold: dict[str, Any] = field(default_factory=dict)
    best_candidate_zone_id: str | None = None
    trigger_type: str | None = None
    linked_plan_id: str | None = None
    detail: str = ""
    plan: TradePlan | None = None

    nearest_obstacle_price: float | None = None
    nearest_obstacle_r: float | None = None

    @property
    def setup_class(self) -> str | None:
        if self.plan is not None:
            return "AUTO_LIMIT"
        if self.status == "WATCH":
            return "WATCH_REACTION"
        return None

    def to_reason_dict(self) -> dict[str, Any]:
        return {
            "strategy": self.strategy,
            "status": self.status,
            "code": self.reason_code,
            "reason_code": self.reason_code,
            "setup_class": self.setup_class,
            "best_candidate_zone_id": self.best_candidate_zone_id,
            "nearest_obstacle_price": self.nearest_obstacle_price,
            "nearest_obstacle_r": self.nearest_obstacle_r,
            "direction": self.direction,
            "observed": self.observed,
            "threshold": self.threshold,
            "zone_id": self.best_candidate_zone_id,
            "trigger_type": self.trigger_type,
            "linked_plan_id": self.linked_plan_id,
            "detail": self.detail,
        }


@dataclass(slots=True)
class RejectionFunnel:
    """Tracks strategy rejection counts by reason for diagnostics and telemetry."""

    counts: dict[str, int] = field(default_factory=dict)

    def reject(self, reason: str) -> None:
        self.counts[reason] = self.counts.get(reason, 0) + 1


def check_stop_and_net_rr(
    *,
    direction: Direction,
    entry_price: float,
    sl_price: float,
    tp_price: float,
    is_maker: bool,
    policy: StrategyPolicy,
    tp_is_maker: bool = False,
) -> tuple[bool, float, float]:
    """Validate stop-loss geometry, stop ceiling, and honest per-leg net R:R.

    Computes separate fee legs:
    - Entry leg: maker or taker fee on entry notional
    - TP leg: maker or taker fee on TP notional + spread
    - SL leg: taker fee on SL notional + spread
    Returns `(ok, stop_pct, net_rr)`.
    """
    if not all(math.isfinite(p) and p > 0.0 for p in (entry_price, sl_price, tp_price)):
        return False, 0.0, 0.0

    if direction == "LONG":
        if not (sl_price < entry_price < tp_price):
            return False, 0.0, 0.0
        risk = entry_price - sl_price
        reward = tp_price - entry_price
    else:
        if not (tp_price < entry_price < sl_price):
            return False, 0.0, 0.0
        risk = sl_price - entry_price
        reward = entry_price - tp_price

    stop_pct = risk / entry_price
    if not math.isfinite(stop_pct):
        return False, 0.0, 0.0
    if stop_pct > policy.max_stop_pct + 1e-12:
        return False, stop_pct, 0.0

    entry_fee = entry_price * (policy.maker_fee_rate if is_maker else policy.taker_fee_rate)
    tp_exit_fee = tp_price * (policy.maker_fee_rate if tp_is_maker else policy.taker_fee_rate)
    sl_exit_fee = sl_price * policy.taker_fee_rate
    spread_cost = entry_price * policy.spread_cost_rate

    net_reward = reward - (entry_fee + tp_exit_fee + spread_cost)
    net_risk = risk + (entry_fee + sl_exit_fee + spread_cost)
    if not all(math.isfinite(v) and v > 0.0 for v in (net_reward, net_risk)):
        return False, stop_pct, 0.0

    net_rr = net_reward / net_risk
    if not math.isfinite(net_rr):
        return False, stop_pct, 0.0
    return net_rr >= policy.min_net_rr, stop_pct, net_rr


def publish_trade_plan_and_alert(
    writer: DBWriter,
    plan: TradePlan,
    *,
    title: str,
    trace: DecisionTraceRecord,
) -> tuple[bool, bool]:
    """Publish the plan, alert and trace in a single transaction."""
    key_str = f"{plan.strategy}|{plan.symbol}|{plan.tf}|{plan.strategy_bar_ts}|{plan.direction}"
    aid = hashlib.sha256(key_str.encode()).hexdigest()[:24]
    body = (
        f"Entry {plan.entry_price:.6g} | SL {plan.sl_price:.6g} | "
        f"TP {plan.tp_price:.6g} ({plan.reason})"
    )
    p_ok, a_ok = write_trade_plan_and_alert(
        writer,
        plan,
        alert_id=aid,
        module="signals",
        severity="P1",
        title=title,
        body=body,
        payload_json=dumps_str(plan),
        bar_ts=plan.strategy_bar_ts,
        created_at_ms=plan.created_at_ms,
        trace=trace,
    )
    return p_ok, a_ok


def zone_count(count: int) -> str:
    last = count % 10
    ending = "ых"
    if not 11 <= count % 100 <= 14:
        if last == 1:
            ending = "ая"
        elif 2 <= last <= 4:
            ending = "ые"
    return f"{count} нерасторгованн{ending}"


def _fact_number(value: float, spec: str) -> str:
    return format(value, spec) if math.isfinite(value) else "—"


def _finite_metrics(value: Any) -> Any:
    if isinstance(value, float) and not math.isfinite(value):
        return None
    if isinstance(value, dict):
        return {key: _finite_metrics(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_finite_metrics(item) for item in value]
    if isinstance(value, tuple):
        return tuple(_finite_metrics(item) for item in value)
    return value


def build_indicator_facts_and_metrics(
    *,
    ohlcv: OHLCVArrays,
    liq: LiquidityDetectorResult,
    hm: HeatmapResult,
    neon: NeonChannelResult,
    disb: DisbalanceResult,
    div: DivergenceResult,
    pd_res: PeakDumpResult,
    oi_valid_last: bool,
    rev: ReversalZonesResult | None = None,
    market: str = "futures",
    tf: str,
    price_precision: int = 8,
    candidate_id: str | None = None,
    target_price: float | None = None,
    volume_24h_usdt: float | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Single canonical projection of indicator facts & metrics shared by collector and delivery."""
    if not len(ohlcv):
        return [], {}
    prec = price_precision
    last_idx = len(ohlcv) - 1
    active_zones = [z for z in liq.zones if z.state in ("ACTIVE", "DOUBLE_TRAP", "TRAP")]
    ft_last = [ft for ft in liq.first_touch_events if ft.bar_idx == last_idx]
    active_hm = [b for b in hm.bands if b.state == "ACTIVE"]
    disb_val = round(float(disb.score[last_idx]), 1)
    disb_sig = int(disb.signal[last_idx])
    pd_code = int(pd_res.grade_code[last_idx])
    div_last = [s for s in div.signals if s.confirmed_idx == last_idx]

    facts: list[dict[str, Any]] = []
    for zone in liq.zones:
        if zone.state in ("CHOPPED", "INVALIDATED") and zone.swept_idx == last_idx:
            facts.append(
                {
                    "module": "Liquidity",
                    "label": zone.state,
                    "tone": "neutral",
                    "detail": (
                        "Уровень распиливается, ждём выхода из нового накопления"
                        if zone.state == "CHOPPED"
                        else "Исходная полярность отменена"
                    ),
                    "zone_id": zone.zone_id,
                }
            )
    if liq.wick_poke_signal[last_idx]:
        facts.append(
            dict(
                module="Liquidity",
                label="WICK_POKE",
                detail="Прокол с возвратом без закрепления",
                tone="neutral",
            )
        )
    zone = next((z for z in active_zones if z.zone_id == candidate_id), None)
    if zone and "TRAP" in zone.state:
        facts.append(
            dict(
                module="Liquidity",
                label="Ловушка",
                detail=f"{zone.direction} · {zone_count(len(active_zones))}",
                tone="bull" if zone.direction == "BULL" else "bear",
            )
        )
    elif ft_last:
        ft0 = ft_last[-1]
        facts.append(
            {
                "module": "Liquidity",
                "label": "Ловушка" if "TRAP" in ft0.zone.state else "Первое касание зоны",
                "detail": (
                    f"Первое касание · {ft0.zone.direction}"
                    if "TRAP" in ft0.zone.state
                    else f"{ft0.zone.kind} · {ft0.zone.direction}"
                    if ft0.zone.kind == ft0.zone.construct
                    else f"{ft0.zone.kind} ({ft0.zone.construct}, {ft0.zone.direction})"
                ),
                "tone": "bull" if ft0.zone.direction == "BULL" else "bear",
            }
        )
    elif active_zones:
        traps = sum(1 for z in active_zones if "TRAP" in z.state)
        facts.append(
            {
                "module": "Liquidity",
                "label": "Активные зоны",
                "detail": f"{zone_count(len(active_zones))} (ловушек: {traps})",
                "tone": "neutral",
            }
        )

    if market != "spot" and active_hm:
        high_cnt = sum(1 for b in active_hm if b.tier == "HIGH")
        facts.append(
            {
                "module": "Heatmap",
                "label": "Пулы ликвидности",
                "detail": f"{len(active_hm)} активных (HIGH: {high_cnt})",
                "tone": "warn" if high_cnt > 0 else "neutral",
            }
        )

    neon_low = neon.status.lower()
    neon_tone = "neutral"
    if "нижн" in neon_low or "ниже" in neon_low:
        neon_tone = "bull"
    elif "верхн" in neon_low or "выше" in neon_low:
        neon_tone = "bear"
    facts.append(
        {
            "module": "Neon",
            "label": "Неоновый канал",
            "detail": neon.status,
            "tone": neon_tone,
        }
    )

    facts.append(
        {
            "module": "Disbalance",
            "label": f"Дисбаланс {_fact_number(disb_val, '+.1f')}",
            "detail": disb.status + (" (сигнал)" if disb_sig != 0 else ""),
            "tone": "bull" if disb_val <= -55.0 else ("bear" if disb_val >= 55.0 else "neutral"),
        }
    )

    factors = course_factors(ohlcv.close)
    if len(ohlcv) >= 119:
        facts.append(
            dict(
                module="BB(20,2)",
                label="Сжатие" if factors.squeeze[-1] else "Без сжатия",
                tone="neutral",
                detail=(
                    f"{_fact_number(float(factors.lower[-1]), f'.{prec}f')} – "
                    f"{_fact_number(float(factors.upper[-1]), f'.{prec}f')}"
                ),
            )
        )
    if len(ohlcv) >= 200:
        facts.append(
            dict(
                module="MA / EMA 200",
                label="Скользящие средние",
                tone="neutral",
                detail=(
                    f"{_fact_number(float(factors.ma200[-1]), f'.{prec}f')} / "
                    f"{_fact_number(float(factors.ema200[-1]), f'.{prec}f')}"
                ),
            )
        )
    rsi_val = float(div.rsi[last_idx])
    rsi_finite = math.isfinite(rsi_val)
    line = (
        rsi_trendline_last(div.rsi, ohlcv.close, tf)
        if tf in ("15m", "1h", "4h", "1d")
        else None
    )
    trend = line.event if line else "NONE"
    matches: tuple[str, ...] = ()
    confluence: list[str] = []
    if zone:
        atr = atr_wilder(ohlcv.high, ohlcv.low, ohlcv.close)
        matches = ma_confluence(
            factors, last_idx, zone.bottom, zone.top, target_price, float(atr[-1])
        )
        for name, avg in (("MA200", factors.ma200[-1]), ("EMA200", factors.ema200[-1])):
            if name not in matches:
                continue
            if zone.bottom - atr[-1] / 2 <= avg <= zone.top + atr[-1] / 2:
                confluence.append(f"{name} у зоны")
            if target_price is not None and abs(avg - target_price) <= atr[-1] / 2:
                confluence.append(f"{name} у цели")
    if trend != "NONE":
        rsi_prefix = f"RSI {rsi_val:.2f} · " if rsi_finite else ""
        facts.append(
            {
                "module": "RSI(14)",
                "label": trend,
                "detail": rsi_prefix
                + {
                    "SIDEWAYS": "Боковое остывание без подтверждения ценой",
                    "RSI_TRENDLINE_BREAK_UP": "Пробой сопротивления RSI с ростом цены",
                    "RSI_TRENDLINE_BREAK_DOWN": "Пробой поддержки RSI со снижением цены",
                }[trend],
                "tone": {"UP": "bull", "DOWN": "bear"}.get(trend.split("_")[-1], "neutral"),
            }
        )
    elif rsi_finite:
        facts.append(
            {
                "module": "RSI(14)",
                "label": f"{rsi_val:.2f}",
                "detail": "без трендовой",
                "tone": "neutral",
            }
        )
    for d0 in div_last:
        facts.append(
            {
                "module": "Дивергенции",
                "label": f"{d0.kind} ({d0.metric})",
                "detail": f"Сила {_fact_number(d0.strength, '.1f')}",
                "tone": "bull" if "BULL" in d0.kind else "bear",
            }
        )

    if pd_code != 0:
        grade_lbl = {1: "DIAMOND", 2: "GOLDEN", 3: "SNIPER"}.get(abs(pd_code), "EVENT")
        z_v = float(pd_res.z_dev[last_idx])
        v_sp = float(pd_res.v_spike[last_idx])
        facts.append(
            {
                "module": "Peak & Dump",
                "label": f"{grade_lbl} {'LONG' if pd_code > 0 else 'SHORT'}",
                "detail": f"Z={_fact_number(z_v, '+.2f')}, V={_fact_number(v_sp, '.1f')}x",
                "tone": "bull" if pd_code > 0 else "bear",
            }
        )

    if rev is not None and market == "spot":
        cap = float(rev.capitulation_index[last_idx])
        dist = float(rev.distance_atr[last_idx])
        floor_text = _fact_number(float(rev.macro_floor[last_idx]), f".{prec}f")
        drawdown_text = _fact_number(float(rev.drawdown_pct[last_idx]), ".2f")
        extra = "" if len(ohlcv) >= 180 else f" (мало истории: {len(ohlcv)}/180 дн.)"
        facts.append(
            {
                "module": "PT Зоны разворота",
                "label": f"Macro Floor {floor_text}",
                "detail": (
                    f"Просадка от хая {drawdown_text}% · "
                    f"Капитуляция {_fact_number(cap, '.2f')} · "
                    f"{rev.regime} ({_fact_number(dist, '+.2f')} ATR) · {rev.status}{extra}"
                ),
                "tone": "bull" if bool(rev.accumulation_bar[last_idx]) else "neutral",
            }
        )

    metrics: dict[str, Any] = {
        "close": float(ohlcv.close[last_idx]),
        "disbalance": disb_val,
        "peak_level": pd_res.overheat_zone
        if pd_code < 0
        else pd_res.interest_zone
        if pd_code > 0
        else None,
        "outer_break": 1
        if ohlcv.close[-1] > neon.upper_outer[-1]
        else -1
        if ohlcv.close[-1] < neon.lower_outer[-1]
        else 0,
        "rsi": round(float(div.rsi[last_idx]), 2),
        "rsi_trendline": asdict(line) if line else None,
        "ma_confluence": list(matches),
        "ma_locations": confluence,
        "bb_width": float(factors.width[-1]) if len(ohlcv) >= 20 else None,
        "bb_percentile": float(factors.width_percentile[-1]) if len(ohlcv) >= 119 else None,
        "macd": float(div.macd[-1]) if len(ohlcv) >= 26 else None,
        "macd_signal": float(div.macd_signal[-1]) if len(ohlcv) >= 34 else None,
        "macd_div": [
            s.kind for s in div.signals if s.metric == "MACD" and s.confirmed_idx > last_idx - 8
        ],
        "bb_squeeze": bool(factors.squeeze[-1]) if len(ohlcv) >= 119 else None,
        "ma200": float(factors.ma200[-1]) if len(ohlcv) >= 200 else None,
        "ema200": float(factors.ema200[-1]) if len(ohlcv) >= 200 else None,
        "neon_mid": round(float(neon.mid[last_idx]), max(prec, 6)),
        "neon_status": neon.status,
        "active_zones": len(active_zones),
        "active_heatmap": len(active_hm) if market != "spot" else 0,
        "peak_dump_code": pd_code,
        "oi_valid": bool(oi_valid_last),
        "bars_used": len(ohlcv),
    }
    if volume_24h_usdt is not None:
        metrics["volume_24h_usdt"] = round(volume_24h_usdt, 2)
    return facts, _finite_metrics(metrics)
