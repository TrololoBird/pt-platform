"""Shared strategy rules: per-leg fees, short liquidity asymmetry, post-COMMIT cooldown, publish."""

from __future__ import annotations

import hashlib
import sqlite3
from collections.abc import Sequence
from dataclasses import asdict, dataclass, field, replace
from typing import TYPE_CHECKING, Any

from pt_platform.core.json_codec import dumps_str, loads
from pt_platform.core.types import TF_MS, DecisionTraceRecord, Direction, Timeframe, TradePlan
from pt_platform.indicators.common import atr_wilder
from pt_platform.indicators.divergences import rsi_trendline_last
from pt_platform.indicators.profile_context import course_factors, ma_confluence
from pt_platform.storage.db import DBWriter
from pt_platform.storage.market_store import write_trade_plan_and_alert

if TYPE_CHECKING:
    from pt_platform.indicators.common import OHLCVArrays
    from pt_platform.indicators.disbalance_zones import DisbalanceResult
    from pt_platform.indicators.divergences import DivergenceResult
    from pt_platform.indicators.liq_heatmap import HeatmapResult
    from pt_platform.indicators.liquidity_detector import LiquidityDetectorResult
    from pt_platform.indicators.neon_channel import NeonChannelResult
    from pt_platform.indicators.peak_dump import PeakDumpResult
    from pt_platform.indicators.reversal_zones import ReversalZonesResult


@dataclass(frozen=True, slots=True)
class StrategyPolicy:
    """Shared strategy risk, per-leg fee, obstacle, and anti-spam parameters."""

    min_short_volume_24h_usdt: float = 25_000_000.0
    min_stop_pct: float = 0.01
    max_stop_pct: float = 0.07
    min_net_rr: float = 2.5
    maker_fee_rate: float = 0.0002
    taker_fee_rate: float = 0.0005
    spread_cost_rate: float = 0.0002
    cooldown_ms: int = 3_600_000


_PROFILE_STOP_LIMITS: dict[Timeframe, tuple[float, float]] = {
    "15m": (0.01, 0.05),
    "1h": (0.01, 0.07),
    "4h": (0.01, 0.08),
    "1d": (0.01, 0.10),
}


def stop_too_few_ticks(distance: float, tick_size: float) -> bool:
    """Allow equality despite floating-point subtraction of nearby prices."""
    return tick_size > 0 and distance / tick_size < 5 - 1e-9


def profile_policy(
    tf: Timeframe, policy: StrategyPolicy | None = None, *, stop_cap: float | None = None
) -> StrategyPolicy:
    """Use the same structural limits before and after exchange tick rounding."""
    floor, ceiling = _PROFILE_STOP_LIMITS[tf]
    if stop_cap is not None:
        ceiling = min(stop_cap, ceiling)
    return replace(policy or StrategyPolicy(), min_stop_pct=floor, max_stop_pct=ceiling)


@dataclass(frozen=True, slots=True)
class StrategyEvaluation:
    """Structured per-strategy evaluation outcome for transparent DecisionTrace."""

    strategy: str
    status: str  # PLAN_FORMED | REJECTED | COOLDOWN | WATCH | NO_SETUP | NO_STRATEGY_TF
    reason_code: str
    direction: Direction | None = None
    observed: dict[str, Any] = field(default_factory=dict)
    threshold: dict[str, Any] = field(default_factory=dict)
    best_candidate_zone_id: str | None = None
    trigger_type: str | None = None
    linked_plan_id: str | None = None
    cooldown_remaining_ms: int = 0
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
            "cooldown_remaining_ms": self.cooldown_remaining_ms,
            "detail": self.detail,
        }


@dataclass(slots=True)
class RejectionFunnel:
    """Tracks strategy rejection counts by reason for diagnostics and telemetry."""

    counts: dict[str, int] = field(default_factory=dict)

    def reject(self, reason: str) -> None:
        self.counts[reason] = self.counts.get(reason, 0) + 1


@dataclass(frozen=True, slots=True)
class _CooldownEntry:
    ts_ms: int
    expires_at_ms: int
    plan_id: str | None
    trigger_type: str


class StrategyCooldownTracker:
    """Zone/TF-aware anti-spam cooldown tracker.

    Keyed by `(symbol, tf, strategy, direction, zone_id)` so a short-TTL BREAKOUT_LIMIT
    on 15m never blocks another zone, or another TF for an hour.
    Use `check_cooldown()` / `is_allowed()` before evaluation and `record()` strictly AFTER COMMIT.
    """

    def __init__(self, default_cooldown_ms: int = 3_600_000) -> None:
        self._default_cd = max(default_cooldown_ms, 0)
        self._entries: dict[tuple[str, str, str, Direction, str], _CooldownEntry] = {}

    def check_cooldown(
        self,
        *,
        symbol: str,
        strategy: str,
        direction: Direction,
        now_ms: int,
        tf: str = "",
        zone_id: str = "",
        trigger_type: str = "",
        cooldown_ms: int | None = None,
    ) -> tuple[bool, str | None, int]:
        """Return `(allowed, blocked_by_plan_id, remaining_ms)`."""
        cd = self._default_cd if cooldown_ms is None else max(cooldown_ms, 0)
        key = (symbol, tf, strategy, direction, zone_id)
        prev = self._entries.get(key)
        if prev is None:
            return True, None, 0
        until_ms = prev.expires_at_ms if prev.expires_at_ms > prev.ts_ms else (prev.ts_ms + cd)
        if prev.trigger_type != "BREAKOUT_LIMIT":
            until_ms = max(until_ms, prev.ts_ms + cd)
        remaining = until_ms - now_ms
        if remaining > 0:
            return False, prev.plan_id, remaining
        return True, None, 0

    def is_allowed(
        self,
        *,
        symbol: str,
        strategy: str,
        direction: Direction,
        now_ms: int,
        tf: str = "",
        zone_id: str = "",
        trigger_type: str = "",
        cooldown_ms: int | None = None,
    ) -> bool:
        allowed, _, _ = self.check_cooldown(
            symbol=symbol,
            strategy=strategy,
            direction=direction,
            now_ms=now_ms,
            tf=tf,
            zone_id=zone_id,
            trigger_type=trigger_type,
            cooldown_ms=cooldown_ms,
        )
        return allowed

    def record(
        self,
        *,
        symbol: str,
        strategy: str,
        direction: Direction,
        ts_ms: int,
        tf: str = "",
        zone_id: str = "",
        trigger_type: str = "",
        plan_id: str | None = None,
        expires_at_ms: int = 0,
    ) -> None:
        key = (symbol, tf, strategy, direction, zone_id)
        self._entries[key] = _CooldownEntry(
            ts_ms=ts_ms,
            expires_at_ms=expires_at_ms,
            plan_id=plan_id,
            trigger_type=trigger_type,
        )

    def restore_from_plans(self, rows: Sequence[sqlite3.Row]) -> int:
        """Restore active cooldown entries from persisted trade_plans after collector restart."""
        restored = 0
        for r in rows:
            sym = str(r["symbol"])
            tf = str(r["tf"])
            strat = str(r["strategy"])
            direction_raw = str(r["direction"])
            direction: Direction = "LONG" if direction_raw == "LONG" else "SHORT"
            created = int(r["created_at_ms"])
            expires = int(r["expires_at_ms"])
            pid = str(r["plan_id"])
            zone_id = ""
            trigger_type = ""
            try:
                meta = loads(str(r["meta_json"] or "{}"))
                if isinstance(meta, dict):
                    zone_id = str(meta.get("zone_id") or "")
                    trigger_type = str(meta.get("trigger_type") or "")
            except Exception:
                zone_id = ""
            key = (sym, tf, strat, direction, zone_id)
            prev = self._entries.get(key)
            if prev is None or created >= prev.ts_ms:
                self._entries[key] = _CooldownEntry(
                    ts_ms=created,
                    expires_at_ms=expires,
                    plan_id=pid,
                    trigger_type=trigger_type,
                )
                restored += 1
        return restored


def is_direction_allowed(
    *,
    direction: Direction,
    volume_24h_usdt: float,
    policy: StrategyPolicy,
) -> bool:
    """Enforce short liquidity asymmetry: low-liquidity or stale-vol coins are LONG-only."""
    return not (direction == "SHORT" and volume_24h_usdt < policy.min_short_volume_24h_usdt)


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
    if entry_price <= 0.0 or sl_price <= 0.0 or tp_price <= 0.0:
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
    if stop_pct + 1e-12 < policy.min_stop_pct or stop_pct > policy.max_stop_pct + 1e-12:
        return False, stop_pct, 0.0

    entry_fee = entry_price * (policy.maker_fee_rate if is_maker else policy.taker_fee_rate)
    tp_exit_fee = tp_price * (policy.maker_fee_rate if tp_is_maker else policy.taker_fee_rate)
    sl_exit_fee = sl_price * policy.taker_fee_rate
    spread_cost = entry_price * policy.spread_cost_rate

    net_reward = reward - (entry_fee + tp_exit_fee + spread_cost)
    net_risk = risk + (entry_fee + sl_exit_fee + spread_cost)
    if net_reward <= 0.0 or net_risk <= 0.0:
        return False, stop_pct, 0.0

    net_rr = net_reward / net_risk
    return net_rr >= policy.min_net_rr, stop_pct, net_rr


def tf_ttl_ms(tf: Timeframe) -> int:
    """Default TradePlan expiration window scaled to timeframe."""
    mapping: dict[Timeframe, int] = {
        "1m": 180_000,
        "5m": 600_000,
        "15m": 4 * TF_MS["1h"],
        "30m": 1_800_000,
        "1h": 12 * TF_MS["1h"],
        "4h": 12 * TF_MS["4h"],
        "1d": 4 * TF_MS["1d"],
    }
    return mapping[tf]


def compute_expires_at_ms(bar_open_ts: int, tf: Timeframe, bar_close_ts: int | None = None) -> int:
    """Compute plan expiration strictly from the strategy bar's close timestamp."""
    close_ts = bar_close_ts if bar_close_ts is not None else (bar_open_ts + TF_MS[tf] - 1)
    return close_ts + tf_ttl_ms(tf)


def publish_trade_plan_and_alert(
    writer: DBWriter,
    plan: TradePlan,
    *,
    title: str,
    now_ms: int,
    cooldown: StrategyCooldownTracker | None = None,
    trace: DecisionTraceRecord,
) -> tuple[bool, bool]:
    """Atomically write Plan + Alert + DecisionTrace and record cooldown AFTER COMMIT."""
    if plan.expires_at_ms <= now_ms:
        return False, False
    key_str = f"{plan.strategy}|{plan.symbol}|{plan.tf}|{plan.strategy_bar_ts}|{plan.direction}"
    aid = hashlib.sha256(key_str.encode()).hexdigest()[:24]
    ttl_min = max((plan.expires_at_ms - now_ms) // 60_000, 1)
    body = (
        f"Entry {plan.entry_price:.6g} | SL {plan.sl_price:.6g} | "
        f"TP {plan.tp_price:.6g} | TTL {ttl_min}m ({plan.reason})"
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
        created_at_ms=now_ms,
        trace=trace,
    )
    if p_ok and cooldown is not None:
        zone_id = ""
        trigger_type = ""
        try:
            meta = loads(plan.meta_json)
            if isinstance(meta, dict):
                zone_id = str(meta.get("zone_id") or "")
                trigger_type = str(meta.get("trigger_type") or "")
        except Exception:
            zone_id = ""
        cooldown.record(
            symbol=plan.symbol,
            strategy=plan.strategy,
            direction=plan.direction,
            ts_ms=now_ms,
            tf=plan.tf,
            zone_id=zone_id,
            trigger_type=trigger_type,
            plan_id=plan.plan_id,
            expires_at_ms=plan.expires_at_ms,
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
                        if zone.state == "CHOPPED" else "Исходная полярность отменена"
                    ),
                    "zone_id": zone.zone_id,
                }
            )
    if liq.wick_poke_signal[last_idx]:
        facts.append(dict(module="Liquidity", label="WICK_POKE",
                          detail="Прокол с возвратом без закрепления", tone="neutral"))
    zone = next((z for z in active_zones if z.zone_id == candidate_id), None)
    if zone and "TRAP" in zone.state:
        facts.append(dict(module="Liquidity", label="Ловушка",
                          detail=f"{zone.direction} · {zone_count(len(active_zones))}",
                          tone="bull" if zone.direction == "BULL" else "bear"))
    elif ft_last:
        ft0 = ft_last[-1]
        facts.append(
            {
                "module": "Liquidity",
                "label": "Ловушка" if "TRAP" in ft0.zone.state else "Первое касание зоны",
                "detail": (
                    f"Первое касание · {ft0.zone.direction}" if "TRAP" in ft0.zone.state else
                    f"{ft0.zone.kind} · {ft0.zone.direction}"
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
    neon_tone = "bull" if "ниже" in neon_low else ("bear" if "выше" in neon_low else "neutral")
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
            "label": f"Дисбаланс {disb_val:+.1f}",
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
                detail=f"{factors.lower[-1]:.{prec}f} – {factors.upper[-1]:.{prec}f}",
            )
        )
    if len(ohlcv) >= 200:
        facts.append(
            dict(
                module="MA / EMA 200",
                label="Скользящие средние",
                tone="neutral",
                detail=f"{factors.ma200[-1]:.{prec}f} / {factors.ema200[-1]:.{prec}f}",
            )
        )
    line = rsi_trendline_last(div.rsi, ohlcv.close, tf) if tf in ("1h", "4h", "1d") else None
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
        facts.append(
            {
                "module": "RSI(14)",
                "label": trend,
                "detail": {
                    "SIDEWAYS": "Боковое остывание без подтверждения ценой",
                    "RSI_TRENDLINE_BREAK_UP": "Пробой сопротивления RSI с ростом цены",
                    "RSI_TRENDLINE_BREAK_DOWN": "Пробой поддержки RSI со снижением цены",
                }[trend],
                "tone": {"UP": "bull", "DOWN": "bear"}.get(trend.split("_")[-1], "neutral"),
            }
        )
    for d0 in div_last:
        facts.append(
            {
                "module": "Дивергенции",
                "label": f"{d0.kind} ({d0.metric})",
                "detail": f"Сила {d0.strength:.1f}",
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
                "detail": f"Z={z_v:+.2f}, V={v_sp:.1f}x",
                "tone": "bull" if pd_code > 0 else "bear",
            }
        )

    if rev is not None and market == "spot":
        cap = float(rev.capitulation_index[last_idx])
        dist = float(rev.distance_atr[last_idx])
        extra = "" if len(ohlcv) >= 180 else f" (мало истории: {len(ohlcv)}/180 дн.)"
        facts.append(
            {
                "module": "PT Зоны разворота",
                "label": f"Macro Floor {rev.macro_floor[last_idx]:.{prec}f}",
                "detail": (
                    f"Просадка от хая {rev.drawdown_pct[last_idx]:.2f}% · Капитуляция {cap:.2f} · "
                    f"{rev.regime} ({dist:+.2f} ATR) · {rev.status}{extra}"
                ),
                "tone": "bull" if bool(rev.accumulation_bar[last_idx]) else "neutral",
            }
        )

    metrics: dict[str, Any] = {
        "close": float(ohlcv.close[last_idx]),
        "disbalance": disb_val,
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
        "neon_mid": round(float(neon.mid[last_idx]), 6),
        "neon_status": neon.status,
        "active_zones": len(active_zones),
        "active_heatmap": len(active_hm) if market != "spot" else 0,
        "peak_dump_code": pd_code,
        "oi_valid": bool(oi_valid_last),
        "bars_used": len(ohlcv),
    }
    if volume_24h_usdt is not None:
        metrics["volume_24h_usdt"] = round(volume_24h_usdt, 2)
    return facts, metrics
