"""Shared strategy rules: per-leg fees, short liquidity asymmetry, post-COMMIT cooldown, publish."""

from __future__ import annotations

import hashlib
import sqlite3
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from pt_platform.core.json_codec import dumps_str, loads
from pt_platform.core.types import TF_MS, DecisionTraceRecord, Direction, Timeframe, TradePlan
from pt_platform.indicators.divergences import rsi_trendline
from pt_platform.storage.db import DBWriter
from pt_platform.storage.market_store import write_trade_plan_and_alert

if TYPE_CHECKING:
    from pt_platform.indicators.common import OHLCVArrays
    from pt_platform.indicators.disbalance_zones import DisbalanceResult
    from pt_platform.indicators.divergences import DivergenceResult
    from pt_platform.indicators.liq_heatmap import HeatmapResult
    from pt_platform.indicators.liquidity_detector import LiquidityDetectorResult, LiquidityZone
    from pt_platform.indicators.neon_channel import NeonChannelResult
    from pt_platform.indicators.peak_dump import PeakDumpResult
    from pt_platform.indicators.reversal_zones import ReversalZonesResult


@dataclass(frozen=True, slots=True)
class StrategyPolicy:
    """Shared strategy risk, per-leg fee, obstacle, and anti-spam parameters."""

    min_short_volume_24h_usdt: float = 25_000_000.0
    min_stop_pct: float = 0.005
    max_stop_pct: float = 0.07
    min_net_rr: float = 1.5
    maker_fee_rate: float = 0.0002
    taker_fee_rate: float = 0.0005
    spread_cost_rate: float = 0.0002
    cooldown_ms: int = 3_600_000
    reject_near_obstacle: bool = True
    max_far_target_r: float = 8.0
    max_countertrend_drop_pct: float = 15.0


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
    on 15m never blindly blocks FIRST_TOUCH, another zone, or another TF for an hour.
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
        # FIRST_TOUCH on a zone is never blocked by a prior BREAKOUT_LIMIT resting intent
        if trigger_type == "FIRST_TOUCH" and prev.trigger_type == "BREAKOUT_LIMIT":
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


def ordered_obstacles(
    *,
    direction: Direction,
    entry_price: float,
    risk: float,
    zones: tuple[LiquidityZone, ...],
    high_heatmap_prices: Sequence[float],
) -> list[tuple[float, str, float]]:
    """Build ordered opposing obstacles `(price, source, r_dist)` sorted closest-first."""
    sign = 1 if direction == "LONG" else -1
    obstacles: list[tuple[float, str, float]] = []
    for z in zones:
        if z.state not in ("ACTIVE", "DOUBLE_TRAP", "TRAP") or z.kind == "WICK_REJECTION":
            continue
        if (z.direction == "BEAR") != (direction == "LONG"):
            continue
        price = z.bottom if sign == 1 else z.top
        if z.bottom <= entry_price <= z.top:
            price = entry_price
        dist = sign * (price - entry_price) / risk
        if dist >= 0:
            obstacles.append((price, f"ZONE:{z.kind}", dist))
    for price in high_heatmap_prices:
        dist = sign * (price - entry_price) / risk
        if dist >= 0:
            obstacles.append((price, "HEATMAP_HIGH", dist))
    obstacles.sort(key=lambda item: item[2])
    return obstacles


def causal_24h_return_pct(ohlcv: OHLCVArrays, tf: Timeframe) -> float | None:
    """Compute causal 24h close-to-close % return from OHLCV history."""
    bars_24h = max(86_400_000 // TF_MS[tf], 1)
    n = len(ohlcv)
    if n <= bars_24h:
        return None
    prev_c = float(ohlcv.close[n - 1 - bars_24h])
    curr_c = float(ohlcv.close[n - 1])
    if prev_c <= 1e-12:
        return None
    return ((curr_c - prev_c) / prev_c) * 100.0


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
    if stop_pct < policy.min_stop_pct or stop_pct > policy.max_stop_pct:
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
        "15m": 1_200_000,
        "30m": 1_800_000,
        "1h": 3_600_000,
        "4h": 7_200_000,
        "1d": 14_400_000,
    }
    return mapping[tf]


def compute_expires_at_ms(bar_open_ts: int, tf: Timeframe, bar_close_ts: int | None = None) -> int:
    """Compute plan expiration strictly from the strategy bar's close timestamp."""
    close_ts = bar_close_ts if bar_close_ts is not None else (bar_open_ts + TF_MS[tf] - 1)
    return close_ts + tf_ttl_ms(tf)


def resolve_conflicting_plans(plans: list[TradePlan]) -> TradePlan | None:
    """Pick the highest-priority plan when opposing directions trigger on the same bar."""
    if not plans:
        return None
    if len(plans) == 1:
        return plans[0]

    def _score(p: TradePlan) -> tuple[int, float, int]:
        is_first_touch = 1 if "FIRST_TOUCH" in p.meta_json else 0
        is_profile = 1 if p.strategy == "profile_strategy" else 0
        return (is_first_touch, p.risk_scale, is_profile)

    return max(plans, key=_score)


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
    volume_24h_usdt: float | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Single canonical projection of indicator facts & metrics shared by collector and delivery."""
    last_idx = len(ohlcv) - 1
    active_zones = [z for z in liq.zones if z.state in ("ACTIVE", "DOUBLE_TRAP", "TRAP")]
    ft_last = [ft for ft in liq.first_touch_events if ft.bar_idx == last_idx]
    active_hm = [b for b in hm.bands if b.state == "ACTIVE"]
    disb_val = round(float(disb.score[last_idx]), 2)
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
                    "detail": ("Уровень распиливается — вход рискован, "
                               "для открытой позиции перевод в БУ"),
                    "zone_id": zone.zone_id,
                }
            )
    if ft_last:
        ft0 = ft_last[-1]
        facts.append(
            {
                "module": "Liquidity",
                "label": "Первое касание зоны",
                "detail": f"{ft0.zone.kind} ({ft0.zone.construct}, {ft0.zone.direction})",
                "tone": "bull" if ft0.zone.direction == "BULL" else "bear",
            }
        )
    elif active_zones:
        traps = sum(1 for z in active_zones if "TRAP" in z.state)
        facts.append(
            {
                "module": "Liquidity",
                "label": "Активные зоны",
                "detail": f"{len(active_zones)} нерасторгованных (ловушек: {traps})",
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

    trend = rsi_trendline(div.rsi, ohlcv.close)[last_idx]
    if trend != "NONE":
        facts.append({
            "module": "RSI(14)",
            "label": trend,
            "detail": {
                "SIDEWAYS": "Боковое остывание без подтверждения ценой",
                "RSI_TRENDLINE_BREAK_UP": "Пробой сопротивления RSI с ростом цены",
                "RSI_TRENDLINE_BREAK_DOWN": "Пробой поддержки RSI со снижением цены",
            }[trend],
            "tone": {"UP": "bull", "DOWN": "bear"}.get(trend.split("_")[-1], "neutral"),
        })
    if div_last:
        d0 = div_last[-1]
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
                "module": "Зоны разворота",
                "label": "Макро-дно (Spot 1D)",
                "detail": (
                    f"Капитуляция {cap:.1f} · {rev.regime} ({dist:+.2f} ATR) · {rev.status}{extra}"
                ),
                "tone": "bull" if bool(rev.accumulation_bar[last_idx]) else "neutral",
            }
        )

    metrics: dict[str, Any] = {
        "close": float(ohlcv.close[last_idx]),
        "disbalance": disb_val,
        "rsi": round(float(div.rsi[last_idx]), 2),
        "rsi_trendline": trend,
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
