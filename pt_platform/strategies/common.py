"""Shared strategy rules: per-leg fees, short liquidity asymmetry, post-COMMIT cooldown, publish."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field

from pt_platform.core.json_codec import dumps_str
from pt_platform.core.types import TF_MS, DecisionTraceRecord, Direction, Timeframe, TradePlan
from pt_platform.storage.db import DBWriter
from pt_platform.storage.market_store import write_trade_plan_and_alert


@dataclass(frozen=True, slots=True)
class StrategyPolicy:
    """Shared strategy risk, per-leg fee, and anti-spam parameters."""

    min_short_volume_24h_usdt: float = 25_000_000.0
    min_stop_pct: float = 0.005
    max_stop_pct: float = 0.07
    min_net_rr: float = 1.5
    maker_fee_rate: float = 0.0002
    taker_fee_rate: float = 0.0005
    spread_cost_rate: float = 0.0002
    cooldown_ms: int = 3_600_000


@dataclass(slots=True)
class RejectionFunnel:
    """Tracks strategy rejection counts by reason for diagnostics and telemetry."""

    counts: dict[str, int] = field(default_factory=dict)

    def reject(self, reason: str) -> None:
        self.counts[reason] = self.counts.get(reason, 0) + 1


class StrategyCooldownTracker:
    """Anti-spam cooldown tracker keyed by `(symbol, strategy, direction)`.

    Use `is_allowed()` before evaluation and `record()` strictly AFTER DB COMMIT.
    """

    def __init__(self, default_cooldown_ms: int = 3_600_000) -> None:
        self._default_cd = max(default_cooldown_ms, 0)
        self._last_ts: dict[tuple[str, str, Direction], int] = {}

    def is_allowed(
        self,
        *,
        symbol: str,
        strategy: str,
        direction: Direction,
        now_ms: int,
        cooldown_ms: int | None = None,
    ) -> bool:
        cd = self._default_cd if cooldown_ms is None else max(cooldown_ms, 0)
        prev = self._last_ts.get((symbol, strategy, direction))
        return prev is None or (now_ms - prev) >= cd

    def record(
        self,
        *,
        symbol: str,
        strategy: str,
        direction: Direction,
        ts_ms: int,
    ) -> None:
        self._last_ts[(symbol, strategy, direction)] = ts_ms

    def allow(
        self,
        *,
        symbol: str,
        strategy: str,
        direction: Direction,
        now_ms: int,
        cooldown_ms: int | None = None,
    ) -> bool:
        """Check and immediately record (kept for standalone unit tests)."""
        if not self.is_allowed(
            symbol=symbol,
            strategy=strategy,
            direction=direction,
            now_ms=now_ms,
            cooldown_ms=cooldown_ms,
        ):
            return False
        self.record(symbol=symbol, strategy=strategy, direction=direction, ts_ms=now_ms)
        return True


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
    trace: DecisionTraceRecord | None = None,
) -> tuple[bool, bool]:
    """Atomically write Plan + Alert (+ DecisionTrace) and record cooldown AFTER COMMIT."""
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
        cooldown.record(
            symbol=plan.symbol,
            strategy=plan.strategy,
            direction=plan.direction,
            ts_ms=now_ms,
        )
    return p_ok, a_ok
