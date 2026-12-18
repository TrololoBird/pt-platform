"""Shared strategy rules: short liquidity asymmetry, net R:R, stop ceiling, and cooldowns."""

from __future__ import annotations

from dataclasses import dataclass

from pt_platform.core.types import Direction, Timeframe


@dataclass(frozen=True, slots=True)
class StrategyPolicy:
    """Shared strategy risk & anti-spam parameters."""

    min_short_volume_24h_usdt: float = 25_000_000.0
    min_stop_pct: float = 0.005
    max_stop_pct: float = 0.07
    min_net_rr: float = 1.5
    round_trip_fee_maker: float = 0.0004
    round_trip_fee_taker: float = 0.0012
    cooldown_ms: int = 3_600_000
    plan_ttl_ms: int = 900_000


class StrategyCooldownTracker:
    """Anti-spam cooldown tracker keyed by `(symbol, strategy, direction)`."""

    def __init__(self, default_cooldown_ms: int = 3_600_000) -> None:
        self._default_cd = max(default_cooldown_ms, 0)
        self._last_ts: dict[tuple[str, str, Direction], int] = {}

    def allow(
        self,
        *,
        symbol: str,
        strategy: str,
        direction: Direction,
        now_ms: int,
        cooldown_ms: int | None = None,
    ) -> bool:
        cd = self._default_cd if cooldown_ms is None else max(cooldown_ms, 0)
        key = (symbol, strategy, direction)
        prev = self._last_ts.get(key)
        if prev is not None and (now_ms - prev) < cd:
            return False
        self._last_ts[key] = now_ms
        return True


def is_direction_allowed(
    *,
    direction: Direction,
    volume_24h_usdt: float,
    policy: StrategyPolicy,
) -> bool:
    """Enforce short liquidity asymmetry: low-liquidity coins are LONG-only."""
    return not (direction == "SHORT" and volume_24h_usdt < policy.min_short_volume_24h_usdt)


def check_stop_and_net_rr(
    *,
    direction: Direction,
    entry_price: float,
    sl_price: float,
    tp_price: float,
    is_maker: bool,
    policy: StrategyPolicy,
) -> tuple[bool, float, float]:
    """Validate stop-loss geometry, stop ceiling, and net R:R after fees.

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

    fee_pct = policy.round_trip_fee_maker if is_maker else policy.round_trip_fee_taker
    fee_cost = entry_price * fee_pct
    net_reward = reward - fee_cost
    net_risk = risk + fee_cost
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
