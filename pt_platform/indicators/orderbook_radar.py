"""OrderBook & Liquidity Radar — pure NumPy L2 depth normalization & anti-spoofing filter.

Methodology (docs/MASTER_PLAN.md):
- Normalizes bid/ask depth in 5 / 10 / 25 / 50 bps bands relative to median 5m quote volume.
- Anti-spoofing filter: requires level_lifetime_sec >= 30..60s and checks cancel_to_fill_ratio.
- Pure vectorized NumPy (zero network or disk I/O).
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

import numpy as np

from pt_platform.indicators.common import FloatArr

BANDS_BPS: tuple[float, ...] = (5.0, 10.0, 25.0, 50.0)


@dataclass(frozen=True, slots=True)
class BandDepthMetric:
    """Normalized L2 depth and imbalance for one bps band around mid price."""

    bps: float
    bid_usdt: float
    ask_usdt: float
    bid_norm: float
    ask_norm: float
    imbalance: float  # in [-1, +1]


@dataclass(frozen=True, slots=True)
class ConfirmedWall:
    """Persistent non-spoofed orderbook density wall."""

    side: Literal["BID", "ASK"]
    price: float
    distance_bps: float
    notional_usdt: float
    norm_to_5m_vol: float
    lifetime_sec: float
    cancel_to_fill_ratio: float


@dataclass(frozen=True, slots=True)
class OrderBookRadarResult:
    """Structured snapshot output of OrderBook & Liquidity Radar."""

    mid_price: float
    spread_bps: float
    bands: tuple[BandDepthMetric, ...]
    walls: tuple[ConfirmedWall, ...]
    spoof_filtered_count: int


@dataclass(slots=True)
class _TrackedLevel:
    first_seen_s: float
    last_seen_s: float
    last_notional: float
    cancel_events: int = 0
    fill_events: int = 0


class OrderBookSpoofTracker:
    """Tracks persistent L2 levels to compute lifetime_sec and cancel_to_fill_ratio."""

    def __init__(self, *, price_bucket_bps: float = 2.0, stale_ttl_s: float = 120.0) -> None:
        self._bucket_bps = max(price_bucket_bps, 0.5)
        self._stale_ttl_s = stale_ttl_s
        self._levels: dict[tuple[str, int], _TrackedLevel] = {}

    def _bucket_key(self, side: str, price: float, mid: float) -> tuple[str, int]:
        step = max(mid * (self._bucket_bps / 10_000.0), 1e-9)
        return (side, round(price / step))

    def record_fill(self, side: Literal["BID", "ASK"], price: float, mid: float) -> None:
        key = self._bucket_key(side, price, mid)
        lvl = self._levels.get(key)
        if lvl is not None:
            lvl.fill_events += 1

    def observe(
        self,
        *,
        side: Literal["BID", "ASK"],
        price: float,
        notional_usdt: float,
        mid: float,
        now_s: float,
    ) -> tuple[float, float]:
        """Update tracked level and return `(lifetime_sec, cancel_to_fill_ratio)`."""
        key = self._bucket_key(side, price, mid)
        lvl = self._levels.get(key)
        if lvl is None or (now_s - lvl.last_seen_s) > 15.0:
            lvl = _TrackedLevel(
                first_seen_s=now_s,
                last_seen_s=now_s,
                last_notional=notional_usdt,
            )
            self._levels[key] = lvl
        else:
            if notional_usdt < lvl.last_notional * 0.5:
                lvl.cancel_events += 1
            lvl.last_seen_s = now_s
            lvl.last_notional = notional_usdt

        lifetime = max(now_s - lvl.first_seen_s, 0.0)
        c2f = float(lvl.cancel_events) / float(max(lvl.fill_events, 1))
        return lifetime, c2f

    def prune_stale(self, now_s: float) -> None:
        expired = [
            k for k, v in self._levels.items() if (now_s - v.last_seen_s) > self._stale_ttl_s
        ]
        for k in expired:
            del self._levels[k]


def evaluate_orderbook_radar(
    bids: FloatArr,
    asks: FloatArr,
    *,
    median_5m_vol_usdt: float,
    now_s: float,
    tracker: OrderBookSpoofTracker,
    min_lifetime_sec: float = 30.0,
    max_cancel_to_fill: float = 6.0,
    wall_min_ratio: float = 0.08,
    max_wall_bps: float = 50.0,
) -> OrderBookRadarResult:
    """Evaluate normalized L2 depth in 5/10/25/50 bps bands and filter spoofed walls."""
    if bids.ndim != 2 or asks.ndim != 2 or bids.shape[0] == 0 or asks.shape[0] == 0:
        return OrderBookRadarResult(
            mid_price=0.0,
            spread_bps=0.0,
            bands=(),
            walls=(),
            spoof_filtered_count=0,
        )

    best_bid = float(np.max(bids[:, 0]))
    best_ask = float(np.min(asks[:, 0]))
    mid = 0.5 * (best_bid + best_ask)
    if mid <= 0.0:
        return OrderBookRadarResult(0.0, 0.0, (), (), 0)

    spread_bps = ((best_ask - best_bid) / mid) * 10_000.0
    norm_base = max(float(median_5m_vol_usdt), 1.0)

    bid_prices = bids[:, 0]
    bid_notionals = bid_prices * bids[:, 1]
    bid_dist_bps = ((mid - bid_prices) / mid) * 10_000.0

    ask_prices = asks[:, 0]
    ask_notionals = ask_prices * asks[:, 1]
    ask_dist_bps = ((ask_prices - mid) / mid) * 10_000.0

    band_metrics: list[BandDepthMetric] = []
    for bps in BANDS_BPS:
        b_usdt = float(np.sum(bid_notionals[(bid_dist_bps >= 0.0) & (bid_dist_bps <= bps)]))
        a_usdt = float(np.sum(ask_notionals[(ask_dist_bps >= 0.0) & (ask_dist_bps <= bps)]))
        denom = b_usdt + a_usdt
        imb = ((b_usdt - a_usdt) / denom) if denom > 1e-9 else 0.0
        band_metrics.append(
            BandDepthMetric(
                bps=bps,
                bid_usdt=round(b_usdt, 2),
                ask_usdt=round(a_usdt, 2),
                bid_norm=round(b_usdt / norm_base, 4),
                ask_norm=round(a_usdt / norm_base, 4),
                imbalance=round(imb, 4),
            )
        )

    wall_threshold = norm_base * wall_min_ratio
    walls: list[ConfirmedWall] = []
    spoof_filtered = 0

    for side_label, prices, dists, notionals in (
        ("BID", bid_prices, bid_dist_bps, bid_notionals),
        ("ASK", ask_prices, ask_dist_bps, ask_notionals),
    ):
        mask = (dists >= 0.0) & (dists <= max_wall_bps) & (notionals >= wall_threshold)
        indices = np.nonzero(mask)[0]
        side_lit: Literal["BID", "ASK"] = "BID" if side_label == "BID" else "ASK"
        for idx_np in indices:
            i = int(idx_np)
            p = float(prices[i])
            notional = float(notionals[i])
            lifetime, c2f = tracker.observe(
                side=side_lit,
                price=p,
                notional_usdt=notional,
                mid=mid,
                now_s=now_s,
            )
            if lifetime < min_lifetime_sec or c2f > max_cancel_to_fill:
                spoof_filtered += 1
                continue
            walls.append(
                ConfirmedWall(
                    side=side_lit,
                    price=p,
                    distance_bps=round(float(dists[i]), 2),
                    notional_usdt=round(notional, 2),
                    norm_to_5m_vol=round(notional / norm_base, 4),
                    lifetime_sec=round(lifetime, 1),
                    cancel_to_fill_ratio=round(c2f, 2),
                )
            )

    tracker.prune_stale(now_s)
    walls.sort(key=lambda w: w.notional_usdt, reverse=True)
    return OrderBookRadarResult(
        mid_price=mid,
        spread_bps=round(spread_bps, 3),
        bands=tuple(band_metrics),
        walls=tuple(walls[:20]),
        spoof_filtered_count=spoof_filtered,
    )
