"""PT Heatmap — causal leverage liquidation cluster projector with bin aggregation & hard SWEPT.

Methodology:
- Fixed Binance leverage tiers L in {10, 25, 50, 100} with MMR_L.
- Projects liquidation levels from causally confirmed swings (t = p + R) and positive
  valid ΔOI (checked via per-bar `oi_valid`) into adaptive 0.25 * ATR_14 bins.
- Aggregates (sums) density when a new candidate falls within 0.6 * ATR_14 of an
  existing same-side active band instead of discarding it.
- Hard SWEPT cut-off: terminates immediately on first bar intersecting [price_low, price_high].
- Validates `@forceOrder` strictly up to bar close_ts with proximity check.
- Strictly zero-repainting across ALL prefix lengths n = 1..500.
"""

from __future__ import annotations

from bisect import insort
from collections.abc import Sequence
from dataclasses import dataclass, replace
from typing import Literal

import numpy as np

from pt_platform.indicators.common import (
    FloatArr,
    IntArr,
    OHLCVArrays,
    atr_wilder,
    causal_pivot_confirmations,
)

HeatmapTier = Literal["HIGH", "MEDIUM"]
HeatmapSide = Literal["LONG_LIQ", "SHORT_LIQ"]

LEVERAGE_TIERS: tuple[tuple[int, float], ...] = (
    (10, 0.010),
    (25, 0.005),
    (50, 0.004),
    (100, 0.0025),
)

_LEV_WEIGHT: dict[int, float] = {
    10: 0.70,
    25: 1.00,
    50: 1.15,
    100: 0.85,
}


@dataclass(frozen=True, slots=True)
class HeatmapBand:
    """Single liquidation cluster band with exact creation and SWEPT cut-off timestamps."""

    band_id: str
    side: HeatmapSide
    leverage: int
    tier: HeatmapTier
    state: Literal["ACTIVE", "SWEPT"]
    start_idx: int
    start_ts: int
    swept_idx: int | None
    swept_ts: int | None
    price: float
    price_low: float
    price_high: float
    intensity: float
    decayed_intensity: float
    cascade_validated: bool = False


@dataclass(frozen=True, slots=True)
class HeatmapResult:
    """Complete causal output of PT Heatmap."""

    bands: tuple[HeatmapBand, ...]
    active_count: IntArr
    swept_count_at_bar: IntArr
    max_active_intensity: FloatArr


def _rolling_mean(arr: FloatArr, window: int) -> FloatArr:
    n = arr.shape[0]
    if n == 0:
        return np.empty(0, dtype=np.float64)
    csum = np.cumsum(arr, dtype=np.float64)
    idx = np.arange(n, dtype=np.int64)
    starts = np.maximum(0, idx - window + 1)
    prev = np.where(starts > 0, csum[np.maximum(starts - 1, 0)], 0.0)
    counts = (idx - starts + 1).astype(np.float64)
    return (csum - prev) / counts


def _causal_tier(score: float, sorted_history: list[float]) -> HeatmapTier | None:
    m = len(sorted_history)
    if m < 4:
        return "HIGH" if score >= 1.2 else "MEDIUM"
    p50 = sorted_history[int(0.50 * (m - 1))]
    p80 = sorted_history[int(0.80 * (m - 1))]
    if score >= p80:
        return "HIGH"
    if score >= p50:
        return "MEDIUM"
    return None


def compute_liq_heatmap(
    ohlcv: OHLCVArrays,
    *,
    force_orders: Sequence[tuple[int, float]] | None = None,
    swing_left: int = 4,
    swing_right: int = 4,
    decay_half_life_bars: float = 160.0,
) -> HeatmapResult:
    """Run strictly causal PT Heatmap on OHLCV (+ valid OI mask and forceOrders)."""
    n = len(ohlcv)
    active_count = np.zeros(n, dtype=np.int64)
    swept_at_bar = np.zeros(n, dtype=np.int64)
    max_intensity = np.zeros(n, dtype=np.float64)

    if n == 0:
        return HeatmapResult(
            bands=(),
            active_count=active_count,
            swept_count_at_bar=swept_at_bar,
            max_active_intensity=max_intensity,
        )

    atr = atr_wilder(ohlcv.high, ohlcv.low, ohlcv.close, period=14)
    vol_sma = _rolling_mean(ohlcv.quote_volume, 30)
    confirm_high, confirm_low = causal_pivot_confirmations(
        ohlcv.high,
        ohlcv.low,
        left=swing_left,
        right=swing_right,
    )

    oi_arr = ohlcv.open_interest
    oi_valid = ohlcv.oi_valid
    bar_end_ts = ohlcv.close_ts if ohlcv.close_ts is not None else ohlcv.open_ts
    fo_ts_list = sorted(force_orders, key=lambda item: item[0]) if force_orders else []
    fo_cursor = 0
    recent_fo_prices: list[tuple[int, float]] = []

    bands: list[HeatmapBand] = []
    active_band_indices: list[int] = []
    score_history: list[float] = []
    decay_lambda = float(np.log(2.0) / max(decay_half_life_bars, 1.0))
    decay_lut = np.exp(-decay_lambda * np.arange(n, dtype=np.float64))

    open_ts = ohlcv.open_ts
    lows = ohlcv.low
    highs = ohlcv.high
    q_vol = ohlcv.quote_volume

    for t in range(n):
        ts_t = int(open_ts[t])
        end_ts_t = int(bar_end_ts[t])
        h_t = float(highs[t])
        l_t = float(lows[t])
        atr_t = float(atr[t])

        # Advance causal forceOrder window strictly up to bar close_ts
        while fo_cursor < len(fo_ts_list) and fo_ts_list[fo_cursor][0] <= end_ts_t:
            recent_fo_prices.append(fo_ts_list[fo_cursor])
            fo_cursor += 1
        cutoff_fo = end_ts_t - 3_600_000
        if recent_fo_prices and recent_fo_prices[0][0] < cutoff_fo:
            recent_fo_prices = [item for item in recent_fo_prices if item[0] >= cutoff_fo]

        # 1. Hard SWEPT cut-off on active bands intersecting [l_t, h_t]
        swept_here = 0
        still_active: list[int] = []
        for idx in active_band_indices:
            b = bands[idx]
            if l_t <= b.price_high and h_t >= b.price_low:
                bands[idx] = replace(b, state="SWEPT", swept_idx=t, swept_ts=ts_t)
                swept_here += 1
            else:
                still_active.append(idx)
        active_band_indices = still_active
        swept_at_bar[t] = swept_here

        # 2. Swing confirmation at bar t (pivot p = t - swing_right)
        if atr_t > 1e-12:
            half_bin = 0.125 * atr_t  # 0.25 * ATR_14 total height
            p_hi = int(confirm_high[t])
            p_lo = int(confirm_low[t])
            if p_hi >= 0 or p_lo >= 0:
                candidates: list[tuple[int, HeatmapSide, float]] = []
                if p_hi >= 0:
                    candidates.append((p_hi, "SHORT_LIQ", float(highs[p_hi])))
                if p_lo >= 0:
                    candidates.append((p_lo, "LONG_LIQ", float(lows[p_lo])))

                for p_idx, side, pivot_price in candidates:
                    vol_base = max(float(vol_sma[p_idx]), 1e-9)
                    vol_ratio = min(float(q_vol[p_idx]) / vol_base, 5.0)
                    if vol_ratio < 0.95:
                        continue
                    oi_boost = 0.0
                    if oi_arr is not None and p_idx > 0:
                        valid_pair = (
                            (bool(oi_valid[p_idx]) and bool(oi_valid[p_idx - 1]))
                            if oi_valid is not None
                            else (
                                np.isfinite(oi_arr[p_idx])
                                and np.isfinite(oi_arr[p_idx - 1])
                                and float(oi_arr[p_idx - 1]) > 0.0
                            )
                        )
                        if valid_pair and float(oi_arr[p_idx - 1]) > 0.0:
                            delta_oi = (float(oi_arr[p_idx]) - float(oi_arr[p_idx - 1])) / float(
                                oi_arr[p_idx - 1]
                            )
                            if delta_oi > 0.0:
                                oi_boost = min(delta_oi * 25.0, 2.0)

                    for lev, mmr in LEVERAGE_TIERS:
                        if side == "LONG_LIQ":
                            liq_price = pivot_price * (1.0 - (1.0 / float(lev)) + mmr)
                        else:
                            liq_price = pivot_price * (1.0 + (1.0 / float(lev)) - mmr)

                        if liq_price <= 0.0:
                            continue
                        p_low = liq_price - half_bin
                        p_high = liq_price + half_bin

                        already_swept = bool(
                            np.any(
                                (lows[p_idx + 1 : t + 1] <= p_high)
                                & (highs[p_idx + 1 : t + 1] >= p_low)
                            )
                        )
                        if already_swept:
                            continue

                        # Proximity-aware forceOrder validation within 2 ATR
                        cascade_ok = any(
                            abs(fo_p - liq_price) <= 2.0 * atr_t for _, fo_p in recent_fo_prices
                        )
                        fo_boost = 0.25 if cascade_ok else 0.0

                        raw_score = vol_ratio * _LEV_WEIGHT[lev] * (1.0 + oi_boost + fo_boost)
                        tier = _causal_tier(raw_score, score_history)
                        insort(score_history, raw_score)
                        if tier is None:
                            continue

                        # Bin aggregation: sum density into nearby same-side active band
                        merge_dist = 0.6 * atr_t
                        merged_idx: int | None = None
                        for a_idx in active_band_indices:
                            ab = bands[a_idx]
                            if ab.side == side and abs(ab.price - liq_price) <= merge_dist:
                                merged_idx = a_idx
                                break

                        if merged_idx is not None:
                            existing_b = bands[merged_idx]
                            new_int = existing_b.intensity + raw_score
                            is_high_t = existing_b.tier == "HIGH" or tier == "HIGH"
                            new_tier: HeatmapTier = "HIGH" if is_high_t else "MEDIUM"
                            bands[merged_idx] = replace(
                                existing_b,
                                intensity=new_int,
                                tier=new_tier,
                                cascade_validated=existing_b.cascade_validated or cascade_ok,
                            )
                            continue

                        band_idx = len(bands)
                        bands.append(
                            HeatmapBand(
                                band_id=f"{side}_{lev}x_{ts_t}",
                                side=side,
                                leverage=lev,
                                tier=tier,
                                state="ACTIVE",
                                start_idx=t,
                                start_ts=ts_t,
                                swept_idx=None,
                                swept_ts=None,
                                price=liq_price,
                                price_low=p_low,
                                price_high=p_high,
                                intensity=raw_score,
                                decayed_intensity=raw_score,
                                cascade_validated=cascade_ok,
                            )
                        )
                        active_band_indices.append(band_idx)

        # 3. Record causal summary metrics at bar t
        max_sc = 0.0
        for idx in active_band_indices:
            b = bands[idx]
            decayed = b.intensity * float(decay_lut[t - b.start_idx])
            if decayed > max_sc:
                max_sc = decayed
        active_count[t] = len(active_band_indices)
        max_intensity[t] = max_sc

    last_idx = n - 1
    final_bands = tuple(
        replace(
            b,
            decayed_intensity=b.intensity
            * float(
                decay_lut[
                    max((b.swept_idx if b.swept_idx is not None else last_idx) - b.start_idx, 0)
                ]
            ),
        )
        for b in bands
    )

    return HeatmapResult(
        bands=final_bands,
        active_count=active_count,
        swept_count_at_bar=swept_at_bar,
        max_active_intensity=max_intensity,
    )
