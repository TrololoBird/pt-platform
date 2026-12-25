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
from math import isfinite
from typing import Literal

import numpy as np

from pt_platform.indicators.common import (
    OI_MAX_AGE_MS,
    FloatArr,
    IntArr,
    OHLCVArrays,
    atr_wilder,
    causal_pivot_confirmations,
    rolling_mean,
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
    state: Literal["ACTIVE", "SWEPT", "SUPERSEDED"]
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
    superseded_idx: int | None = None


@dataclass(frozen=True, slots=True)
class HeatmapResult:
    """Complete causal output of PT Heatmap."""

    bands: tuple[HeatmapBand, ...]
    active_count: IntArr
    swept_count_at_bar: IntArr
    max_active_intensity: FloatArr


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
    force_orders: Sequence[tuple[int, float, str]] | None = None,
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

    q_vol_arr = np.nan_to_num(ohlcv.quote_volume, nan=0.0, posinf=0.0, neginf=0.0)
    atr = atr_wilder(ohlcv.high, ohlcv.low, ohlcv.close, period=14)
    vol_sma = rolling_mean(q_vol_arr, 30)
    confirm_high, confirm_low = causal_pivot_confirmations(
        ohlcv.high,
        ohlcv.low,
        left=swing_left,
        right=swing_right,
    )

    oi_arr_l: list[float] | None = (
        ohlcv.open_interest.tolist() if ohlcv.open_interest is not None else None
    )
    oi_ts_l: list[int] | None = (
        ohlcv.oi_ts_ms.tolist() if ohlcv.oi_ts_ms is not None else None
    )
    oi_valid_l: list[bool] | None = (
        ohlcv.oi_valid.tolist() if ohlcv.oi_valid is not None else None
    )
    oi_prev_l: list[float] | None = (
        ohlcv.oi_prev_value.tolist() if ohlcv.oi_prev_value is not None else None
    )
    oi_prev_ts_l: list[int] | None = (
        ohlcv.oi_prev_ts_ms.tolist() if ohlcv.oi_prev_ts_ms is not None else None
    )
    oi_prev_valid_l: list[bool] | None = (
        ohlcv.oi_prev_valid.tolist() if ohlcv.oi_prev_valid is not None else None
    )
    close_ts_l: list[int] | None = (
        ohlcv.close_ts.tolist() if ohlcv.close_ts is not None else None
    )
    bar_end_ts_l: list[int] = close_ts_l if close_ts_l is not None else ohlcv.open_ts.tolist()
    fo_ts_list = sorted(force_orders, key=lambda item: item[0]) if force_orders else []
    fo_cursor = 0
    recent_fo_prices: list[tuple[int, float, str]] = []

    bands: list[HeatmapBand] = []
    band_last_upd: list[int] = []
    active_band_indices: list[int] = []
    score_history: list[float] = []
    decay_lambda = float(np.log(2.0) / max(decay_half_life_bars, 1.0))
    decay_lut_l: list[float] = np.exp(-decay_lambda * np.arange(n, dtype=np.float64)).tolist()

    open_ts_l: list[int] = ohlcv.open_ts.tolist()
    lows_l: list[float] = ohlcv.low.tolist()
    highs_l: list[float] = ohlcv.high.tolist()
    q_vol_l: list[float] = q_vol_arr.tolist()
    atr_l: list[float] = atr.tolist()
    vol_sma_l: list[float] = vol_sma.tolist()
    confirm_high_l: list[int] = confirm_high.tolist()
    confirm_low_l: list[int] = confirm_low.tolist()

    for t in range(n):
        ts_t = open_ts_l[t]
        end_ts_t = bar_end_ts_l[t]
        h_t = highs_l[t]
        l_t = lows_l[t]
        atr_t = atr_l[t]

        # Advance causal forceOrder window strictly up to bar close_ts
        while fo_cursor < len(fo_ts_list) and fo_ts_list[fo_cursor][0] <= end_ts_t:
            recent_fo_prices.append(fo_ts_list[fo_cursor])
            fo_cursor += 1
        cutoff_fo = end_ts_t - max(end_ts_t - ts_t + 1, 3_600_000)
        if recent_fo_prices and recent_fo_prices[0][0] < cutoff_fo:
            recent_fo_prices = [item for item in recent_fo_prices if item[0] >= cutoff_fo]

        # 1. Hard SWEPT cut-off on active bands intersecting [l_t, h_t]
        swept_here = 0
        still_active: list[int] = []
        if isfinite(h_t) and isfinite(l_t):
            for idx in active_band_indices:
                b = bands[idx]
                if l_t <= b.price_high and h_t >= b.price_low:
                    dec = b.intensity * decay_lut_l[t - band_last_upd[idx]]
                    bands[idx] = replace(
                        b, state="SWEPT", swept_idx=t, swept_ts=ts_t, decayed_intensity=dec
                    )
                    swept_here += 1
                else:
                    still_active.append(idx)
            active_band_indices = still_active
        swept_at_bar[t] = swept_here

        # 2. Swing confirmation at bar t (pivot p = t - swing_right)
        p_ref = max(abs(h_t), abs(l_t), 0.0) if (isfinite(h_t) and isfinite(l_t)) else 0.0
        eps_p = max(p_ref * 1e-8, 1e-30)
        if isfinite(atr_t) and atr_t > eps_p:
            half_bin = 0.125 * atr_t  # 0.25 * ATR_14 total height
            p_hi = confirm_high_l[t]
            p_lo = confirm_low_l[t]
            if p_hi >= 0 or p_lo >= 0:
                candidates: list[tuple[int, HeatmapSide, float]] = []
                if p_hi >= 0 and isfinite(highs_l[p_hi]):
                    candidates.append((p_hi, "SHORT_LIQ", highs_l[p_hi]))
                if p_lo >= 0 and isfinite(lows_l[p_lo]):
                    candidates.append((p_lo, "LONG_LIQ", lows_l[p_lo]))

                for p_idx, side, pivot_price in candidates:
                    vol_base = vol_sma_l[p_idx]
                    qv_p = q_vol_l[p_idx]
                    if not (isfinite(vol_base) and isfinite(qv_p)) or vol_base <= 0.0:
                        continue
                    vol_ratio = qv_p / vol_base
                    if not isfinite(vol_ratio):
                        continue
                    if vol_ratio > 5.0:
                        vol_ratio = 5.0
                    if vol_ratio < 0.95:
                        continue
                    oi_boost = 0.0
                    if (
                        oi_arr_l is not None
                        and oi_ts_l is not None
                        and oi_valid_l is not None
                        and close_ts_l is not None
                        and p_idx > 0
                    ):
                        oi_cur = oi_arr_l[p_idx]
                        cur_ts = oi_ts_l[p_idx]
                        cur_valid = oi_valid_l[p_idx]
                        close_ts_p = close_ts_l[p_idx]
                        if (
                            oi_prev_l is not None
                            and oi_prev_ts_l is not None
                            and oi_prev_valid_l is not None
                        ):
                            oi_prev = oi_prev_l[p_idx]
                            prev_ts = oi_prev_ts_l[p_idx]
                            prev_valid = oi_prev_valid_l[p_idx]
                            oi_fresh = (
                                cur_valid
                                and prev_valid
                                and prev_ts > 0
                                and prev_ts < cur_ts <= close_ts_p
                                and close_ts_p - prev_ts <= OI_MAX_AGE_MS
                            )
                        else:
                            oi_prev = oi_arr_l[p_idx - 1]
                            prev_ts = oi_ts_l[p_idx - 1]
                            prev_valid = oi_valid_l[p_idx - 1]
                            close_ts_prev = close_ts_l[p_idx - 1]
                            oi_fresh = (
                                cur_valid
                                and prev_valid
                                and prev_ts > 0
                                and prev_ts < cur_ts <= close_ts_p
                                and close_ts_p - cur_ts <= OI_MAX_AGE_MS
                                and prev_ts <= close_ts_prev
                                and close_ts_prev - prev_ts <= OI_MAX_AGE_MS
                            )
                        if oi_fresh and isfinite(oi_cur) and isfinite(oi_prev) and oi_prev > 0.0:
                            delta_oi = (oi_cur - oi_prev) / oi_prev
                            if isfinite(delta_oi) and delta_oi > 0.0:
                                oi_boost = min(delta_oi * 25.0, 2.0)

                    merge_dist = 0.6 * atr_t
                    fo_rad = 2.0 * atr_t
                    for lev, mmr in LEVERAGE_TIERS:
                        if side == "LONG_LIQ":
                            liq_price = pivot_price * (1.0 - (1.0 / float(lev)) + mmr)
                        else:
                            liq_price = pivot_price * (1.0 + (1.0 / float(lev)) - mmr)

                        if not isfinite(liq_price) or liq_price <= 0.0:
                            continue
                        p_low = max(liq_price - half_bin, abs(liq_price) * 1e-8, 1e-30)
                        p_high = liq_price + half_bin

                        already_swept = False
                        for k in range(p_idx + 1, t + 1):
                            if lows_l[k] <= p_high and highs_l[k] >= p_low:
                                already_swept = True
                                break
                        if already_swept:
                            continue

                        # Proximity-aware forceOrder validation within 2 ATR and matching side
                        expected_fo_side = "SELL" if side == "LONG_LIQ" else "BUY"
                        cascade_ok = False
                        for _, fo_p, fo_side in recent_fo_prices:
                            if (
                                fo_side == expected_fo_side
                                and isfinite(fo_p)
                                and abs(fo_p - liq_price) <= fo_rad
                            ):
                                cascade_ok = True
                                break
                        fo_boost = 0.25 if cascade_ok else 0.0

                        raw_score = vol_ratio * _LEV_WEIGHT[lev] * (1.0 + oi_boost + fo_boost)
                        if not isfinite(raw_score) or raw_score <= 0.0:
                            continue
                        tier = _causal_tier(raw_score, score_history)
                        insort(score_history, raw_score)
                        if tier is None:
                            continue

                        # Causal bin aggregation: decay existing intensity to bar t before adding
                        # fresh inflow; never retroactively mutate tier of an existing MEDIUM band.
                        merged_idx: int | None = None
                        for a_idx in active_band_indices:
                            ab = bands[a_idx]
                            if ab.side != side:
                                continue
                            overlap = min(ab.price_high, p_high) - max(ab.price_low, p_low)
                            if overlap >= 0.8 * min(ab.price_high - ab.price_low, p_high - p_low):
                                merged_idx = a_idx
                                break
                            if merged_idx is None and abs(ab.price - liq_price) <= merge_dist:
                                merged_idx = a_idx

                        if merged_idx is not None:
                            existing_b = bands[merged_idx]
                            decayed_old = (
                                existing_b.intensity * decay_lut_l[t - band_last_upd[merged_idx]]
                            )
                            new_int = decayed_old + raw_score
                            if existing_b.tier == "MEDIUM" and tier == "HIGH":
                                # End the old segment without inventing a market sweep.
                                bands[merged_idx] = replace(
                                    existing_b, state="SUPERSEDED", superseded_idx=t,
                                    decayed_intensity=decayed_old,
                                )
                                active_band_indices.remove(merged_idx)
                                band_idx = len(bands)
                                merged_casc = existing_b.cascade_validated or cascade_ok
                                bands.append(
                                    HeatmapBand(
                                        band_id=f"{side}_{lev}x_{ts_t}_up",
                                        side=side,
                                        leverage=lev,
                                        tier="HIGH",
                                        state="ACTIVE",
                                        start_idx=t,
                                        start_ts=ts_t,
                                        swept_idx=None,
                                        swept_ts=None,
                                        price=existing_b.price,
                                        price_low=existing_b.price_low,
                                        price_high=existing_b.price_high,
                                        intensity=new_int,
                                        decayed_intensity=new_int,
                                        cascade_validated=merged_casc,
                                    )
                                )
                                band_last_upd.append(t)
                                active_band_indices.append(band_idx)
                            else:
                                bands[merged_idx] = replace(
                                    existing_b,
                                    intensity=new_int,
                                    decayed_intensity=new_int,
                                    cascade_validated=existing_b.cascade_validated or cascade_ok,
                                )
                                band_last_upd[merged_idx] = t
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
                        band_last_upd.append(t)
                        active_band_indices.append(band_idx)

        # 3. Record causal summary metrics at bar t
        max_sc = 0.0
        for idx in active_band_indices:
            decayed = bands[idx].intensity * decay_lut_l[t - band_last_upd[idx]]
            if decayed > max_sc:
                max_sc = decayed
        active_count[t] = len(active_band_indices)
        max_intensity[t] = max_sc

    last_idx = n - 1
    final_bands = tuple(
        replace(
            b,
            decayed_intensity=b.intensity * decay_lut_l[max(last_idx - band_last_upd[i], 0)],
        )
        if b.state == "ACTIVE"
        else b
        for i, b in enumerate(bands)
    )

    return HeatmapResult(
        bands=final_bands,
        active_count=active_count,
        swept_count_at_bar=swept_at_bar,
        max_active_intensity=max_intensity,
    )
