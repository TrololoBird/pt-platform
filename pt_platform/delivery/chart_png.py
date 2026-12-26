"""Headless Matplotlib (Agg) PNG chart renderer executed in ProcessPoolExecutor(max_workers=1).

Strict invariants:
- Pure vector markers only (NO color emojis in PNG).
- `try / finally: plt.close(fig)` starts immediately after `plt.subplots()`.
- Uses `layout="constrained"` (zero tight_layout UserWarning).
- Clips far Heatmap bands to visible candle price range so candles are never squashed.
- UTC time axis, optional Entry/SL/TP plan levels & plan_id in title.
"""

from __future__ import annotations

import asyncio
import datetime
import io
import logging
import multiprocessing
from concurrent.futures import ProcessPoolExecutor
from concurrent.futures.process import BrokenProcessPool
from dataclasses import dataclass, replace

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt
import numpy as np
from matplotlib.axes import Axes
from matplotlib.patches import Rectangle

from pt_platform.indicators.common import OHLCVArrays
from pt_platform.indicators.disbalance_zones import compute_disbalance_zones
from pt_platform.indicators.liq_heatmap import compute_liq_heatmap
from pt_platform.indicators.liquidity_detector import LiquidityZone, compute_liquidity_detector
from pt_platform.indicators.neon_channel import compute_neon_channel
from pt_platform.indicators.peak_dump import compute_peak_dump
from pt_platform.indicators.reversal_zones import compute_reversal_zones

LOGGER = logging.getLogger("pt_platform.delivery.chart_png")


@dataclass(frozen=True, slots=True)
class ChartRenderRequest:
    """Self-contained picklable payload sent to the single Matplotlib worker process."""

    symbol: str
    tf: str
    title: str
    ohlcv: OHLCVArrays
    market: str = "futures"
    force_orders: tuple[tuple[int, float, str], ...] = ()
    theme: str = "light"
    show_liquidity: bool = True
    show_heatmap: bool = True
    show_neon: bool = False
    show_disbalance: bool = True
    show_peak_dump: bool = True
    layers: tuple[str, ...] | None = None
    max_bars: int = 160
    bar_open_ms: int | None = None
    plan_id: str | None = None
    entry_price: float | None = None
    sl_price: float | None = None
    tp_price: float | None = None
    tp1_price: float | None = None
    tick_size: float = 0.0
    volume_bars: OHLCVArrays | None = None
    volume_source_tf: str = ""
    aged_zones: tuple[LiquidityZone, ...] = ()


def _slice_tail(ohlcv: OHLCVArrays, max_bars: int) -> OHLCVArrays:
    n = len(ohlcv)
    if n <= max_bars:
        return ohlcv
    start = n - max_bars
    return OHLCVArrays(
        open_ts=ohlcv.open_ts[start:],
        open=ohlcv.open[start:],
        high=ohlcv.high[start:],
        low=ohlcv.low[start:],
        close=ohlcv.close[start:],
        volume=ohlcv.volume[start:],
        quote_volume=ohlcv.quote_volume[start:],
        taker_buy_quote_volume=ohlcv.taker_buy_quote_volume[start:],
        open_interest=ohlcv.open_interest[start:] if ohlcv.open_interest is not None else None,
        close_ts=ohlcv.close_ts[start:] if ohlcv.close_ts is not None else None,
        oi_ts_ms=ohlcv.oi_ts_ms[start:] if ohlcv.oi_ts_ms is not None else None,
        oi_valid=ohlcv.oi_valid[start:] if ohlcv.oi_valid is not None else None,
    )


def _format_utc_ticks(ax: Axes, open_ts: np.ndarray) -> None:
    n = int(open_ts.shape[0])
    if n == 0:
        return
    step = max(n // 6, 1)
    idxs = list(range(0, n, step))
    if idxs[-1] != n - 1:
        # Drop penultimate tick if too close to final bar to prevent overlapping UTC labels
        if len(idxs) > 1 and (n - 1 - idxs[-1]) < max(step // 2, 2):
            idxs[-1] = n - 1
        else:
            idxs.append(n - 1)
    labels = [
        datetime.datetime.fromtimestamp(int(open_ts[i]) / 1000.0, tz=datetime.UTC).strftime(
            "%d %b %H:%M"
        )
        for i in idxs
    ]
    ax.set_xticks(idxs)
    ax.set_xticklabels(labels, fontsize=7.5)


def render_chart_png_sync(req: ChartRenderRequest) -> bytes:
    """Render full analytical chart PNG in memory (runs inside dedicated worker process)."""
    full = req.ohlcv
    total_n = len(full)
    if total_n == 0:
        raise ValueError("Cannot render empty OHLCV array")

    if req.bar_open_ms is not None and int(full.open_ts[-1]) != req.bar_open_ms:
        raise ValueError("Chart snapshot does not end on the requested bar")

    # Compute indicators on FULL window before slicing tail for display
    layer_set = set(req.layers) if req.layers is not None else None
    is_spot = req.market == "spot"
    show_liq = ("liquidity" in layer_set) if layer_set is not None else req.show_liquidity
    show_hm = (
        ("heatmap" in layer_set) if layer_set is not None else req.show_heatmap
    ) and not is_spot
    show_neon = ("neon" in layer_set) if layer_set is not None else req.show_neon
    show_pd = ("peak_dump" in layer_set) if layer_set is not None else req.show_peak_dump
    show_disb = ("disbalance" in layer_set) if layer_set is not None else req.show_disbalance
    show_rev = ("reversal" in layer_set) if layer_set is not None else is_spot

    ld_res = (
        compute_liquidity_detector(
            full,
            market=req.market,
            symbol=req.symbol,
            tf=req.tf,
            volume_bars=req.volume_bars,
            volume_source_tf=req.volume_source_tf,
            tick_size=req.tick_size,
        )
        if show_liq else None
    )
    if ld_res is not None and req.aged_zones:
        existing_ids = {z.zone_id for z in ld_res.zones}
        extra = tuple(z for z in req.aged_zones if z.zone_id not in existing_ids)
        if extra:
            ld_res = replace(ld_res, zones=extra + ld_res.zones)
    hm_res = compute_liq_heatmap(full, force_orders=req.force_orders) if show_hm else None
    nc_res = compute_neon_channel(full) if show_neon else None
    pd_res = compute_peak_dump(full) if show_pd else None
    dz_res = compute_disbalance_zones(full) if show_disb else None
    rv_res = compute_reversal_zones(full) if show_rev else None

    start_off = max(total_n - req.max_bars, 0)
    view = _slice_tail(full, req.max_bars)
    n = len(view)
    x = np.arange(n, dtype=np.float64)

    is_dark = req.theme == "dark"
    bg = "#0f131a" if is_dark else "#c4c7cc"
    fg = "#cfd8e3" if is_dark else "#14181f"
    up_col = "#0f8a5f" if is_dark else "#1f5f46"
    dn_col = "#dc2626" if is_dark else "#1b1f26"

    has_subpane = show_disb or show_rev
    fig, axes = plt.subplots(
        2 if has_subpane else 1,
        1,
        squeeze=False,
        figsize=(12.0, 7.2 if has_subpane else 5.8),
        dpi=115,
        gridspec_kw={"height_ratios": [3.5, 1.0]} if has_subpane else None,
        sharex=True,
        layout="constrained",
    )
    try:
        ax: Axes = axes[0, 0]
        ax_sub: Axes | None = axes[1, 0] if has_subpane else None
        fig.patch.set_facecolor(bg)
        ax.set_facecolor(bg)
        ax.tick_params(colors=fg)
        for spine in ax.spines.values():
            spine.set_color("#475569" if is_dark else "#64748b")

        lows_ok = view.low[np.isfinite(view.low)]
        highs_ok = view.high[np.isfinite(view.high)]
        if lows_ok.size == 0 or highs_ok.size == 0:
            raise ValueError("No finite OHLCV values to render")
        p_min = float(np.min(lows_ok))
        p_max = float(np.max(highs_ok))
        p_span = max(p_max - p_min, max(abs(p_max), abs(p_min)) * 0.01, 1e-30)
        y_lo = p_min - 0.12 * p_span
        y_hi = p_max + 0.12 * p_span

        # 1. Candlesticks
        for i in range(n):
            o_i = float(view.open[i])
            h_i = float(view.high[i])
            l_i = float(view.low[i])
            c_i = float(view.close[i])
            if not all(np.isfinite(v) for v in (o_i, h_i, l_i, c_i)):
                continue
            col = up_col if c_i >= o_i else dn_col
            ax.plot([i, i], [l_i, h_i], color=col, linewidth=0.9, zorder=3)
            body_bot = min(o_i, c_i)
            body_h = max(abs(c_i - o_i), p_span * 0.0015)
            ax.add_patch(
                Rectangle(
                    (i - 0.32, body_bot),
                    0.64,
                    body_h,
                    facecolor=col,
                    edgecolor=col,
                    linewidth=0.5,
                    zorder=4,
                )
            )

        # 2. PT Liquidity Detector: PP_EARLY is informational only, never a working zone in PNG
        if ld_res is not None:
            for z in ld_res.zones:
                if (
                    z.state not in ("ACTIVE", "TRAP", "DOUBLE_TRAP")
                    or z.first_touch_idx is not None
                    or z.construct == "PP_EARLY"
                ):
                    continue
                z_start = max(z.start_idx - start_off, 0)
                z_end = n - 1
                w = max(z_end - z_start + 1, 1)
                col, alpha = ("#149e63", 0.18) if z.direction == "BULL" else ("#dc4444", 0.18)
                ax.add_patch(
                    Rectangle(
                        (z_start - 0.4, z.bottom),
                        w,
                        max(z.top - z.bottom, p_span * 0.002),
                        facecolor=col,
                        edgecolor=col,
                        linestyle="-",
                        alpha=alpha,
                        linewidth=0.8,
                        zorder=2,
                    )
                )
                ax.plot(
                    [z_start, z_end],
                    [z.poc, z.poc],
                    color=col,
                    linestyle="--" if z.kind == "PP" else "-",
                    linewidth=1.2,
                    alpha=0.85,
                    zorder=3,
                )

        # 3. PT Heatmap (matches primitives.js palette & clipped to visible price scale)
        if hm_res is not None:
            for b in hm_res.bands:
                if b.state == "SUPERSEDED" or b.price < y_lo or b.price > y_hi:
                    continue
                b_start = max(b.start_idx - start_off, 0)
                b_end = (
                    b.swept_idx - start_off
                    if b.state == "SWEPT" and b.swept_idx is not None
                    else n - 1
                )
                if b_end < 0:
                    continue
                b_end = min(b_end, n - 1)
                col = "#ef4444" if b.side == "LONG_LIQ" else "#10b981"
                alpha = 0.14 if b.state == "SWEPT" else (0.48 if b.tier == "HIGH" else 0.30)
                ax.hlines(
                    b.price,
                    b_start,
                    b_end,
                    colors=col,
                    linewidth=2.2 if b.tier == "HIGH" else 1.4,
                    alpha=alpha,
                    zorder=2,
                )

        # 4. PT Neon Channel
        if nc_res is not None:
            ax.plot(x, nc_res.mid[start_off:], color="#64748b", linestyle="--", linewidth=0.9)
            ax.plot(x, nc_res.upper_outer[start_off:], color="#a855f7", linewidth=1.1)
            ax.plot(x, nc_res.upper_inner[start_off:], color="#a855f7", linewidth=0.8, alpha=0.6)
            ax.plot(x, nc_res.lower_inner[start_off:], color="#14b8a6", linewidth=0.8, alpha=0.6)
            ax.plot(x, nc_res.lower_outer[start_off:], color="#14b8a6", linewidth=1.1)

        # 5. PT Peak & Dump
        if pd_res is not None:
            for ev in pd_res.events:
                if ev.bar_idx < start_off:
                    continue
                vi = ev.bar_idx - start_off
                is_dump = ev.side == "DUMP"
                ax.axvline(
                    vi,
                    color="#3b82f6" if is_dump else "#ef4444",
                    alpha=0.2,
                    linewidth=1.3,
                    zorder=1,
                )
                if ev.grade == "SNIPER":
                    marker, mcol = "*", "#f59e0b"
                elif ev.grade == "GOLDEN":
                    marker, mcol = "D", "#f59e0b"
                else:
                    marker = "^" if is_dump else "v"
                    mcol = "#16a34a" if is_dump else "#dc2626"
                ax.scatter([vi], [ev.price], marker=marker, color=mcol, s=55, zorder=5)

        # 6. TradePlan levels (Entry / SL / TP1 / TP); clip very distant TP so candles stay legible
        base_lo, base_hi = y_lo, y_hi
        used_right_ys: list[float] = []
        for lvl, label, col, ls in (
            (req.entry_price, "ENTRY", "#0ea5e9", "-"),
            (req.sl_price, "SL", "#ef4444", "--"),
            (req.tp1_price, "TP1", "#149e63", ":"),
            (req.tp_price, "TP", "#16a34a", "--"),
        ):
            if lvl is None or not np.isfinite(lvl) or lvl <= 0.0:
                continue
            if label == "TP" and (lvl > base_hi + 2.2 * p_span or lvl < base_lo - 2.2 * p_span):
                edge_y = y_hi - 0.04 * p_span if lvl > base_hi else y_lo + 0.04 * p_span
                ax.text(
                    n - 0.5,
                    edge_y,
                    f" TP -> {lvl:.6g}",
                    color=col,
                    fontsize=7.5,
                    fontweight="bold",
                    va="center",
                    zorder=7,
                )
                used_right_ys.append(edge_y)
                continue
            y_lo = min(y_lo, lvl - 0.04 * p_span)
            y_hi = max(y_hi, lvl + 0.04 * p_span)
            ax.axhline(lvl, color=col, linestyle=ls, linewidth=1.1, alpha=0.85, zorder=6)
            ax.text(
                n - 0.5,
                lvl,
                f" {label} {lvl:.6g}",
                color=col,
                fontsize=7.5,
                fontweight="bold",
                va="center",
                zorder=7,
            )
            used_right_ys.append(float(lvl))

        # 6a. Peak & Dump dynamic threshold lines/labels within visible price range
        if pd_res is not None:
            min_label_gap = 0.055 * max(y_hi - y_lo, p_span)
            for lvl, label, col in (
                (pd_res.threshold_star_high, "Порог ★", "#f59e0b"),
                (pd_res.overheat_zone, "Перегрев", "#d13b4c"),
                (pd_res.interest_zone, "Интерес", "#14b8a6"),
                (pd_res.threshold_star_low, "Порог ★", "#f59e0b"),
            ):
                if not np.isfinite(lvl) or lvl <= 0.0 or lvl < y_lo or lvl > y_hi:
                    continue
                ax.axhline(lvl, color=col, linestyle=":", linewidth=0.9, alpha=0.55, zorder=2)
                if all(abs(lvl - py) >= min_label_gap for py in used_right_ys):
                    ax.text(
                        n - 0.85,
                        lvl,
                        label,
                        color=col,
                        fontsize=7.0,
                        fontweight="bold",
                        va="center",
                        ha="right",
                        bbox={
                            "boxstyle": "round,pad=0.16",
                            "facecolor": bg,
                            "edgecolor": "none",
                            "alpha": 0.78,
                        },
                        clip_on=True,
                        alpha=0.95,
                        zorder=7,
                    )
                    used_right_ys.append(float(lvl))

        # 6b. Spot 1D Macro Floor, accumulation bars & touch dots overlay
        acc_idx = np.empty(0, dtype=np.intp)
        if rv_res is not None:
            fl = rv_res.macro_floor[start_off:]
            ax.plot(x, fl, color="#f59e0b", linewidth=1.4, linestyle="-", alpha=0.9, zorder=5)
            fl_ok = fl[np.isfinite(fl)]
            if fl_ok.size > 0:
                y_lo = min(y_lo, float(np.min(fl_ok)) - 0.04 * p_span)
            acc_idx = np.nonzero(rv_res.accumulation_bar[start_off:] & np.isfinite(fl))[0]
            if acc_idx.size > 0:
                bar_depth = 0.07 * p_span
                ax.vlines(
                    acc_idx,
                    fl[acc_idx] - bar_depth,
                    fl[acc_idx],
                    colors="#10b981",
                    linewidth=2.4,
                    alpha=0.85,
                    zorder=4,
                )
                y_lo = min(y_lo, float(np.min(fl[acc_idx])) - bar_depth - 0.02 * p_span)
            touch_idx = np.nonzero(rv_res.touch_signal[start_off:] & np.isfinite(fl))[0]
            if touch_idx.size > 0:
                ax.scatter(
                    touch_idx,
                    fl[touch_idx] + 0.012 * p_span,
                    marker="o",
                    color="#f43f5e",
                    s=24,
                    linewidths=0.0,
                    zorder=6,
                )

        # 7. PT Disbalance Zones or Spot Capitulation lower subplot
        if has_subpane and ax_sub is not None and dz_res is not None:
            dz_score = dz_res.score[start_off:]
            dz_sig = dz_res.signal[start_off:]
            ax_sub.set_facecolor(bg)
            ax_sub.tick_params(colors=fg)
            colors = ["#dc4444" if float(v) >= 0 else "#149e63" for v in dz_score]
            ax_sub.bar(x, dz_score, width=0.8, color=colors, alpha=0.85, zorder=2)
            ax_sub.axhline(55.0, color="#dc4444", linestyle=":", linewidth=0.8)
            ax_sub.axhline(-55.0, color="#149e63", linestyle=":", linewidth=0.8)
            ax_sub.set_ylim(-105.0, 105.0)
            ax_sub.grid(True, alpha=0.15)
            bull_idx = np.nonzero(dz_sig > 0)[0]
            bear_idx = np.nonzero(dz_sig < 0)[0]
            if bull_idx.size > 0:
                ax.scatter(
                    bull_idx,
                    view.low[bull_idx] * 0.996,
                    marker="^",
                    color="#0ea5e9",
                    edgecolor="#111827",
                    s=55,
                    zorder=6,
                )
            if bear_idx.size > 0:
                ax.scatter(
                    bear_idx,
                    view.high[bear_idx] * 1.004,
                    marker="v",
                    color="#f43f5e",
                    edgecolor="#111827",
                    s=55,
                    zorder=6,
                )
            _format_utc_ticks(ax_sub, view.open_ts)
        elif has_subpane and ax_sub is not None and rv_res is not None:
            cap_arr = rv_res.capitulation_index[start_off:]
            cap_ema = rv_res.capitulation_ema[start_off:]
            ax_sub.set_facecolor(bg)
            ax_sub.tick_params(colors=fg)
            if acc_idx.size > 0:
                ax_sub.bar(acc_idx, 105.0, width=0.9, color="#14b8a6", alpha=0.18, zorder=1)
            ax_sub.plot(x, cap_arr, color="#f59e0b", linewidth=1.2, zorder=3)
            ax_sub.plot(x, cap_ema, color="#38bdf8", linewidth=1.0, linestyle="--", zorder=2)
            ax_sub.axhline(55.0, color="#ef4444", linestyle=":", linewidth=0.8)
            ax_sub.set_ylim(0.0, 105.0)
            ax_sub.grid(True, alpha=0.15)
            _format_utc_ticks(ax_sub, view.open_ts)
        else:
            _format_utc_ticks(ax, view.open_ts)

        plan_suffix = f" | Plan {req.plan_id[:10]}" if req.plan_id else ""
        title = req.title.replace("FRVP", "POC и зоны")
        if show_liq and "POC и зоны" not in title:
            title += " · POC и зоны"
        ax.set_title(
            f"{title}  ({req.symbol} | {req.tf}{plan_suffix}) [UTC]",
            fontsize=10.5,
            fontweight="bold",
            color=fg,
            loc="left",
        )
        ax.grid(True, alpha=0.15)
        ax.set_xlim(-1, n + 6)
        ax.set_ylim(y_lo, y_hi)

        buf = io.BytesIO()
        fig.savefig(buf, format="png", facecolor=bg)
        return buf.getvalue()
    finally:
        plt.close(fig)


class AsyncChartRenderer:
    """Async wrapper over ProcessPoolExecutor(max_workers=1) with timeout & respawn guard."""

    def __init__(self) -> None:
        self._lock = asyncio.Lock()
        self._pool = ProcessPoolExecutor(
            max_workers=1, mp_context=multiprocessing.get_context("spawn")
        )

    def _respawn_pool(self) -> None:
        old = self._pool
        self._pool = ProcessPoolExecutor(
            max_workers=1, mp_context=multiprocessing.get_context("spawn")
        )
        try:
            kill_workers = getattr(old, "kill_workers", None)
            if callable(kill_workers):
                kill_workers()
            else:
                procs = getattr(old, "_processes", None)
                if isinstance(procs, dict):
                    for proc in list(procs.values()):
                        if proc.is_alive():
                            proc.kill()
        except (OSError, RuntimeError) as exc:
            LOGGER.warning("Failed to kill timed-out PNG worker: %s", exc)
        old.shutdown(wait=False, cancel_futures=True)

    async def render_png(
        self,
        request: ChartRenderRequest,
        *,
        timeout_s: float = 2.5,
    ) -> bytes | None:
        async with self._lock:
            loop = asyncio.get_running_loop()
            try:
                return await asyncio.wait_for(
                    loop.run_in_executor(self._pool, render_chart_png_sync, request),
                    timeout=timeout_s,
                )
            except TimeoutError:
                LOGGER.warning(
                    "PNG render timed out (>%.1fs) for %s %s; respawning worker",
                    timeout_s,
                    request.symbol,
                    request.tf,
                )
                self._respawn_pool()
                return None
            except BrokenProcessPool as exc:
                LOGGER.warning(
                    "PNG render worker crashed (%s) for %s %s; respawning worker",
                    exc,
                    request.symbol,
                    request.tf,
                )
                self._respawn_pool()
                return None

    def close(self) -> None:
        self._pool.shutdown(wait=False, cancel_futures=True)
