"""Asynchronous Matplotlib (Agg) PNG chart renderer in ProcessPoolExecutor(max_workers=1).

Strict rules (AGENTS.md & docs/MASTER_PLAN.md):
- Runs exclusively in ProcessPoolExecutor(max_workers=1) so it never blocks uvloop.
- Uses strictly vector markers (no color emojis in PNG).
- Supports fast rendering (~250ms) with timeout fallback (<= 2.0s) for Telegram sendPhoto.
"""

from __future__ import annotations

import asyncio
import io
import logging
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass
from typing import Any

import numpy as np

from pt_platform.indicators.common import OHLCVArrays
from pt_platform.indicators.disbalance_zones import compute_disbalance_zones
from pt_platform.indicators.liq_heatmap import compute_liq_heatmap
from pt_platform.indicators.liquidity_detector import compute_liquidity_detector
from pt_platform.indicators.neon_channel import compute_neon_channel
from pt_platform.indicators.peak_dump import compute_peak_dump

LOGGER = logging.getLogger("pt_platform.delivery.chart_png")


@dataclass(frozen=True, slots=True)
class ChartRenderRequest:
    """Picklable chart render specification passed to the worker process."""

    symbol: str
    tf: str
    title: str
    ohlcv: OHLCVArrays
    layers: tuple[str, ...] = ("liquidity", "heatmap", "disbalance")
    max_bars: int = 160


def render_chart_png_sync(req: ChartRenderRequest) -> bytes:
    """Render a PNG chart synchronously using Matplotlib Agg with strictly vector markers."""
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.patches import Rectangle

    ohlcv = req.ohlcv
    n_total = len(ohlcv)
    if n_total == 0:
        raise ValueError("Cannot render chart with zero bars")

    start_i = max(0, n_total - req.max_bars)
    view = OHLCVArrays(
        open_ts=ohlcv.open_ts[start_i:],
        open=ohlcv.open[start_i:],
        high=ohlcv.high[start_i:],
        low=ohlcv.low[start_i:],
        close=ohlcv.close[start_i:],
        volume=ohlcv.volume[start_i:],
        quote_volume=ohlcv.quote_volume[start_i:],
        taker_buy_quote_volume=ohlcv.taker_buy_quote_volume[start_i:],
        open_interest=ohlcv.open_interest[start_i:] if ohlcv.open_interest is not None else None,
    )
    n = len(view)
    x = np.arange(n, dtype=np.float64)
    enabled = set(req.layers)
    has_subpane = "disbalance" in enabled

    bg = "#c4c7cc"
    fig: Any
    ax_sub: Any = None
    if has_subpane:
        fig, (ax, ax_sub) = plt.subplots(
            2,
            1,
            figsize=(10.0, 6.2),
            dpi=110,
            gridspec_kw={"height_ratios": [3.4, 1.0], "hspace": 0.08},
            sharex=True,
        )
    else:
        fig, ax = plt.subplots(1, 1, figsize=(10.0, 5.2), dpi=110)

    fig.patch.set_facecolor(bg)
    ax.set_facecolor(bg)

    # 1. Candlesticks (vector lines + rectangles)
    up = view.close >= view.open
    for i in range(n):
        color = "#1f5f46" if bool(up[i]) else "#1b1f26"
        ax.vlines(
            x[i], float(view.low[i]), float(view.high[i]), color=color, linewidth=0.8, zorder=3
        )
        body_lo = min(float(view.open[i]), float(view.close[i]))
        body_h = max(abs(float(view.close[i]) - float(view.open[i])), 1e-9)
        ax.add_patch(
            Rectangle(
                (x[i] - 0.32, body_lo),
                0.64,
                body_h,
                facecolor=color,
                edgecolor=color,
                zorder=4,
            )
        )

    # 2. PT Liquidity Detector
    if "liquidity" in enabled:
        liq = compute_liquidity_detector(view)
        for z in liq.zones:
            is_bull = z.direction == "BULL"
            edge = "#5f6670" if z.kind == "MICRO_BASE" else ("#148c58" if is_bull else "#c43042")
            fill = "#78808c" if z.kind == "MICRO_BASE" else ("#148c58" if is_bull else "#c43042")
            w = max(z.end_idx - z.start_idx, 1)
            ax.add_patch(
                Rectangle(
                    (z.start_idx, z.bottom),
                    w,
                    z.top - z.bottom,
                    facecolor="none",
                    edgecolor=edge,
                    linewidth=1.0,
                    linestyle="--" if z.state == "TRAP" else "-",
                    zorder=2,
                )
            )
            if z.state != "MITIGATED":
                ax.add_patch(
                    Rectangle(
                        (z.end_idx, z.bottom),
                        max(n - z.end_idx, 1),
                        z.top - z.bottom,
                        facecolor=fill,
                        alpha=0.22,
                        edgecolor="none",
                        zorder=1,
                    )
                )

    # 3. PT Heatmap (hard SWEPT cut-off)
    if "heatmap" in enabled:
        hm = compute_liq_heatmap(view)
        for b in hm.bands:
            x_end = b.swept_idx if (b.state == "SWEPT" and b.swept_idx is not None) else n
            col = "#ef1212" if b.tier == "HIGH" else "#a448b0"
            ax.hlines(
                b.price,
                b.start_idx,
                max(x_end, b.start_idx + 1),
                colors=col,
                linewidth=2.6 if b.tier == "HIGH" else 1.8,
                alpha=0.85,
                zorder=2,
            )

    # 4. PT Neon Channel
    if "neon" in enabled:
        nc = compute_neon_channel(view)
        ax.plot(x, nc.mid, color="#64748b", linestyle="--", linewidth=0.9, zorder=2)
        ax.fill_between(x, nc.upper_inner, nc.upper_outer, color="#8b5cf6", alpha=0.16, zorder=1)
        ax.fill_between(x, nc.lower_outer, nc.lower_inner, color="#14b8a6", alpha=0.16, zorder=1)
        ax.plot(x, nc.upper_inner, color="#7c3aed", linewidth=1.1, zorder=2)
        ax.plot(x, nc.lower_inner, color="#0d9488", linewidth=1.1, zorder=2)

    # 5. PT Peak & Dump (strictly vector markers: D / ^ / v / *)
    if "peak_dump" in enabled:
        pd_res = compute_peak_dump(view)
        for ev in pd_res.events:
            is_dump = ev.side == "DUMP"
            ax.axvline(
                ev.bar_idx,
                color="#3b82f6" if is_dump else "#ef4444",
                alpha=0.22,
                linewidth=1.5,
                zorder=1,
            )
            if ev.grade == "SNIPER":
                marker, mcol = "*", "#f59e0b"
            elif ev.grade == "GOLDEN":
                marker, mcol = "D", "#f59e0b"
            else:
                marker = "^" if is_dump else "v"
                mcol = "#16a34a" if is_dump else "#dc2626"
            ax.scatter([ev.bar_idx], [ev.price], marker=marker, color=mcol, s=55, zorder=5)

    # 6. PT Disbalance Zones lower subplot (vector triangle markers, zero emojis)
    if has_subpane and ax_sub is not None:
        dz = compute_disbalance_zones(view)
        ax_sub.set_facecolor(bg)
        colors = ["#dc4444" if float(v) >= 0 else "#149e63" for v in dz.score]
        ax_sub.bar(x, dz.score, width=0.8, color=colors, alpha=0.85, zorder=2)
        ax_sub.axhline(55.0, color="#dc4444", linestyle=":", linewidth=0.8)
        ax_sub.axhline(-55.0, color="#149e63", linestyle=":", linewidth=0.8)
        ax_sub.set_ylim(-105.0, 105.0)
        ax_sub.grid(True, alpha=0.15)
        bull_idx = np.nonzero(dz.signal > 0)[0]
        bear_idx = np.nonzero(dz.signal < 0)[0]
        if bull_idx.size > 0:
            ax.scatter(
                bull_idx,
                view.low[bull_idx] * 0.996,
                marker="^",
                color="#0ea5e9",
                edgecolor="#111827",
                s=60,
                zorder=6,
            )
        if bear_idx.size > 0:
            ax.scatter(
                bear_idx,
                view.high[bear_idx] * 1.004,
                marker="v",
                color="#f43f5e",
                edgecolor="#111827",
                s=60,
                zorder=6,
            )

    try:
        ax.set_title(
            f"{req.title}  ({req.symbol} | {req.tf})",
            fontsize=11,
            fontweight="bold",
            loc="left",
        )
        ax.grid(True, alpha=0.15)
        ax.set_xlim(-1, n + 2)
        fig.tight_layout()

        buf = io.BytesIO()
        fig.savefig(buf, format="png", facecolor=bg)
        return buf.getvalue()
    finally:
        plt.close(fig)


class AsyncChartRenderer:
    """Async wrapper over ProcessPoolExecutor(max_workers=1) with strict timeout guard."""

    def __init__(self) -> None:
        self._pool = ProcessPoolExecutor(max_workers=1)

    async def render_png(
        self,
        request: ChartRenderRequest,
        *,
        timeout_s: float = 2.0,
    ) -> bytes | None:
        loop = asyncio.get_running_loop()
        try:
            return await asyncio.wait_for(
                loop.run_in_executor(self._pool, render_chart_png_sync, request),
                timeout=timeout_s,
            )
        except TimeoutError:
            LOGGER.warning(
                "PNG render timed out (>%.1fs) for %s %s", timeout_s, request.symbol, request.tf
            )
            return None
        except Exception as exc:
            LOGGER.warning("PNG render failed for %s %s: %s", request.symbol, request.tf, exc)
            return None

    def close(self) -> None:
        self._pool.shutdown(wait=False, cancel_futures=True)
