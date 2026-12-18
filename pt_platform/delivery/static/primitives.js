/* Lightweight Charts v5.4.0 ISeriesPrimitive overlays for PT Platform */

function toX(chart, series, timeSec, fallbackWidth) {
  const ts = chart.timeScale();
  const direct = ts.timeToCoordinate(timeSec);
  if (direct !== null && Number.isFinite(direct)) {
    return direct;
  }
  const data = series.data ? series.data() : [];
  if (!data || data.length === 0) return null;
  if (timeSec <= data[0].time) {
    const first = ts.timeToCoordinate(data[0].time);
    return first !== null ? first : 0;
  }
  if (timeSec >= data[data.length - 1].time) {
    return fallbackWidth;
  }
  return null;
}

class LiquidityDetectorPrimitive {
  constructor() {
    this._chart = null;
    this._series = null;
    this._requestUpdate = null;
    this._zones = [];
    this._visible = true;
    this._paneView = {
      zOrder: () => "bottom",
      renderer: () => ({ draw: (target) => this._draw(target) }),
    };
  }
  attached(param) {
    this._chart = param.chart;
    this._series = param.series;
    this._requestUpdate = param.requestUpdate;
  }
  detached() {
    this._chart = null;
    this._series = null;
    this._requestUpdate = null;
  }
  setData(zones, visible) {
    this._zones = Array.isArray(zones) ? zones : [];
    this._visible = Boolean(visible);
    if (this._requestUpdate) this._requestUpdate();
  }
  updateAllViews() {}
  paneViews() { return this._visible ? [this._paneView] : []; }

  _draw(target) {
    if (!this._visible || !this._chart || !this._series || this._zones.length === 0) return;
    target.useBitmapCoordinateSpace((scope) => {
      const ctx = scope.context;
      const hpr = scope.horizontalPixelRatio;
      const vpr = scope.verticalPixelRatio;
      const widthCss = scope.mediaSize.width;
      const rightPx = scope.bitmapSize.width;

      ctx.save();
      for (const z of this._zones) {
        const yTop = this._series.priceToCoordinate(z.top);
        const yBot = this._series.priceToCoordinate(z.bottom);
        if (yTop === null || yBot === null) continue;

        const x1Raw = toX(this._chart, this._series, z.start_time, widthCss);
        let x2Raw = toX(this._chart, this._series, z.end_time, widthCss);
        if (x1Raw === null && z.state === "MITIGATED") continue;

        const x1 = x1Raw !== null ? x1Raw : 0;
        if (x2Raw === null) x2Raw = x1 + 6;
        if (x2Raw < x1 + 4) x2Raw = x1 + 4;

        const topPx = Math.min(yTop, yBot) * vpr;
        const botPx = Math.max(yTop, yBot) * vpr;
        const boxH = Math.max(botPx - topPx, 2.5 * vpr);
        const x1Px = x1 * hpr;
        const x2Px = x2Raw * hpr;

        const isMicro = z.kind === "MICRO_BASE";
        const isRange = z.kind === "RANGE";
        const isPP = z.kind === "PP";
        const isBull = z.direction === "BULL";

        let stroke = isBull ? "rgba(20, 140, 88, 0.92)" : "rgba(196, 48, 66, 0.92)";
        let fill = isBull ? "rgba(20, 140, 88, 0.24)" : "rgba(196, 48, 66, 0.24)";
        if (isMicro) {
          stroke = "rgba(95, 102, 112, 0.9)";
          fill = "rgba(120, 128, 140, 0.22)";
        } else if (isRange) {
          stroke = "rgba(71, 85, 105, 0.85)";
          fill = "rgba(100, 116, 139, 0.16)";
        }

        // Draw structural box if visible on screen
        if (x2Px >= 0 && x1Px <= rightPx) {
          ctx.lineWidth = Math.max(1, hpr);
          if (z.state === "TRAP") ctx.setLineDash([4 * hpr, 3 * hpr]);
          else if (isPP) ctx.setLineDash([2 * hpr, 2 * hpr]);
          else ctx.setLineDash([]);
          ctx.strokeStyle = stroke;
          ctx.strokeRect(x1Px, topPx, Math.max(x2Px - x1Px, 3 * hpr), boxH);
        }

        // Extend semi-transparent colored band to right edge for ALL unmitigated zones
        if (z.state !== "MITIGATED") {
          const bandStartPx = Math.max(x2Px, 0);
          if (rightPx > bandStartPx) {
            ctx.fillStyle = fill;
            ctx.fillRect(bandStartPx, topPx, rightPx - bandStartPx, boxH);
          }

          const yPoc = this._series.priceToCoordinate(z.poc);
          if (yPoc !== null && !isPP && x2Px >= 0) {
            ctx.setLineDash([3 * hpr, 4 * hpr]);
            ctx.strokeStyle = stroke;
            ctx.beginPath();
            ctx.moveTo(Math.max(x1Px, 0), yPoc * vpr);
            ctx.lineTo(x2Px, yPoc * vpr);
            ctx.stroke();
          }

          let tag = "";
          if (isPP) tag = "ПП";
          else if (isRange) tag = "Рейндж";
          else if (z.state === "TRAP") tag = "Ловушка";
          else if (z.state === "DOUBLE_TRAP") tag = "2x Ловушка";
          else if (z.structure === "BASE_IN_BASE") tag = "БвБ";
          else if (z.structure === "BASE_ON_BASE") tag = "БнБ";
          else if (z.structure === "BASE_PLUS_BASE") tag = "Б+Б";

          if (tag) {
            ctx.setLineDash([]);
            ctx.font = `600 ${Math.round(10 * vpr)}px sans-serif`;
            ctx.fillStyle = stroke;
            ctx.fillText(tag, bandStartPx + 4 * hpr, topPx + 11 * vpr);
          }
        }
      }
      ctx.restore();
    });
  }
}

class HeatmapPrimitive {
  constructor() {
    this._chart = null;
    this._series = null;
    this._requestUpdate = null;
    this._bands = [];
    this._visible = true;
    this._paneView = {
      zOrder: () => "bottom",
      renderer: () => ({ draw: (target) => this._draw(target) }),
    };
  }
  attached(param) {
    this._chart = param.chart;
    this._series = param.series;
    this._requestUpdate = param.requestUpdate;
  }
  detached() { this._chart = null; this._series = null; this._requestUpdate = null; }
  setData(bands, visible) {
    this._bands = Array.isArray(bands) ? bands : [];
    this._visible = Boolean(visible);
    if (this._requestUpdate) this._requestUpdate();
  }
  updateAllViews() {}
  paneViews() { return this._visible ? [this._paneView] : []; }

  _draw(target) {
    if (!this._visible || !this._chart || !this._series || this._bands.length === 0) return;
    target.useBitmapCoordinateSpace((scope) => {
      const ctx = scope.context;
      const hpr = scope.horizontalPixelRatio;
      const vpr = scope.verticalPixelRatio;
      const widthCss = scope.mediaSize.width;

      ctx.save();
      const activeBands = this._bands.filter((b) => b.state === "ACTIVE");
      const sweptBands = this._bands.filter((b) => b.state === "SWEPT").slice(-10);
      const visibleBands = [
        ...activeBands.sort((a, b) => b.intensity - a.intensity).slice(0, 12),
        ...sweptBands,
      ];

      for (const b of visibleBands) {
        const yTop = this._series.priceToCoordinate(b.price_high);
        const yBot = this._series.priceToCoordinate(b.price_low);
        if (yTop === null || yBot === null) continue;

        const x1 = toX(this._chart, this._series, b.start_time, widthCss);
        if (x1 === null) continue;

        let x2Px = scope.bitmapSize.width;
        if (b.state === "SWEPT" && b.end_time !== null && b.end_time !== undefined) {
          const x2 = toX(this._chart, this._series, b.end_time, widthCss);
          if (x2 === null) continue;
          x2Px = x2 * hpr;
        }
        const x1Px = x1 * hpr;
        if (x2Px <= x1Px) x2Px = x1Px + 3 * hpr;

        const topPx = Math.min(yTop, yBot) * vpr;
        const rawH = Math.abs(yBot - yTop) * vpr;
        const bandH = Math.max(Math.min(rawH, 5 * vpr), 2.5 * vpr);
        const centerY = topPx + rawH * 0.5 - bandH * 0.5;

        ctx.fillStyle = b.tier === "HIGH"
          ? "rgba(239, 35, 35, 0.72)"
          : "rgba(164, 72, 176, 0.52)";
        ctx.fillRect(x1Px, centerY, x2Px - x1Px, bandH);
      }
      ctx.restore();
    });
  }
}

class DivergenceRayPrimitive {
  constructor() {
    this._chart = null;
    this._series = null;
    this._requestUpdate = null;
    this._signals = [];
    this._visible = true;
    this._paneView = {
      zOrder: () => "top",
      renderer: () => ({ draw: (target) => this._draw(target) }),
    };
  }
  attached(param) {
    this._chart = param.chart;
    this._series = param.series;
    this._requestUpdate = param.requestUpdate;
  }
  detached() { this._chart = null; this._series = null; this._requestUpdate = null; }
  setData(signals, visible) {
    this._signals = Array.isArray(signals) ? signals : [];
    this._visible = Boolean(visible);
    if (this._requestUpdate) this._requestUpdate();
  }
  updateAllViews() {}
  paneViews() { return this._visible ? [this._paneView] : []; }

  _draw(target) {
    if (!this._visible || !this._chart || !this._series || this._signals.length === 0) return;
    target.useBitmapCoordinateSpace((scope) => {
      const ctx = scope.context;
      const hpr = scope.horizontalPixelRatio;
      const vpr = scope.verticalPixelRatio;
      const widthCss = scope.mediaSize.width;

      ctx.save();
      const recentSigs = this._signals.slice(-6);
      for (const s of recentSigs) {
        const x1 = toX(this._chart, this._series, s.pivot1_time, widthCss);
        const x2 = toX(this._chart, this._series, s.pivot2_time, widthCss);
        const y1 = this._series.priceToCoordinate(s.price1);
        const y2 = this._series.priceToCoordinate(s.price2);
        if (x1 === null || x2 === null || y1 === null || y2 === null) continue;

        const isBull = s.kind.includes("BULL");
        const isHidden = s.kind.includes("HIDDEN");
        const color = isBull ? "#38bdf8" : "#fb7185";

        ctx.strokeStyle = color;
        ctx.lineWidth = 2 * hpr;
        ctx.setLineDash(isHidden ? [4 * hpr, 3 * hpr] : []);
        ctx.beginPath();
        ctx.moveTo(x1 * hpr, y1 * vpr);
        ctx.lineTo(x2 * hpr, y2 * vpr);
        ctx.stroke();

        ctx.setLineDash([]);
        ctx.fillStyle = color;
        ctx.beginPath();
        ctx.arc(x2 * hpr, y2 * vpr, 3.2 * hpr, 0, Math.PI * 2);
        ctx.fill();

        const label = `${isHidden ? "H-" : ""}${s.metric}`;
        ctx.font = `700 ${Math.round(9.5 * vpr)}px sans-serif`;
        const tw = ctx.measureText(label).width + 6 * hpr;
        const bx = x2 * hpr + 5 * hpr;
        const by = (isBull ? y2 + 6 : y2 - 16) * vpr;
        ctx.fillStyle = "rgba(15, 19, 26, 0.82)";
        ctx.fillRect(bx, by, tw, 13 * vpr);
        ctx.fillStyle = color;
        ctx.fillText(label, bx + 3 * hpr, by + 10 * vpr);
      }
      ctx.restore();
    });
  }
}

class NeonChannelPrimitive {
  constructor() {
    this._chart = null;
    this._series = null;
    this._requestUpdate = null;
    this._points = [];
    this._visible = false;
    this._paneView = {
      zOrder: () => "bottom",
      renderer: () => ({ draw: (target) => this._draw(target) }),
    };
  }
  attached(p) { this._chart = p.chart; this._series = p.series; this._requestUpdate = p.requestUpdate; }
  detached() { this._chart = null; this._series = null; this._requestUpdate = null; }
  setData(points, visible) {
    this._points = Array.isArray(points) ? points : [];
    this._visible = Boolean(visible);
    if (this._requestUpdate) this._requestUpdate();
  }
  updateAllViews() {}
  paneViews() { return this._visible ? [this._paneView] : []; }
  _draw(target) {
    if (!this._visible || !this._chart || !this._series || this._points.length < 2) return;
    target.useBitmapCoordinateSpace((scope) => {
      const ctx = scope.context;
      const hpr = scope.horizontalPixelRatio;
      const vpr = scope.verticalPixelRatio;
      const wCss = scope.mediaSize.width;
      const coords = [];
      for (const pt of this._points) {
        const x = toX(this._chart, this._series, pt.time, wCss);
        if (x === null) continue;
        const ym = this._series.priceToCoordinate(pt.mid);
        const yui = this._series.priceToCoordinate(pt.upper_inner);
        const yuo = this._series.priceToCoordinate(pt.upper_outer);
        const yli = this._series.priceToCoordinate(pt.lower_inner);
        const ylo = this._series.priceToCoordinate(pt.lower_outer);
        if (ym === null || yui === null || yuo === null || yli === null || ylo === null) continue;
        coords.push({ x: x * hpr, ym: ym * vpr, yui: yui * vpr, yuo: yuo * vpr, yli: yli * vpr, ylo: ylo * vpr });
      }
      if (coords.length < 2) return;

      const fillBand = (k1, k2, color) => {
        ctx.beginPath();
        ctx.moveTo(coords[0].x, coords[0][k1]);
        for (let i = 1; i < coords.length; i++) ctx.lineTo(coords[i].x, coords[i][k1]);
        for (let i = coords.length - 1; i >= 0; i--) ctx.lineTo(coords[i].x, coords[i][k2]);
        ctx.closePath();
        ctx.fillStyle = color;
        ctx.fill();
      };
      const strokeLine = (k, color, width, dash = []) => {
        ctx.beginPath();
        ctx.setLineDash(dash);
        ctx.strokeStyle = color;
        ctx.lineWidth = width * hpr;
        ctx.moveTo(coords[0].x, coords[0][k]);
        for (let i = 1; i < coords.length; i++) ctx.lineTo(coords[i].x, coords[i][k]);
        ctx.stroke();
      };

      ctx.save();
      fillBand("yui", "yuo", "rgba(139, 92, 246, 0.16)");
      fillBand("yli", "ylo", "rgba(20, 184, 166, 0.16)");
      strokeLine("ym", "rgba(100, 116, 139, 0.7)", 1.0, [4 * hpr, 4 * hpr]);
      strokeLine("yui", "rgba(139, 92, 246, 0.85)", 1.3);
      strokeLine("yuo", "rgba(139, 92, 246, 0.45)", 1.0);
      strokeLine("yli", "rgba(13, 148, 136, 0.85)", 1.3);
      strokeLine("ylo", "rgba(13, 148, 136, 0.45)", 1.0);
      ctx.restore();
    });
  }
}

class PeakDumpPrimitive {
  constructor() {
    this._chart = null;
    this._series = null;
    this._requestUpdate = null;
    this._data = null;
    this._visible = false;
    this._paneView = {
      zOrder: () => "top",
      renderer: () => ({ draw: (target) => this._draw(target) }),
    };
  }
  attached(p) { this._chart = p.chart; this._series = p.series; this._requestUpdate = p.requestUpdate; }
  detached() { this._chart = null; this._series = null; this._requestUpdate = null; }
  setData(data, visible) {
    this._data = data || null;
    this._visible = Boolean(visible);
    if (this._requestUpdate) this._requestUpdate();
  }
  updateAllViews() {}
  paneViews() { return this._visible ? [this._paneView] : []; }
  _draw(target) {
    if (!this._visible || !this._chart || !this._series || !this._data) return;
    target.useBitmapCoordinateSpace((scope) => {
      const ctx = scope.context;
      const hpr = scope.horizontalPixelRatio;
      const vpr = scope.verticalPixelRatio;
      const wCss = scope.mediaSize.width;
      const hPx = scope.bitmapSize.height;
      const wPx = scope.bitmapSize.width;
      ctx.save();

      for (const ev of this._data.events || []) {
        const x = toX(this._chart, this._series, ev.time, wCss);
        const y = this._series.priceToCoordinate(ev.price);
        if (x === null || y === null) continue;
        const xPx = x * hpr;
        const yPx = y * vpr;
        const isDump = ev.side === "DUMP";

        ctx.fillStyle = isDump ? "rgba(59, 130, 246, 0.18)" : "rgba(239, 68, 68, 0.18)";
        ctx.fillRect(xPx - 1.5 * hpr, 0, 3 * hpr, hPx);

        const r = (ev.grade === "SNIPER" ? 6 : ev.grade === "GOLDEN" ? 5 : 4) * hpr;
        ctx.fillStyle = ev.grade === "SNIPER" ? "#f59e0b" : ev.grade === "GOLDEN" ? "#eab308" : (isDump ? "#22c55e" : "#ef4444");
        ctx.beginPath();
        ctx.moveTo(xPx, yPx - r);
        ctx.lineTo(xPx + r, yPx);
        ctx.lineTo(xPx, yPx + r);
        ctx.lineTo(xPx - r, yPx);
        ctx.closePath();
        ctx.fill();
        if (ev.grade === "SNIPER") {
          ctx.strokeStyle = "#111827";
          ctx.lineWidth = 1.5 * hpr;
          ctx.stroke();
        }
      }

      // De-overlapped right-edge badges: Порог ★ / Зона перегрева / Зона интереса
      const labels = [
        { p: this._data.threshold_star_high, txt: "Порог ★", bg: "#1f2937", fg: "#fbbf24" },
        { p: this._data.overheat_zone, txt: "Зона перегрева", bg: "#7f1d1d", fg: "#fecaca" },
        { p: this._data.interest_zone, txt: "Зона интереса", bg: "#134e4a", fg: "#99f6e4" },
      ];
      ctx.font = `600 ${Math.round(10 * vpr)}px sans-serif`;
      const badgeH = 16 * vpr;
      const minGap = 20 * vpr;
      const placedY = [];
      for (const item of labels) {
        const y = this._series.priceToCoordinate(item.p);
        if (y === null) continue;
        let yPx = Math.max(badgeH, Math.min(hPx - badgeH, y * vpr));
        for (const prevY of placedY) {
          if (Math.abs(yPx - prevY) < minGap) {
            yPx = prevY + minGap;
          }
        }
        placedY.push(yPx);
        const tw = ctx.measureText(item.txt).width + 10 * hpr;
        ctx.fillStyle = item.bg;
        ctx.fillRect(wPx - tw - 8 * hpr, yPx - badgeH * 0.5, tw, badgeH);
        ctx.fillStyle = item.fg;
        ctx.fillText(item.txt, wPx - tw - 3 * hpr, yPx + 3.5 * vpr);
      }
      ctx.restore();
    });
  }
}

class ReversalOverlayPrimitive {
  constructor() {
    this._chart = null;
    this._series = null;
    this._requestUpdate = null;
    this._points = [];
    this._visible = false;
    this._paneView = {
      zOrder: () => "normal",
      renderer: () => ({ draw: (target) => this._draw(target) }),
    };
  }
  attached(p) { this._chart = p.chart; this._series = p.series; this._requestUpdate = p.requestUpdate; }
  detached() { this._chart = null; this._series = null; this._requestUpdate = null; }
  setData(points, visible) {
    this._points = Array.isArray(points) ? points : [];
    this._visible = Boolean(visible);
    if (this._requestUpdate) this._requestUpdate();
  }
  updateAllViews() {}
  paneViews() { return this._visible ? [this._paneView] : []; }
  _draw(target) {
    if (!this._visible || !this._chart || !this._series || this._points.length < 2) return;
    target.useBitmapCoordinateSpace((scope) => {
      const ctx = scope.context;
      const hpr = scope.horizontalPixelRatio;
      const vpr = scope.verticalPixelRatio;
      const wCss = scope.mediaSize.width;
      ctx.save();

      ctx.beginPath();
      ctx.strokeStyle = "#0d9488";
      ctx.lineWidth = 1.6 * hpr;
      let started = false;
      for (const pt of this._points) {
        const x = toX(this._chart, this._series, pt.time, wCss);
        const y = this._series.priceToCoordinate(pt.macro_floor);
        if (x === null || y === null) continue;
        if (!started) { ctx.moveTo(x * hpr, y * vpr); started = true; }
        else ctx.lineTo(x * hpr, y * vpr);
      }
      ctx.stroke();

      for (const pt of this._points) {
        if (!pt.touch && !pt.accumulation) continue;
        const x = toX(this._chart, this._series, pt.time, wCss);
        const y = this._series.priceToCoordinate(pt.macro_floor);
        if (x === null || y === null) continue;
        const xPx = x * hpr;
        const yPx = y * vpr;
        if (pt.accumulation) {
          ctx.fillStyle = "rgba(22, 163, 74, 0.85)";
          ctx.fillRect(xPx - 1.5 * hpr, yPx, 3 * hpr, 28 * vpr);
        }
        if (pt.touch) {
          ctx.fillStyle = "#dc2626";
          ctx.beginPath();
          ctx.arc(xPx, yPx - 4 * vpr, 3 * hpr, 0, Math.PI * 2);
          ctx.fill();
        }
      }
      ctx.restore();
    });
  }
}

class DisbalanceMarkerPrimitive {
  constructor() {
    this._chart = null;
    this._series = null;
    this._requestUpdate = null;
    this._markers = [];
    this._visible = true;
    this._paneView = {
      zOrder: () => "top",
      renderer: () => ({ draw: (target) => this._draw(target) }),
    };
  }
  attached(p) { this._chart = p.chart; this._series = p.series; this._requestUpdate = p.requestUpdate; }
  detached() { this._chart = null; this._series = null; this._requestUpdate = null; }
  setData(markers, visible) {
    this._markers = Array.isArray(markers) ? markers : [];
    this._visible = Boolean(visible);
    if (this._requestUpdate) this._requestUpdate();
  }
  updateAllViews() {}
  paneViews() { return this._visible ? [this._paneView] : []; }
  _draw(target) {
    if (!this._visible || !this._chart || !this._series || this._markers.length === 0) return;
    target.useBitmapCoordinateSpace((scope) => {
      const ctx = scope.context;
      const hpr = scope.horizontalPixelRatio;
      const vpr = scope.verticalPixelRatio;
      const wCss = scope.mediaSize.width;
      ctx.save();
      for (const m of this._markers) {
        const x = toX(this._chart, this._series, m.time, wCss);
        const y = this._series.priceToCoordinate(m.price);
        if (x === null || y === null) continue;
        const xPx = x * hpr;
        const isBull = m.signal > 0;
        const yPx = (y + (isBull ? 12 : -12)) * vpr;
        const r = 7 * hpr;
        ctx.beginPath();
        ctx.arc(xPx, yPx, r, 0, Math.PI * 2);
        ctx.fillStyle = isBull ? "#0f766e" : "#9f1239";
        ctx.fill();
        ctx.lineWidth = 1.5 * hpr;
        ctx.strokeStyle = "#f59e0b";
        ctx.stroke();

        ctx.fillStyle = "#ffffff";
        ctx.font = `700 ${Math.round(9 * vpr)}px sans-serif`;
        ctx.textAlign = "center";
        ctx.textBaseline = "middle";
        ctx.fillText(isBull ? "▲" : "▼", xPx, yPx + 0.5 * vpr);
      }
      ctx.restore();
    });
  }
}

window.PTPrimitives = {
  LiquidityDetectorPrimitive,
  HeatmapPrimitive,
  DivergenceRayPrimitive,
  NeonChannelPrimitive,
  PeakDumpPrimitive,
  ReversalOverlayPrimitive,
  DisbalanceMarkerPrimitive,
};
