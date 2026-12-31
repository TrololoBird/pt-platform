/* Lightweight Charts v5.4.0 ISeriesPrimitive overlays for Prizrak Trade UI */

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
  let lo = 0;
  let hi = data.length - 1;
  while (hi - lo > 1) {
    const mid = (lo + hi) >> 1;
    if (data[mid].time <= timeSec) lo = mid;
    else hi = mid;
  }
  const t0 = Number(data[lo].time);
  const t1 = Number(data[hi].time);
  const x0 = ts.timeToCoordinate(t0);
  const x1 = ts.timeToCoordinate(t1);
  if (x0 !== null && x1 !== null && Number.isFinite(x0) && Number.isFinite(x1) && t1 > t0) {
    return x0 + ((timeSec - t0) / (t1 - t0)) * (x1 - x0);
  }
  return x0 !== null && Number.isFinite(x0) ? x0 : null;
}

function estimateBarStepSec(series) {
  const data = series && series.data ? series.data() : [];
  if (!data || data.length < 2) return 3600;
  const dt = Number(data[data.length - 1].time) - Number(data[data.length - 2].time);
  return dt > 0 ? dt : 3600;
}

/**
 * Bidirectional anti-collision vertical layout.
 * Takes items with `rawY`, returns sorted items with non-overlapping `y` clamped to [minY, maxY].
 */
function spreadLabels(items, minGap, minY, maxY, reserved = []) {
  if (!items || items.length === 0) return [];
  const placed = [];
  const occupied = reserved.slice();
  for (const item of items) {
    const start = Math.max(minY, Math.min(maxY, item.rawY));
    const slots = [start, minY, maxY, ...occupied.flatMap(y => [y - minGap, y + minGap])];
    const y = slots.sort((a,b) => Math.abs(a-start) - Math.abs(b-start)).find(v =>
      v >= minY && v <= maxY && occupied.every(other => Math.abs(other-v) >= minGap - 0.01));
    if (y !== undefined) {
      occupied.push(y);
      placed.push({...item, y});
    }
  }
  // Assign occupied slots in screen order so collisions cannot invert price labels.
  const slots = placed.map(v => v.y).sort((a,b) => a-b);
  return placed.sort((a,b) => a.rawY-b.rawY).map((item,i) => ({...item,y:slots[i]}));
}

function drawRoundedPill(ctx, x, y, w, h, r) {
  const rad = Math.min(r, h * 0.5, w * 0.5);
  ctx.beginPath();
  ctx.moveTo(x + rad, y);
  ctx.lineTo(x + w - rad, y);
  ctx.quadraticCurveTo(x + w, y, x + w, y + rad);
  ctx.lineTo(x + w, y + h - rad);
  ctx.quadraticCurveTo(x + w, y + h, x + w - rad, y + h);
  ctx.lineTo(x + rad, y + h);
  ctx.quadraticCurveTo(x, y + h, x, y + h - rad);
  ctx.lineTo(x, y + rad);
  ctx.quadraticCurveTo(x, y, x + rad, y);
  ctx.closePath();
}

class LiquidityDetectorPrimitive {
  constructor() {
    this._chart = null;
    this._series = null;
    this._requestUpdate = null;
    this._zones = [];
    this._visible = true;
    this._htfZones = [];
    this._htfVisible = false;
    this._earlyPpVisible = false;
    this._range = null;
    this._tags = [];
    this._labelView = {
      zOrder: () => "top",
      renderer: () => ({ draw: target => this._drawLabels(target) }),
    };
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
  setData(zones, visible, htfZones = [], htfVisible = false, earlyPpVisible = false) {
    this._zones = Array.isArray(zones) ? zones : [];
    this._visible = Boolean(visible);
    this._htfZones = Array.isArray(htfZones) ? htfZones : [];
    this._htfVisible = Boolean(htfVisible);
    this._earlyPpVisible = Boolean(earlyPpVisible);
    if (this._requestUpdate) this._requestUpdate();
  }
  setRange(trace) {
    this._range = trace?.range_top > trace?.range_bottom && Number.isFinite(trace.range_start_ts) ? trace : null;
    this._requestUpdate?.();
  }
  updateAllViews() {}
  paneViews() { return (this._visible || this._htfVisible || this._earlyPpVisible) ? [this._paneView, this._labelView] : []; }

  _draw(target) {
    if ((!this._visible && !this._htfVisible && !this._earlyPpVisible) || !this._chart || !this._series) return;
    this._tags = [];
    target.useBitmapCoordinateSpace((scope) => {
      const ctx = scope.context;
      const hpr = scope.horizontalPixelRatio;
      const vpr = scope.verticalPixelRatio;
      const widthCss = scope.mediaSize.width;
      const rightPx = scope.bitmapSize.width;
      const hPx = scope.bitmapSize.height;

      ctx.save();
      const pendingTags = this._tags;
      if (this._visible && this._range) {
        const { range_start_ts, range_top, range_bottom } = this._range;
        const x = toX(this._chart, this._series, range_start_ts / 1000, widthCss);
        const top = this._series.priceToCoordinate(range_top);
        const bottom = this._series.priceToCoordinate(range_bottom);
        if (x !== null && x < widthCss && top !== null && bottom !== null) {
          const left = Math.max(0, x * hpr);
          ctx.lineWidth = hpr;
          ctx.setLineDash([4 * hpr, 3 * hpr]);
          ctx.strokeStyle = "#d69c35";
          ctx.strokeRect(left, top * vpr, rightPx - left, (bottom - top) * vpr);
          pendingTags.push({ x: left + 6 * hpr, rawY: top * vpr, tag: "Флэт", stroke: ctx.strokeStyle });
        }
      }

      // Draw causal HTF (1D) zones when enabled (subtle dashed indigo/amber outline, never stretches scale)
      if (this._htfVisible && this._htfZones.length > 0) {
        const activeHtf = this._htfZones.filter((z) => ["ACTIVE", "DOUBLE_TRAP", "TRAP"].includes(z.state));
        for (const z of activeHtf) {
          if (z.structure === "PP_EARLY" && !this._earlyPpVisible) continue;
          const yTop = this._series.priceToCoordinate(z.top);
          const yBot = this._series.priceToCoordinate(z.bottom);
          if (yTop === null || yBot === null) continue;
          const topPx = Math.min(yTop, yBot) * vpr;
          const botPx = Math.max(yTop, yBot) * vpr;
          if (botPx < 0 || topPx > hPx) continue;
          const xStart = toX(this._chart, this._series, z.confirmed_time + 1, widthCss);
          if (xStart === null) continue;
          const x1Px = Math.max(xStart * hpr, 0);
          const boxH = Math.max(botPx - topPx, 2 * vpr);
          const isBull = z.direction === "BULL";
          const fillH = isBull ? "rgba(99, 102, 241, 0.11)" : "rgba(245, 158, 11, 0.11)";
          const strokeH = isBull ? "rgba(129, 140, 248, 0.85)" : "rgba(251, 191, 36, 0.85)";
          ctx.fillStyle = fillH;
          ctx.fillRect(x1Px, topPx, Math.max(rightPx - x1Px, 4 * hpr), boxH);
          ctx.setLineDash([5 * hpr, 4 * hpr]);
          ctx.strokeStyle = strokeH;
          ctx.lineWidth = 1.1 * hpr;
          ctx.strokeRect(x1Px, topPx, Math.max(rightPx - x1Px, 4 * hpr), boxH);
          pendingTags.push({
            rawY: topPx + boxH * 0.5,
            x: Math.min(x1Px + 6 * hpr, rightPx - 78 * hpr),
            tag: `1D ${z.kind === "PP" ? "ПП" : "База"}`,
            stroke: strokeH,
          });
        }
      }

      for (const z of (this._visible || this._earlyPpVisible) ? this._zones : []) {
        const isEarlyPP = z.kind === "PP" && z.structure === "PP_EARLY";
        if (isEarlyPP ? !this._earlyPpVisible : !this._visible) continue;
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
        const isPP = z.kind === "PP";
        const isBull = z.direction === "BULL";

        let stroke = isBull ? "rgba(13, 148, 136, 0.90)" : "rgba(209, 59, 76, 0.90)";
        let fill = isBull ? "rgba(13, 148, 136, 0.26)" : "rgba(209, 59, 76, 0.26)";
        if (isMicro || isEarlyPP) {
          stroke = isEarlyPP ? "rgba(148, 163, 184, 0.72)" : "rgba(120, 136, 160, 0.85)";
          fill = isEarlyPP ? "rgba(148, 163, 184, 0.12)" : "rgba(120, 136, 160, 0.15)";
        }

        if (x2Px >= 0 && x1Px <= rightPx) {
          ctx.lineWidth = Math.max(1, 1.4 * hpr);
          if (z.state === "TRAP") ctx.setLineDash([4 * hpr, 3 * hpr]);
          else if (isPP) ctx.setLineDash([2 * hpr, 2 * hpr]);
          else ctx.setLineDash([]);
          ctx.strokeStyle = stroke;
          ctx.strokeRect(x1Px, topPx, Math.max(x2Px - x1Px, 3 * hpr), boxH);
        }

        if (["ACTIVE", "DOUBLE_TRAP", "TRAP"].includes(z.state)) {
          const confRaw = Number.isFinite(z.confirmed_time)
            ? toX(this._chart, this._series, z.confirmed_time, widthCss)
            : null;
          const confPx = confRaw !== null ? confRaw * hpr : x2Px;
          const bandStartPx = Math.max(confPx, 0);
          if (rightPx > bandStartPx) {
            ctx.fillStyle = fill;
            ctx.fillRect(bandStartPx, topPx, rightPx - bandStartPx, boxH);
          }

          if (Number.isFinite(z.val) && Number.isFinite(z.vah) && z.vah > z.val) {
            const vaTop = this._series.priceToCoordinate(z.vah);
            const vaBottom = this._series.priceToCoordinate(z.val);
            if (vaTop !== null && vaBottom !== null) {
              ctx.fillStyle = fill;
              ctx.fillRect(bandStartPx, vaTop * vpr, rightPx - bandStartPx, (vaBottom - vaTop) * vpr);
            }
          }
          const yPoc = this._series.priceToCoordinate(z.poc);
          if (yPoc !== null && !isPP && bandStartPx < rightPx) {
            ctx.setLineDash([]);
            ctx.lineWidth = 1.75 * hpr;
            ctx.strokeStyle = stroke;
            ctx.beginPath();
            ctx.moveTo(Math.max(x1Px, 0), yPoc * vpr);
            ctx.lineTo(rightPx, yPoc * vpr);
            ctx.stroke();
          }

          let tag = "";
          if (isPP) tag = z.structure === "PP_EARLY" ? "Ранний ПП (инфо)" : "ПП";
          else if (z.kind === "WICK_REJECTION") tag = "Фитиль";
          else if (z.state === "TRAP") tag = "Ловушка";
          else if (z.state === "DOUBLE_TRAP") tag = "Два прохода · отработан";
          else if (z.structure === "BASE_IN_BASE") tag = "БвБ";
          else if (z.structure === "BASE_ON_BASE") tag = "БнБ";
          else if (z.structure === "BASE_PLUS_BASE") tag = "Б+Б";

          if (!isPP && !isMicro) tag = (tag || "База") + " · POC " + this._series.priceFormatter().format(z.poc);
          if (tag && bandStartPx < rightPx && botPx >= 0 && topPx <= hPx) {
            pendingTags.push({
              rawY: !isPP && yPoc !== null ? yPoc * vpr : topPx + boxH * 0.5,
              x: Math.max(6 * hpr, Math.min(bandStartPx + 5 * hpr, rightPx - 145 * hpr)),
              tag,
              stroke,
            });
          }
        }
      }

      ctx.restore();
    });
  }

  _drawLabels(target) {
    target.useBitmapCoordinateSpace((scope) => {
      const ctx = scope.context;
      const hpr = scope.horizontalPixelRatio;
      const vpr = scope.verticalPixelRatio;
      const { width: rightPx, height: hPx } = scope.bitmapSize;
      ctx.save();
      const placed = spreadLabels(this._tags.slice(-10), 16 * vpr, 14 * vpr, hPx - 14 * vpr);
      const seenTags = new Set();
      ctx.setLineDash([]);
      ctx.font = `600 ${Math.round(9.5 * vpr)}px sans-serif`;
      for (const t of placed) {
        const key = `${t.tag}|${Math.round(t.y / (8 * vpr))}`;
        if (seenTags.has(key)) continue;
        seenTags.add(key);
        const tw = ctx.measureText(t.tag).width + 8 * hpr;
        t.x = Math.max(6 * hpr, Math.min(t.x, rightPx - Math.min(rightPx * .22, 156 * hpr) - tw - 5 * hpr));
        const bh = 14 * vpr;
        drawRoundedPill(ctx, t.x, t.y - bh * 0.5, tw, bh, 3 * vpr);
        ctx.fillStyle = "rgb(11, 18, 32)";
        ctx.fill();
        ctx.strokeStyle = t.stroke;
        ctx.lineWidth = 0.8 * hpr;
        ctx.stroke();
        ctx.fillStyle = "#e6edf7";
        ctx.fillText(t.tag, t.x + 4 * hpr, t.y + 3 * vpr);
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
  attached(param) { this._chart = param.chart; this._series = param.series; this._requestUpdate = param.requestUpdate; }
  detached() { this._chart = null; this._series = null; this._requestUpdate = null; }
  setData(bands, visible, refPrice = 0) {
    const raw = Array.isArray(bands) ? bands : [];
    const sweptBands = raw.filter((b) => b && b.state === "SWEPT").slice(-8);
    this._bands = [
      ...selectActiveHeatmapPools(raw, refPrice, 12),
      ...sweptBands,
    ];
    this._visible = Boolean(visible);
    this._requestUpdate?.();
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
      const visibleBands = this._bands;

      const bars = this._series.data ? this._series.data() : [];
      const refPrice = bars && bars.length > 0 ? Number(bars[bars.length - 1].close || 0) : 0;

      for (const b of visibleBands) {
        const yTop = this._series.priceToCoordinate(b.price_high);
        const yBot = this._series.priceToCoordinate(b.price_low);
        if (yTop === null || yBot === null) continue;

        const x1 = toX(this._chart, this._series, b.start_time, widthCss);
        if (x1 === null) continue;

        let x2Px = scope.bitmapSize.width;
        if (b.state === "SWEPT") {
          if (!Number.isFinite(b.end_time)) continue;
          const x2 = toX(this._chart, this._series, b.end_time, widthCss);
          if (x2 === null) continue;
          x2Px = x2 * hpr;
        }
        const x1Px = x1 * hpr;
        if (x2Px <= x1Px) continue;

        const topPx = Math.min(yTop, yBot) * vpr;
        const rawH = Math.abs(yBot - yTop) * vpr;
        const bandH = Math.max(Math.min(rawH, 4.5 * vpr), 2.2 * vpr);
        const centerY = topPx + rawH * 0.5 - bandH * 0.5;

        // Dim distant heatmap pools (>5% from last close) and swept pools to keep chart clean
        const distPct = refPrice > 0 ? Math.abs(b.price - refPrice) / refPrice : 0;
        const isFar = distPct > 0.05;
        const isSwept = b.state === "SWEPT";
        const alpha = isSwept ? 0.14 : (isFar ? (b.tier === "HIGH" ? 0.22 : 0.14) : (b.tier === "HIGH" ? 0.48 : 0.3));
        ctx.fillStyle = b.side === "LONG_LIQ"
          ? `rgba(239, 68, 68, ${alpha})`
          : `rgba(16, 185, 129, ${alpha})`;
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
  attached(param) { this._chart = param.chart; this._series = param.series; this._requestUpdate = param.requestUpdate; }
  detached() { this._chart = null; this._series = null; this._requestUpdate = null; }
  setData(signals, visible, channelVisible = false) {
    this._channelVisible = channelVisible;
    this._signals = Array.isArray(signals) ? signals : [];
    this._visible = Boolean(visible);
    this._requestUpdate?.();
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
      const hPx = scope.bitmapSize.height;

      ctx.save();
      const recentSigs = this._signals.slice(-6);
      const labelItems = [], markers = [];

      for (const s of recentSigs) {
        const x1 = this._chart.timeScale().timeToCoordinate(s.pivot1_time);
        const x2 = this._chart.timeScale().timeToCoordinate(s.pivot2_time);
        const y1 = this._series.priceToCoordinate(s.price1);
        const y2 = this._series.priceToCoordinate(s.price2);
        if (x1 === null || x2 === null || y1 === null || y2 === null) continue;

        const isBull = s.kind.includes("BULL");
        const isHidden = s.kind.includes("HIDDEN");
        const color = isBull ? "#38bdf8" : "#fb7185";

        ctx.strokeStyle = color;
        ctx.lineWidth = 1.8 * hpr;
        ctx.setLineDash(isHidden ? [4 * hpr, 3 * hpr] : []);
        ctx.beginPath();
        ctx.moveTo(x1 * hpr, y1 * vpr);
        ctx.lineTo(x2 * hpr, y2 * vpr);
        ctx.stroke();

        ctx.setLineDash([]);
        ctx.fillStyle = color;
        ctx.beginPath();
        markers.push({anchorX:x2*hpr, anchorY:y2*vpr});
        ctx.arc(x2 * hpr, y2 * vpr, 3 * hpr, 0, Math.PI * 2);
        ctx.fill();

        if (x2 < 0 || x2 > widthCss || y2 < 0 || y2 * vpr > hPx) continue;
        if (x2 - Math.max(0, x1) < 8 || (this._channelVisible && (x1 < 0 || y1 < 0 || y1 * vpr > hPx))) continue;
        labelItems.push({
          anchorX: x2 * hpr, anchorY: y2 * vpr,
          rawY: (isBull ? y2 + 12 : y2 - 12) * vpr,
          x: x2 * hpr + 5 * hpr,
          label: `${isHidden ? "H-" : ""}${s.metric}`,
          color,
        });
      }

      // Only nearby slots belong to this pivot. Hide a crowded label instead of
      // moving it to another candle or spreading it across the price scale.
      const placed = [];
      ctx.font = `700 ${Math.round(9.5 * vpr)}px sans-serif`;
      for (const it of labelItems) {
        const tw = ctx.measureText(it.label).width + 8 * hpr;
        const bh = 14 * vpr;
        const gap = 8 * hpr;
        const xs = [it.anchorX + gap, it.anchorX - tw - gap];
        const dy = it.rawY - it.anchorY;
        const ys = [dy, -dy, 2 * dy, -2 * dy].map(d => it.anchorY + d);
        const slots = ys.flatMap(y => xs.map(x => ({x, y})));
        const slot = slots.find(({x, y}) =>
          x >= 6 * hpr && x + tw <= widthCss * hpr - 3 * hpr &&
          y >= bh / 2 && y <= hPx - bh / 2 &&
          placed.every(p => Math.abs(p.y - y) >= bh || x >= p.right || x + tw <= p.x) &&
          markers.every(p => Math.abs(p.anchorY - y) >= bh / 2 + 6 * vpr ||
            p.anchorX <= x - gap || p.anchorX >= x + tw + gap));
        if (!slot) continue;
        Object.assign(it, slot);
        placed.push({...slot, right: it.x + tw});
        drawRoundedPill(ctx, it.x, it.y - bh * 0.5, tw, bh, 3 * vpr);
        ctx.fillStyle = "rgba(11, 18, 32, 0.88)";
        ctx.fill();
        ctx.fillStyle = it.color;
        ctx.fillText(it.label, it.x + 4 * hpr, it.y + 3 * vpr);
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
    this._requestUpdate?.();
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
      strokeLine("ym", "rgba(128, 144, 168, 0.65)", 1.0, [4 * hpr, 4 * hpr]);
      strokeLine("yui", "rgba(139, 92, 246, 0.85)", 1.3);
      strokeLine("yuo", "rgba(139, 92, 246, 0.45)", 1.0);
      strokeLine("yli", "rgba(20, 184, 166, 0.85)", 1.3);
      strokeLine("ylo", "rgba(20, 184, 166, 0.45)", 1.0);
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
    this._data = visible ? data : null;
    this._sortedEvents = (data && Array.isArray(data.events))
      ? data.events.slice().sort((a, b) => a.time - b.time)
      : [];
    this._visible = Boolean(visible);
    this._requestUpdate?.();
  }
  setReservedPrices(prices) {
    this._reservedPrices = Array.isArray(prices) ? prices.filter((p) => Number.isFinite(p) && p > 0) : [];
    if (this._requestUpdate) this._requestUpdate();
  }
  updateAllViews() {}
  paneViews() { return this._visible ? [this._paneView] : []; }

  _draw(target) {
    if (!this._visible || !this._chart || !this._series) return;
    target.useBitmapCoordinateSpace((scope) => {
      const ctx = scope.context;
      const hpr = scope.horizontalPixelRatio;
      const vpr = scope.verticalPixelRatio;
      const wCss = scope.mediaSize.width;
      const hPx = scope.bitmapSize.height;
      const wPx = scope.bitmapSize.width;
      ctx.save();

      // 1. Merge adjacent events of the same episode (same side within <= 3 bars) into a single soft block
      const stepSec = estimateBarStepSec(this._series);
      const maxGapSec = stepSec * 3;
      const events = this._sortedEvents || [];
      const episodes = [];
      for (const ev of events) {
        const x = toX(this._chart, this._series, ev.time, wCss);
        if (x === null) continue;
        const prev = episodes[episodes.length - 1];
        if (prev && prev.side === ev.side && (ev.time - prev.endTime) <= maxGapSec) {
          prev.endTime = ev.time;
          prev.x2 = x;
          prev.count += 1;
        } else {
          episodes.push({ side: ev.side, startTime: ev.time, endTime: ev.time, x1: x, x2: x, count: 1 });
        }
      }

      for (const ep of episodes) {
        const isDump = ep.side === "DUMP";
        const pad = 4 * hpr;
        const leftPx = Math.min(ep.x1, ep.x2) * hpr - pad;
        const widthPx = Math.max(Math.abs(ep.x2 - ep.x1) * hpr + pad * 2, 7 * hpr);
        ctx.fillStyle = isDump ? "rgba(13, 148, 136, 0.13)" : "rgba(209, 59, 76, 0.13)";
        ctx.fillRect(leftPx, 0, widthPx, hPx);
      }

      // 2. Draw crisp diamond markers for each event
      for (const ev of events) {
        const x = toX(this._chart, this._series, ev.time, wCss);
        const y = this._series.priceToCoordinate(ev.price);
        if (x === null || y === null) continue;
        const xPx = x * hpr;
        const yPx = y * vpr;
        const isDump = ev.side === "DUMP";

        const r = (ev.grade === "SNIPER" ? 6 : ev.grade === "GOLDEN" ? 5 : 4) * hpr;
        ctx.fillStyle = ev.grade === "SNIPER" ? "#f59e0b" : ev.grade === "GOLDEN" ? "#eab308" : (isDump ? "#2dd4bf" : "#fb7185");
        ctx.beginPath();
        ctx.moveTo(xPx, yPx - r);
        ctx.lineTo(xPx + r, yPx);
        ctx.lineTo(xPx, yPx + r);
        ctx.lineTo(xPx - r, yPx);
        ctx.closePath();
        ctx.fill();
        if (ev.grade === "SNIPER") {
          ctx.strokeStyle = "#0b1220";
          ctx.lineWidth = 1.5 * hpr;
          ctx.stroke();
        }
      }

      const rawLabels = [
        { p: this._data?.threshold_star_high, txt: "Порог ★", bg: "#3b2f0b", border: "#f59e0b", fg: "#fbbf24" },
        { p: this._data?.overheat_zone, txt: "Зона перегрева", bg: "#4c1421", border: "#d13b4c", fg: "#fecdd3" },
        { p: this._data?.interest_zone, txt: "Зона интереса", bg: "#0d3835", border: "#14b8a6", fg: "#99f6e4" },
      ];
      const candidates = [];
      const reservedYs = [];
      for (const rp of (this._reservedPrices || [])) {
        const ry = this._series.priceToCoordinate(rp);
        if (ry !== null) reservedYs.push(ry * vpr);
      }
      for (const item of rawLabels) {
        if (!item.p || !Number.isFinite(item.p)) continue;
        const y = this._series.priceToCoordinate(item.p);
        if (y === null) continue;
        const rawY = y * vpr;
        candidates.push({ ...item, rawY });
      }

      const badgeH = 16 * vpr;
      const placed = spreadLabels(candidates, 21 * vpr, 13 * vpr, hPx - 13 * vpr, reservedYs);
      ctx.font = `600 ${Math.round(9.5 * vpr)}px sans-serif`;

      for (const item of placed) {
        const tw = ctx.measureText(item.txt).width + 12 * hpr;
        // The scale stacks nearby order labels independently from canvas prices.
        const inset = reservedYs.length > 1 ? 108 : 8;
        const bx = Math.max(3 * hpr, wPx - tw - inset * hpr);
        const by = item.y - badgeH * 0.5;

        drawRoundedPill(ctx, bx, by, tw, badgeH, 4 * vpr);
        ctx.fillStyle = item.bg;
        ctx.fill();
        ctx.strokeStyle = item.border;
        ctx.lineWidth = 1 * hpr;
        ctx.stroke();
        ctx.fillStyle = item.fg;
        ctx.fillText(item.txt, bx + 6 * hpr, item.y + 3.2 * vpr);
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
      zOrder: () => "bottom",
      renderer: () => ({ draw: (target) => this._draw(target) }),
    };
  }
  attached(p) { this._chart = p.chart; this._series = p.series; this._requestUpdate = p.requestUpdate; }
  detached() { this._chart = null; this._series = null; this._requestUpdate = null; }
  setData(points, visible) {
    this._points = Array.isArray(points) ? points : [];
    this._visible = Boolean(visible);
    this._requestUpdate?.();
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
      ctx.strokeStyle = "#14b8a6";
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
          ctx.fillStyle = "rgba(16, 185, 129, 0.85)";
          ctx.fillRect(xPx - 1.5 * hpr, yPx, 3 * hpr, 24 * vpr);
        }
        if (pt.touch) {
          ctx.fillStyle = "#f43f5e";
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
    this._requestUpdate?.();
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
        const r = 6.5 * hpr;
        ctx.beginPath();
        ctx.arc(xPx, yPx, r, 0, Math.PI * 2);
        ctx.fillStyle = isBull ? "#0d8374" : "#d13b4c";
        ctx.fill();
        ctx.lineWidth = 1.4 * hpr;
        ctx.strokeStyle = "#f59e0b";
        ctx.stroke();

        ctx.fillStyle = "#ffffff";
        ctx.font = `700 ${Math.round(8.5 * vpr)}px sans-serif`;
        ctx.textAlign = "center";
        ctx.textBaseline = "middle";
        ctx.fillText(isBull ? "▲" : "▼", xPx, yPx + 0.5 * vpr);
      }
      ctx.restore();
    });
  }
}

class VisibleVolumeProfile {
  constructor() {
    this.bars = [];
    this.view = { zOrder: () => "bottom", renderer: () => ({ draw: target => this.draw(target) }) };
  }
  attached({ chart, series, requestUpdate }) {
    this.chart = chart;
    this.series = series;
    this.update = requestUpdate;
  }
  detached() { this.chart = this.series = this.update = null; }
  paneViews() { return this.bars.length ? [this.view] : []; }
  setData(bars) {
    this.bars = bars;
    this.range = null;
    this.update?.();
  }
  compute(from, to) {
    const bars = this.bars.filter(b => b.time >= from && b.time <= to && b.quote_volume > 0);
    if (!bars.length) return null;
    const low = Math.min(...bars.map(b => b.low));
    const step = (Math.max(...bars.map(b => b.high)) - low) / 48;
    if (!(step > 0)) return null;
    const buy = new Float64Array(48), sell = new Float64Array(48);
    // Approximate traded density uniformly across each high-low interval.
    for (const bar of bars) {
      const a = (bar.low - low) / step, b = (bar.high - low) / step;
      const taker = Math.max(0, Math.min(bar.quote_volume, bar.taker_buy_quote_volume));
      for (let i = Math.min(47, Math.floor(a)); i <= Math.min(47, Math.floor(b)); i++) {
        const share = b === a ? 1 : (Math.min(i + 1, b) - Math.max(i, a)) / (b - a);
        buy[i] += share * taker;
        sell[i] += share * (bar.quote_volume - taker);
      }
    }
    const volume = buy.map((v, i) => v + sell[i]);
    const max = Math.max(...volume);
    return max > 0 ? { low, step, buy, sell, max, poc: volume.indexOf(max) } : null;
  }
  draw(target) {
    const range = this.chart?.timeScale().getVisibleRange();
    if (!range) return;
    if (this.range?.from !== range.from || this.range?.to !== range.to) {
      this.profile = this.compute(range.from, range.to);
      this.range = range;
    }
    if (!this.profile) return;
    const { low, step, buy, sell, max, poc } = this.profile;
    target.useMediaCoordinateSpace(({ context: ctx, mediaSize: { width } }) => {
      const unit = Math.min(156, width * 0.22) / max;
      ctx.save();
      for (let i = 0; i < buy.length; i++) {
        const y = this.series.priceToCoordinate(low + step * (i + 1));
        const bottom = this.series.priceToCoordinate(low + step * i);
        if (y === null || bottom === null) continue;
        const h = Math.max(1, bottom - y - 1);
        ctx.fillStyle = "rgba(20,184,166,.36)";
        ctx.fillRect(width - buy[i] * unit, y, buy[i] * unit, h);
        ctx.fillStyle = "rgba(244,63,94,.32)";
        ctx.fillRect(width - (buy[i] + sell[i]) * unit, y, sell[i] * unit, h);
        if (i === poc) {
          ctx.fillStyle = "#d69c35";
          ctx.fillRect(width - max * unit, (y + bottom) / 2, max * unit, 1);
          ctx.fillText("VRVP", Math.max(4, width - Math.max(max * unit + 36, 196)), (y + bottom) / 2 - 3);
        }
      }
      ctx.restore();
    });
  }
}

function zoneDistancePct({ marketMode, formingBar, lastPrice, lastBars }, level) {
  const ref = (marketMode === "spot" ? formingBar?.close : lastPrice) || lastBars.at(-1)?.close;
  return ref > 0 ? ((level - ref) / ref) * 100 : null;
}

function mapText(trace, translate, price) {
  const htf = trace.metrics?.higher_timeframes;
  if (!htf?.map) return "Карта СТФ · нет данных";
  const level = (item, side) => item
    ? side + " " + item.tf + " " + translate(item.structure) + " " + price(item.price) + " (" + item.distance_pct.toFixed(2) + "%)"
    : htf.missing?.length ? side + " неполные данные" : side === "↑" ? "пустота / нет СТФ-уровней выше" : "нет СТФ-уровней ниже";
  const peak = !trace.active_plan && trace.verdict_label?.includes("ждать проторговку") && trace.metrics.peak_level
    ? "Peak & Dump " + price(trace.metrics.peak_level) + " · " : "";
  return peak + "Карта СТФ · " + level(htf.map.above, "↑") + " · " + level(htf.map.below, "↓");
}

function selectActiveHeatmapPools(bands, refPrice = 0, limit = 12) {
  const activeBands = (Array.isArray(bands) ? bands : []).filter((b) => b && b.state === "ACTIVE");
  if (Number.isFinite(refPrice) && refPrice > 0) {
    activeBands.sort(
      (a, b) =>
        Math.abs((a.price ?? 0) - refPrice) - Math.abs((b.price ?? 0) - refPrice) ||
        (b.intensity ?? 0) - (a.intensity ?? 0)
    );
  } else {
    activeBands.sort((a, b) => (b.intensity ?? 0) - (a.intensity ?? 0));
  }
  return activeBands.slice(0, limit);
}

function originalPlanZone(plan) {
  const {zone_bottom:bottom, zone_top:top, zone_poc:poc} = plan?.meta || {};
  if (plan?.meta?.setup_type === "SETUP2_RANGE" && Number.isFinite(bottom) &&
      Number.isFinite(top) && bottom > 0 && top >= bottom) return {bottom, top, poc:null};
  if (![bottom, top, poc].every(Number.isFinite) || bottom <= 0 || top < bottom) return null;
  return {bottom, top, poc};
}

// Keep trade levels detached from other indicators' scale. Distant levels wait for expand.
function planAutoscale(info, plan, expand = false, extras = [], options = {}) {
  if (!info?.priceRange) return info;
  let {minValue, maxValue} = info.priceRange;
  const baseMin = minValue, baseMax = maxValue;
  const baseSpan = Math.max(baseMax - baseMin, Math.abs(baseMax) * 1e-8);
  const nearBase = price => Number.isFinite(price) && price > 0 &&
    Math.max(baseMax, price) - Math.min(baseMin, price) <= 1.8 * baseSpan;
  const include = (price) => {
    if (Number.isFinite(price) && price > 0) {
      minValue = Math.min(minValue, price);
      maxValue = Math.max(maxValue, price);
    }
  };
  const planInRange = options?.planInRange !== false;
  if (plan) {
    const source = originalPlanZone(plan);
    if (source && (planInRange || expand || options.historical)) {
      include(source.bottom);
      include(source.top);
    }
    if (expand) {
      include(plan.entry_price);
      include(plan.sl_price);
      include(plan.tp_price);
    } else if (planInRange) {
      if (nearBase(plan.entry_price)) include(plan.entry_price);
      if (nearBase(plan.sl_price)) include(plan.sl_price);
    }
  }
  const min = minValue, max = maxValue;
  const span = Math.max(max - min, Math.abs(max) * 1e-8);
  const near = price => Number.isFinite(price) && price > 0 &&
    Math.max(max, price) - Math.min(min, price) <= 1.8 * span;
  for (const price of extras) {
    if (near(price)) include(price);
  }
  if (plan && !expand && planInRange) {
    for (const price of [plan.tp_price, plan.meta?.tp1_price]) {
      if (near(price)) include(price);
    }
  }
  return {...info, priceRange:{minValue,maxValue}};
}

function planEvents(plan, bars, stepSec) {
  if (!plan || !bars.length) return [];
  const eventBar = ms => {
    if (!Number.isFinite(ms) || ms <= 0) return null;
    const sec = Math.floor(ms / 1000);
    // Never snap an unknown historical event to a different candle.
    let low = 0, high = bars.length;
    while (low < high) {
      const mid = (low + high) >> 1;
      if (bars[mid].time <= sec) low = mid + 1;
      else high = mid;
    }
    const bar = bars[low-1];
    if (!bar) return null;
    const end = Number.isFinite(bar.close_ts_ms) ? bar.close_ts_ms : (bar.time + stepSec) * 1000 - 1;
    return ms <= end ? bar : null;
  };
  const markers = [];
  const add = (ms, price, label, color) => {
    const bar = eventBar(ms);
    if (bar && Number.isFinite(price) && price > 0) markers.push({time:bar.time,price,label,color});
  };
  add(plan.filled_bar_ts ?? plan.filled_at_ms, plan.entry_price, "IN", "#38bdf8");
  add(plan.tp1_hit_at_ms, plan.meta?.tp1_price, "TP1", "#14b8a6");
  if (["HIT_SL","HIT_TP"].includes(plan.outcome_status)) {
    const sl = plan.outcome_status === "HIT_SL";
    const r = Number.isFinite(plan.outcome_r) ? (plan.outcome_r>=0 ? " +" : " ") + plan.outcome_r.toFixed(1) + "R" : "";
    add(plan.resolved_at_ms, plan.resolved_price, (sl ? "SL ✗" : "TP ✓") + r, sl ? "#ef4444" : "#14b8a6");
  }
  return markers;
}

function offscreenTarget(plan, y, height, format = String) {
  if (!plan || !Number.isFinite(plan.tp_price) || !Number.isFinite(y) || !(height>0)
      || !(plan.entry_price>0) || (y>=0 && y<=height)) return null;
  const side = y<0 ? "top" : "bottom";
  const distance = 100*(plan.tp_price-plan.entry_price)/plan.entry_price;
  const pct = (distance>=0?"+":"") + distance.toFixed(2) + "%";
  return {side,label:"TP " + (side==="top"?"↗":"↘") + " " + format(plan.tp_price) + " (" + pct + ")"};
}

function offscreenPlanBadge(plan, coords, height, format = String, refPrice = 0) {
  if (!plan || !(height > 0)) return null;
  const entryOff = Number.isFinite(coords?.entryY) && (coords.entryY < 0 || coords.entryY > height);
  const slOff = Number.isFinite(coords?.slY) && (coords.slY < 0 || coords.slY > height);
  if ((entryOff || slOff) && Number.isFinite(plan.entry_price) && plan.entry_price > 0) {
    const offY = entryOff ? coords.entryY : coords.slY;
    const targetPrice = entryOff ? plan.entry_price : plan.sl_price;
    const side = offY < 0 ? "top" : "bottom";
    const pct = refPrice > 0
      ? " (" + (((targetPrice - refPrice) / refPrice) >= 0 ? "+" : "") + ((100 * (targetPrice - refPrice)) / refPrice).toFixed(2) + "%)"
      : "";
    const tag = entryOff ? "Entry" : "SL";
    return { side, kind: "plan", label: "План " + tag + " " + (side === "top" ? "↗" : "↘") + " " + format(targetPrice) + pct };
  }
  const tpBadge = offscreenTarget(plan, coords?.tpY, height, format);
  return tpBadge ? { ...tpBadge, kind: "tp" } : null;
}

class PlanOverlayPrimitive {
  constructor(onTargetVisibility = () => {}) {
    this.onTargetVisibility = onTargetVisibility;
    this.views = [
      {zOrder:()=> "bottom",renderer:()=>({draw:target=>this.drawZone(target)})},
      {zOrder:()=> "top",renderer:()=>({draw:target=>this.drawEvents(target)})},
    ];
    this.plan = null;
    this.events = [];
    this.zone = null;
  }
  attached(p) { this.chart=p.chart; this.series=p.series; this.update=p.requestUpdate; }
  detached() { this.chart=this.series=this.update=null; }
  paneViews() { return this.plan ? this.views : []; }
  setData(plan,events,zone) {
    this.plan=plan; this.events=events; this.zone=zone;
    if (!plan) this.onTargetVisibility(null,0);
    this.update?.();
  }
  drawZone(target) {
    if (!this.plan || !this.series || !this.chart) return;
    if (this.zone) this.drawBand(target, this.zone, false);
    const source = originalPlanZone(this.plan);
    if (source) this.drawBand(target, source, true);
  }
  drawBand(target, z, source) {
    target.useBitmapCoordinateSpace(scope=>{
      const {context:ctx,horizontalPixelRatio:hp,verticalPixelRatio:vp,bitmapSize:bm,mediaSize}=scope;
      const x=source ? 0 : toX(this.chart,this.series,z.start_time,mediaSize.width);
      const y1=this.series.priceToCoordinate(z.top), y2=this.series.priceToCoordinate(z.bottom);
      if (x===null || !Number.isFinite(y1) || !Number.isFinite(y2)) return;
      const left=Math.max(0,x*hp), top=Math.min(y1,y2)*vp, bottom=Math.max(y1,y2)*vp;
      if (left>=bm.width || bottom<0 || top>bm.height) return;
      ctx.save();
      ctx.fillStyle=source ? "rgba(56,189,248,.10)" : "rgba(20,184,166,.12)";
      ctx.strokeStyle=source ? "#38bdf8" : "#14b8a6";
      ctx.setLineDash(source ? [] : [4*hp,3*hp]); ctx.lineWidth=hp;
      ctx.fillRect(left,top,bm.width-left,bottom-top);
      ctx.strokeRect(left,top,bm.width-left,bottom-top);
      const yPoc=Number.isFinite(z.poc) ? this.series.priceToCoordinate(z.poc) : null;
      if(Number.isFinite(yPoc)) {
        if (source) ctx.setLineDash([5*hp, 3*hp]);
        ctx.beginPath();ctx.moveTo(left,yPoc*vp);ctx.lineTo(bm.width,yPoc*vp);ctx.stroke();
      }
      ctx.restore();
    });
  }
  drawEvents(target) {
    if (!this.plan || !this.series || !this.chart) return;
    target.useBitmapCoordinateSpace(scope=>{
      const {context:ctx,horizontalPixelRatio:hp,verticalPixelRatio:vp,bitmapSize:bm,mediaSize}=scope;
      const format=v=>this.series.priceFormatter?.().format(v) ?? String(v);
      const h = mediaSize.height ?? bm.height / vp;
      const targetY = this.series.priceToCoordinate(this.plan.tp_price);
      const entryY = this.series.priceToCoordinate(this.plan.entry_price);
      const slY = this.series.priceToCoordinate(this.plan.sl_price);
      const data = this.series.data ? this.series.data() : [];
      const refPrice = data.length ? Number(data[data.length - 1].close || 0) : 0;
      this.onTargetVisibility(
        offscreenPlanBadge(this.plan, { tpY: targetY, entryY, slY }, h, format, refPrice),
        h
      );
      ctx.save();ctx.font="600 "+Math.round(11*vp)+"px sans-serif";
      ctx.textAlign="left";ctx.textBaseline="middle";
      const occupied=[];
      const label=(text,x,y,color,rightInset=2)=>{
        const w=ctx.measureText(text).width+12*hp, h=19*vp;
        const lx=Math.max(2*hp,Math.min(bm.width-w-rightInset*hp,x));
        const desired=Math.max(h/2+3*vp,Math.min(bm.height-h/2-3*vp,y));
        const slots=[desired,...[1,-1,2,-2,3,-3].map(i=>desired+i*(h+3*vp))];
        const ly=slots.find(v=>v>=h/2+3*vp&&v<=bm.height-h/2-3*vp&&
          occupied.every(b=>lx>=b.x+b.w+2*hp||lx+w+2*hp<=b.x||Math.abs(v-b.y)>=h+2*vp));
        if(ly===undefined)return;
        occupied.push({x:lx,y:ly,w});
        ctx.fillStyle="#172334";ctx.strokeStyle=color;ctx.lineWidth=hp;
        drawRoundedPill(ctx,lx,ly-h/2,w,h,3*vp);ctx.fill();ctx.stroke();
        ctx.fillStyle="#f8fafc";ctx.fillText(text,lx+6*hp,ly);
      };
      for(const e of this.events) {
        const x=this.chart.timeScale().timeToCoordinate(e.time),y=this.series.priceToCoordinate(e.price);
        if(!Number.isFinite(x)||!Number.isFinite(y)||x<0||x>mediaSize.width||y<0||y*vp>bm.height)continue;
        ctx.fillStyle=e.color;ctx.beginPath();ctx.arc(x*hp,y*vp,3.5*vp,0,2*Math.PI);ctx.fill();
        const nearEntry = Number.isFinite(entryY) && Math.abs(y-entryY)<40;
        label(e.label+" · "+format(e.price),x*hp+6*hp,y*vp-13*vp,e.color,nearEntry ? 180 : 48);
      }
      const source = originalPlanZone(this.plan);
      if (source) {
        const y=this.series.priceToCoordinate(source.top);
        if (Number.isFinite(y) && y>=0 && y*vp<=bm.height) {
          const range = mediaSize.width > 560 ? " · "+format(source.bottom)+"–"+format(source.top) : "";
          label("Исходная зона плана"+range+(source.poc === null ? "" : " · POC "+format(source.poc)),6*hp,(y-13)*vp,"#38bdf8");
        }
      }
      if(this.zone) {
        const z=this.zone,y1=this.series.priceToCoordinate(z.top),y2=this.series.priceToCoordinate(z.bottom);
        const start=toX(this.chart,this.series,z.start_time,mediaSize.width);
        if(Number.isFinite(y1)&&Number.isFinite(y2)&&Number.isFinite(start)&&start<mediaSize.width&&
           Math.max(y1,y2)>=0&&Math.min(y1,y2)*vp<=bm.height) {
          const h=Math.max(0,Math.floor((this.plan.created_at_ms/1000-z.confirmed_time)/3600));
          const age=h>=24?Math.floor(h/24)+"д":h+"ч";
          label("Цель · "+z.tf+" "+(z.source==="PP"?"ПП":"POC")+" · "+age+" назад"+
            (z.reconstructed?" (архив)":""),
            Math.max(start*hp+4*hp,4*hp),Math.min(y1,y2)*vp+12*vp,"#14b8a6");
        }
      }
      ctx.restore();
    });
  }
}

window.PTPrimitives = {
  toX, spreadLabels, mapText, planAutoscale, planEvents, offscreenTarget, offscreenPlanBadge,
  selectActiveHeatmapPools, PlanOverlayPrimitive,
  zoneDistancePct,
  VisibleVolumeProfile,
  LiquidityDetectorPrimitive,
  HeatmapPrimitive,
  DivergenceRayPrimitive,
  NeonChannelPrimitive,
  PeakDumpPrimitive,
  ReversalOverlayPrimitive,
  DisbalanceMarkerPrimitive,
};
