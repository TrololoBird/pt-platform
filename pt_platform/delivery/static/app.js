(() => {
  const THEMES = {
    lightRef: {
      layout: { background: { type: "solid", color: "#c4c7cc" }, textColor: "#14181f" },
      grid: { vertLines: { color: "rgba(0,0,0,0.06)" }, horzLines: { color: "rgba(0,0,0,0.06)" } },
      upColor: "#1f5f46",
      downColor: "#1b1f26",
      wickUpColor: "#1f5f46",
      wickDownColor: "#1b1f26",
      borderUpColor: "#1f5f46",
      borderDownColor: "#1b1f26",
    },
    dark: {
      layout: { background: { type: "solid", color: "#0f131a" }, textColor: "#cfd8e3" },
      grid: { vertLines: { color: "rgba(255,255,255,0.05)" }, horzLines: { color: "rgba(255,255,255,0.05)" } },
      upColor: "#0f8a5f",
      downColor: "#dc2626",
      wickUpColor: "#0f8a5f",
      wickDownColor: "#dc2626",
      borderUpColor: "#0f8a5f",
      borderDownColor: "#dc2626",
    },
  };

  const state = {
    symbol: "BTC/USDT:USDT",
    tf: "1h",
    theme: "lightRef",
    instruments: [],
    instBySymbol: new Map(),
    lastBars: [],
    barByTime: new Map(),
    layers: {
      liquidity: true,
      heatmap: true,
      neon: false,
      disbalance: true,
      peak_dump: false,
      reversal: false,
      divergences: true,
    },
    lastIndicators: null,
    loadedLayers: new Set(),
    requestSeq: 0,
    scannerSeq: 0,
    chartAbort: null,
    scannerAbort: null,
    livePriceLine: null,
    snapshotTs: 0,
    ws: null,
    wsRetryTimer: null,
  };

  const chartEl = document.getElementById("chart-container");
  const chart = LightweightCharts.createChart(chartEl, {
    autoSize: true,
    ...THEMES.lightRef,
    crosshair: { mode: LightweightCharts.CrosshairMode.Normal },
    rightPriceScale: {
      borderColor: "rgba(0,0,0,0.2)",
      autoScale: true,
      scaleMargins: { top: 0.08, bottom: 0.08 },
    },
    timeScale: { borderColor: "rgba(0,0,0,0.2)", timeVisible: true, secondsVisible: false, rightOffset: 8 },
  });

  const candleSeries = chart.addSeries(LightweightCharts.CandlestickSeries, {
    upColor: THEMES.lightRef.upColor,
    downColor: THEMES.lightRef.downColor,
    wickUpColor: THEMES.lightRef.wickUpColor,
    wickDownColor: THEMES.lightRef.wickDownColor,
    borderUpColor: THEMES.lightRef.borderUpColor,
    borderDownColor: THEMES.lightRef.borderDownColor,
  });

  const liqPrim = new window.PTPrimitives.LiquidityDetectorPrimitive();
  const hmPrim = new window.PTPrimitives.HeatmapPrimitive();
  const divPrim = new window.PTPrimitives.DivergenceRayPrimitive();
  const neonPrim = new window.PTPrimitives.NeonChannelPrimitive();
  const pdPrim = new window.PTPrimitives.PeakDumpPrimitive();
  const revPrim = new window.PTPrimitives.ReversalOverlayPrimitive();
  const disbMarkerPrim = new window.PTPrimitives.DisbalanceMarkerPrimitive();
  candleSeries.attachPrimitive(liqPrim);
  candleSeries.attachPrimitive(hmPrim);
  candleSeries.attachPrimitive(divPrim);
  candleSeries.attachPrimitive(neonPrim);
  candleSeries.attachPrimitive(pdPrim);
  candleSeries.attachPrimitive(revPrim);
  candleSeries.attachPrimitive(disbMarkerPrim);

  // Incremental sub-pane management (never tear down unchanged panes on checkbox toggle)
  let disbSeries = null;
  let capAreaSeries = null;
  let capEmaSeries = null;
  let panesSig = "";

  function ensureSubPanes() {
    const wantSig = `${state.layers.disbalance ? "D" : ""}|${state.layers.reversal ? "R" : ""}`;
    if (wantSig === panesSig) return;
    panesSig = wantSig;

    if (disbSeries) { chart.removeSeries(disbSeries); disbSeries = null; }
    if (capAreaSeries) { chart.removeSeries(capAreaSeries); capAreaSeries = null; }
    if (capEmaSeries) { chart.removeSeries(capEmaSeries); capEmaSeries = null; }
    while (chart.panes && chart.panes().length > 1) {
      chart.removePane(chart.panes().length - 1);
    }

    let nextPane = 1;
    if (state.layers.disbalance) {
      disbSeries = chart.addSeries(
        LightweightCharts.HistogramSeries,
        {
          priceFormat: { type: "price", precision: 1, minMove: 0.1 },
          priceLineVisible: false,
          lastValueVisible: true,
          autoscaleInfoProvider: () => ({ priceRange: { minValue: -105, maxValue: 105 } }),
        },
        nextPane
      );
      disbSeries.createPriceLine({ price: 55, color: "rgba(220,68,68,0.5)", lineWidth: 1, lineStyle: 2, axisLabelVisible: false });
      disbSeries.createPriceLine({ price: -55, color: "rgba(20,158,99,0.5)", lineWidth: 1, lineStyle: 2, axisLabelVisible: false });
      disbSeries.createPriceLine({ price: 0, color: "rgba(148,163,184,0.35)", lineWidth: 1, lineStyle: 0, axisLabelVisible: false });
      nextPane += 1;
    }

    if (state.layers.reversal) {
      capAreaSeries = chart.addSeries(
        LightweightCharts.AreaSeries,
        {
          lineColor: "#0d7c73",
          topColor: "rgba(13,124,115,0.35)",
          bottomColor: "rgba(13,124,115,0.02)",
          lineWidth: 1.5,
          autoscaleInfoProvider: () => ({ priceRange: { minValue: 0, maxValue: 105 } }),
        },
        nextPane
      );
      capEmaSeries = chart.addSeries(
        LightweightCharts.LineSeries,
        { color: "#9333ea", lineWidth: 1.4 },
        nextPane
      );
    }
  }

  const searchInput = document.getElementById("symbol-search");
  const dropdown = document.getElementById("symbol-dropdown");
  const bingxFilter = document.getElementById("bingx-only");
  const hud = document.getElementById("chart-hud");
  const legendEl = document.getElementById("chart-legend");
  const healthPill = document.getElementById("health-pill");

  function fmtNum(v, prec = null) {
    if (v === null || v === undefined || !Number.isFinite(Number(v))) return "-";
    const n = Number(v);
    if (prec !== null) return n.toFixed(Math.min(Math.max(prec, 2), 8));
    const a = Math.abs(n);
    if (a === 0) return "0.00";
    if (a < 0.00001) return n.toFixed(8);
    if (a < 0.0001) return n.toFixed(7);
    if (a < 0.001) return n.toFixed(6);
    if (a < 0.1) return n.toFixed(5);
    if (a < 10) return n.toFixed(4);
    if (a < 1000) return n.toFixed(3);
    return n.toFixed(2);
  }

  function shortTicker(sym) {
    const inst = state.instBySymbol.get(sym);
    if (inst) return inst.exchange_id;
    return String(sym || "").replace("/USDT:USDT", "USDT").replace("/", "");
  }

  function tickerHtml(sym) {
    const inst = state.instBySymbol.get(sym);
    const label = shortTicker(sym);
    const badge = inst && inst.tradable_on_bingx ? '<span class="badge-bingx">BingX</span>' : "";
    return `<strong>${label}</strong>${badge}`;
  }

  function calcPriceFormat(bars, instPrec) {
    let minP = Infinity;
    for (const b of bars) {
      if (b.low > 0 && b.low < minP) minP = b.low;
    }
    let prec = Number.isFinite(instPrec) ? instPrec : 4;
    if (minP < 0.00001) prec = Math.max(prec, 8);
    else if (minP < 0.0001) prec = Math.max(prec, 7);
    else if (minP < 0.001) prec = Math.max(prec, 6);
    else if (minP < 0.1) prec = Math.max(prec, 5);
    else if (minP < 10) prec = Math.max(prec, 4);
    else if (minP < 1000) prec = Math.max(prec, 3);
    else prec = Math.max(prec, 2);
    prec = Math.min(Math.max(prec, 2), 8);
    return { type: "price", precision: prec, minMove: Number(Math.pow(10, -prec).toFixed(prec)) };
  }

  function resetAutoScale(visibleBars = 150) {
    const rightScale = chart.priceScale("right");
    if (rightScale.setAutoScale) rightScale.setAutoScale(true);
    rightScale.applyOptions({ autoScale: true, scaleMargins: { top: 0.08, bottom: 0.08 } });
    const n = state.lastBars.length;
    if (n > 0) {
      const from = Math.max(0, n - visibleBars);
      chart.timeScale().setVisibleLogicalRange({ from, to: n + 8 });
    } else {
      chart.timeScale().fitContent();
    }
  }

  function fmtTs(sec) {
    if (!sec) return "—";
    return new Date(sec * 1000).toISOString().slice(0, 16).replace("T", " ");
  }

  function fmtTimeShort(ms) {
    if (!ms) return "—";
    return new Date(ms).toISOString().slice(11, 19) + " UTC";
  }

  async function apiJson(url, opts) {
    const res = await fetch(url, opts);
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    return res.json();
  }

  function enabledLayersList() {
    return Object.entries(state.layers).filter(([, v]) => v).map(([k]) => k);
  }

  function getFilteredInstruments(filterText = "") {
    const q = filterText.trim().toUpperCase();
    const onlyBingx = bingxFilter.checked;
    const pool = state.instruments.filter((item) => !onlyBingx || item.tradable_on_bingx);
    if (!q) return pool.slice(0, 80);

    const exact = [];
    const prefix = [];
    const sub = [];
    for (const item of pool) {
      const sym = item.symbol.toUpperCase();
      const exId = item.exchange_id.toUpperCase();
      const base = item.base.toUpperCase();
      if (sym === q || exId === q || base === q) exact.push(item);
      else if (sym.startsWith(q) || exId.startsWith(q) || base.startsWith(q)) prefix.push(item);
      else if (sym.includes(q) || exId.includes(q)) sub.push(item);
    }
    return [...exact, ...prefix, ...sub].slice(0, 80);
  }

  function renderDropdown(filterText = "") {
    const filtered = getFilteredInstruments(filterText);
    dropdown.innerHTML = "";
    if (filtered.length === 0) {
      const empty = document.createElement("div");
      empty.className = "symbol-empty";
      empty.textContent = "Ничего не найдено";
      dropdown.appendChild(empty);
      return;
    }
    for (const item of filtered) {
      const row = document.createElement("div");
      row.className = "symbol-item";
      const pct = item.price_change_pct_24h;
      const pctTxt = pct !== null ? `${pct >= 0 ? "+" : ""}${pct.toFixed(2)}%` : "";
      const pctCls = pct !== null && pct >= 0 ? "tag-bull" : "tag-bear";
      row.innerHTML = `
        <span><strong>${item.exchange_id}</strong>${item.tradable_on_bingx ? '<span class="badge-bingx">BingX</span>' : ""}</span>
        <span class="${pctCls}">${item.last_price ? fmtNum(item.last_price, item.price_precision) : ""} ${pctTxt}</span>
      `;
      row.addEventListener("mousedown", (e) => {
        e.preventDefault();
        dropdown.classList.remove("open");
        selectView({ symbol: item.symbol });
      });
      dropdown.appendChild(row);
    }
  }

  function renderZonesTable(zones) {
    const body = document.getElementById("zones-tbody");
    body.innerHTML = "";
    const active = zones.filter((z) => z.state !== "MITIGATED");
    const mitigated = zones.filter((z) => z.state === "MITIGATED").slice(-20);
    const ordered = [...active.reverse(), ...mitigated.reverse()];
    for (const z of ordered) {
      const tr = document.createElement("tr");
      const cls = z.direction === "BULL" ? "tag-bull" : "tag-bear";
      tr.innerHTML = `
        <td>${z.kind}</td>
        <td>${z.structure}</td>
        <td class="${cls}">${z.direction}</td>
        <td>${z.state}</td>
        <td>${fmtNum(z.bottom)} - ${fmtNum(z.top)}</td>
        <td>${fmtNum(z.poc)}</td>
        <td>${z.touches}</td>
        <td>${fmtTs(z.confirmed_time)}</td>
      `;
      body.appendChild(tr);
    }
  }

  function updateHud() {
    const ind = state.lastIndicators;
    if (!ind) return;
    const activeZones = (ind.liquidity_zones || []).filter((z) => z.state !== "MITIGATED").length;
    const totalZones = (ind.liquidity_zones || []).length;
    const activeHm = (ind.heatmap_bands || []).filter((b) => b.state === "ACTIVE").length;
    const neonSt = state.layers.neon && ind.neon_channel ? `<span class="hud-chip">${ind.neon_channel.status}</span>` : "";
    const disbSt = state.layers.disbalance && ind.disbalance ? `<span class="hud-chip">${ind.disbalance.status}</span>` : "";
    const oiChip = ind.oi_available ? "" : `<span class="hud-chip">OI: нет</span>`;
    hud.innerHTML = `${tickerHtml(state.symbol)} · ${state.tf}<span class="hud-chip">Зоны: ${activeZones}/${totalZones}</span><span class="hud-chip">Heatmap: ${activeHm}</span><span class="hud-chip">Див: ${(ind.divergences || []).length}</span>${neonSt}${disbSt}${oiChip}`;
  }

  function applyOverlays() {
    const ind = state.lastIndicators;
    if (!ind) return;
    ensureSubPanes();
    liqPrim.setData(ind.liquidity_zones || [], state.layers.liquidity);
    hmPrim.setData(ind.heatmap_bands || [], state.layers.heatmap);
    divPrim.setData(ind.divergences || [], state.layers.divergences);
    neonPrim.setData(ind.neon_channel ? ind.neon_channel.points : [], state.layers.neon);
    pdPrim.setData(ind.peak_dump || null, state.layers.peak_dump);
    revPrim.setData(ind.reversal ? ind.reversal.points : [], state.layers.reversal);

    if (state.layers.disbalance && ind.disbalance && disbSeries) {
      disbSeries.setData(
        ind.disbalance.points.map((p) => ({
          time: p.time,
          value: p.score,
          color: p.score >= 0 ? "rgba(220, 68, 68, 0.85)" : "rgba(20, 158, 99, 0.85)",
        }))
      );
      const markers = [];
      for (const p of ind.disbalance.points) {
        if (p.signal !== 0) {
          const b = state.barByTime.get(p.time);
          if (b) markers.push({ time: p.time, signal: p.signal, price: p.signal > 0 ? b.low : b.high });
        }
      }
      disbMarkerPrim.setData(markers, true);
    } else {
      disbMarkerPrim.setData([], false);
    }

    if (state.layers.reversal && ind.reversal && capAreaSeries && capEmaSeries) {
      capAreaSeries.setData(ind.reversal.points.map((p) => ({ time: p.time, value: p.capitulation })));
      capEmaSeries.setData(ind.reversal.points.map((p) => ({ time: p.time, value: p.capitulation_ema })));
    }
    renderZonesTable(ind.liquidity_zones || []);
    updateHud();
  }

  chart.subscribeCrosshairMove((param) => {
    if (!param || !param.time) {
      legendEl.classList.remove("visible");
      return;
    }
    const bar = state.barByTime.get(param.time);
    if (!bar) {
      legendEl.classList.remove("visible");
      return;
    }
    const parts = [
      `O:${fmtNum(bar.open)}`,
      `H:${fmtNum(bar.high)}`,
      `L:${fmtNum(bar.low)}`,
      `C:${fmtNum(bar.close)}`,
      `V:${fmtNum(bar.volume, 2)}`,
    ];
    const ind = state.lastIndicators;
    if (ind) {
      if (state.layers.disbalance && ind.disbalance) {
        const pt = ind.disbalance.points.find((p) => p.time === param.time);
        if (pt) parts.push(`Disb:${pt.score.toFixed(1)}`);
      }
      if (state.layers.reversal && ind.reversal) {
        const pt = ind.reversal.points.find((p) => p.time === param.time);
        if (pt) parts.push(`Floor:${fmtNum(pt.macro_floor)} Cap:${pt.capitulation.toFixed(1)}`);
      }
    }
    legendEl.textContent = parts.join(" · ");
    legendEl.classList.add("visible");
  });

  async function loadChart(seq, sym, tf) {
    if (state.chartAbort) state.chartAbort.abort();
    const ac = new AbortController();
    state.chartAbort = ac;

    const reqLayers = enabledLayersList();
    if (!reqLayers.includes("liquidity")) reqLayers.push("liquidity");
    const layersParam = reqLayers.join(",");
    hud.textContent = `${shortTicker(sym)} · ${tf} · загрузка...`;

    let candlesData;
    let indData;
    try {
      [candlesData, indData] = await Promise.all([
        apiJson(`/api/candles?symbol=${encodeURIComponent(sym)}&tf=${tf}&limit=500`, { signal: ac.signal }),
        apiJson(`/api/indicators?symbol=${encodeURIComponent(sym)}&tf=${tf}&limit=500&layers=${layersParam}`, { signal: ac.signal }),
      ]);
    } catch (err) {
      if (err && err.name === "AbortError") return;
      throw err;
    }
    if (seq !== state.requestSeq) return;

    const inst = state.instBySymbol.get(sym);
    const priceFmt = calcPriceFormat(candlesData.bars, inst ? inst.price_precision : 4);
    candleSeries.applyOptions({ priceFormat: priceFmt });
    state.lastBars = candlesData.bars;
    state.barByTime = new Map(candlesData.bars.map((b) => [b.time, b]));
    candleSeries.setData(candlesData.bars);
    state.lastIndicators = indData;
    state.loadedLayers = new Set(reqLayers);
    state.snapshotTs = Date.now();
    applyOverlays();
    resetAutoScale(150);
    syncLiveWs();

    fetch("/api/focus", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ symbol: sym, tf }),
    }).catch(() => {});
  }

  async function fetchMissingLayer(layerKey) {
    const sym = state.symbol;
    const tf = state.tf;
    const seq = state.requestSeq;
    const data = await apiJson(
      `/api/indicators?symbol=${encodeURIComponent(sym)}&tf=${tf}&limit=500&layers=${layerKey}`
    );
    if (seq !== state.requestSeq || !state.lastIndicators) return;
    if (layerKey === "liquidity") state.lastIndicators.liquidity_zones = data.liquidity_zones;
    if (layerKey === "heatmap") state.lastIndicators.heatmap_bands = data.heatmap_bands;
    if (layerKey === "divergences") state.lastIndicators.divergences = data.divergences;
    if (layerKey === "neon") state.lastIndicators.neon_channel = data.neon_channel;
    if (layerKey === "disbalance") state.lastIndicators.disbalance = data.disbalance;
    if (layerKey === "peak_dump") state.lastIndicators.peak_dump = data.peak_dump;
    if (layerKey === "reversal") state.lastIndicators.reversal = data.reversal;
    state.loadedLayers.add(layerKey);
    applyOverlays();
  }

  async function loadLiveSignals() {
    const tbody = document.getElementById("signals-tbody");
    const data = await apiJson("/api/signals?limit=100");
    tbody.innerHTML = "";
    for (const s of data.items) {
      const tr = document.createElement("tr");
      tr.className = "clickable";
      const cls = s.direction === "LONG" ? "tag-bull" : "tag-bear";
      const statusBadge = s.is_active
        ? `<span class="badge-active">Активен до ${fmtTs(Math.floor(s.expires_at_ms / 1000)).slice(11)}</span>`
        : `<span class="badge-expired">Истёк</span>`;
      tr.innerHTML = `
        <td>${tickerHtml(s.symbol)}</td>
        <td>${s.tf}</td>
        <td>${s.strategy.replace("_strategy", "")}</td>
        <td class="${cls}">${s.direction}</td>
        <td>${fmtNum(s.entry_price)}</td>
        <td>${fmtNum(s.sl_price)} (${s.stop_pct.toFixed(2)}%)</td>
        <td>${fmtNum(s.tp_price)}</td>
        <td>${statusBadge}</td>
        <td>${s.reason}</td>
        <td>${fmtTs(Math.floor(s.created_at_ms / 1000))}</td>
      `;
      tr.addEventListener("click", () => selectView({ symbol: s.symbol, tf: s.tf }));
      tbody.appendChild(tr);
    }
  }

  async function loadScannersForTf(seq, tf) {
    if (state.scannerAbort) state.scannerAbort.abort();
    const ac = new AbortController();
    state.scannerAbort = ac;
    const divBody = document.getElementById("div-tbody");
    const pdBody = document.getElementById("pd-tbody");
    divBody.innerHTML = "<tr><td colspan='7' style='color:var(--muted);text-align:center;'>Загрузка...</td></tr>";
    pdBody.innerHTML = "<tr><td colspan='8' style='color:var(--muted);text-align:center;'>Загрузка...</td></tr>";

    let divData;
    let pdData;
    try {
      [divData, pdData] = await Promise.all([
        apiJson(`/api/divergences?tf=${tf}&limit=120`, { signal: ac.signal }),
        apiJson(`/api/scanners/peak-dump?tf=${tf}&limit=120`, { signal: ac.signal }),
      ]);
    } catch (err) {
      if (err && err.name === "AbortError") return;
      throw err;
    }
    if (seq !== state.scannerSeq || tf !== state.tf) return;

    divBody.innerHTML = "";
    for (const d of divData.items) {
      const tr = document.createElement("tr");
      tr.className = "clickable";
      const cls = d.kind.includes("BULL") ? "tag-bull" : "tag-bear";
      tr.innerHTML = `
        <td>${tickerHtml(d.symbol)}</td>
        <td>${d.tf}</td>
        <td class="${cls}">${d.kind}</td>
        <td>${d.metric}</td>
        <td>${fmtNum(d.price1)} -> ${fmtNum(d.price2)}</td>
        <td>${d.strength.toFixed(1)}</td>
        <td>${fmtTs(d.confirmed_time)}</td>
      `;
      tr.addEventListener("click", () => selectView({ symbol: d.symbol, tf: d.tf }));
      divBody.appendChild(tr);
    }

    pdBody.innerHTML = "";
    for (const item of pdData.items) {
      const tr = document.createElement("tr");
      tr.className = "clickable";
      const cls = item.side === "DUMP" ? "tag-bull" : "tag-bear";
      tr.innerHTML = `
        <td>${tickerHtml(item.symbol)}</td>
        <td>${item.tf}</td>
        <td class="${cls}">${item.side}</td>
        <td>${item.grade}</td>
        <td>${item.z_dev.toFixed(2)}</td>
        <td>${item.rsi7.toFixed(1)}</td>
        <td>${item.v_spike.toFixed(2)}x</td>
        <td>${fmtTs(item.time)}</td>
      `;
      tr.addEventListener("click", () => selectView({ symbol: item.symbol, tf: item.tf }));
      pdBody.appendChild(tr);
    }
  }

  async function loadReversalScanner() {
    const tbody = document.getElementById("rev-tbody");
    const data = await apiJson("/api/scanners/reversal?limit=120");
    tbody.innerHTML = "";
    for (const item of data.items) {
      const tr = document.createElement("tr");
      tr.className = "clickable";
      const cls = item.accumulation ? "tag-bull" : "";
      tr.innerHTML = `
        <td>${tickerHtml(item.symbol)}</td>
        <td>${fmtNum(item.close)}</td>
        <td>${fmtNum(item.macro_floor)}</td>
        <td>-${item.drawdown_pct.toFixed(1)}%</td>
        <td>${item.capitulation.toFixed(1)}</td>
        <td class="${cls}">${item.status}</td>
      `;
      tr.addEventListener("click", () => selectView({ symbol: item.symbol, tf: "1d" }));
      tbody.appendChild(tr);
    }
  }

  async function loadTradesAndHealth() {
    const [h, tr] = await Promise.all([apiJson("/api/health"), apiJson("/api/trades")]);
    const snapStr = fmtTimeShort(Date.now());
    const exStatusCls = h.executor && h.executor.status === "ONLINE" ? "status-online" : "status-offline";
    const exLabel = h.executor ? `${h.executor.status} (${h.executor.mode})` : "OFFLINE";
    healthPill.innerHTML = `Pairs: <strong>${h.market_symbols}</strong> · Candles: <strong>${h.market_candles.toLocaleString()}</strong> · Exec: <span class="${exStatusCls}">${exLabel}</span> · ${snapStr}`;

    const kpiEl = document.getElementById("trades-kpis");
    const summaryEl = document.getElementById("trades-summary");
    const tbody = document.getElementById("trades-tbody");
    const pnlCls = tr.net_pnl_usdt >= 0 ? "tag-bull" : "tag-bear";
    const pfTxt = tr.profit_factor === null || tr.profit_factor === undefined ? "—" : tr.profit_factor.toFixed(2);
    const wrTxt = tr.total_trades > 0 ? `${tr.winrate_pct.toFixed(2)}%` : "—";

    kpiEl.innerHTML = `
      <div class="kpi-card"><div class="kpi-label">Закрытых сделок (всего)</div><div class="kpi-value">${tr.total_trades}</div></div>
      <div class="kpi-card"><div class="kpi-label">Winrate</div><div class="kpi-value">${wrTxt}</div></div>
      <div class="kpi-card"><div class="kpi-label">Profit Factor</div><div class="kpi-value">${pfTxt}</div></div>
      <div class="kpi-card"><div class="kpi-label">Max Drawdown</div><div class="kpi-value tag-bear">${tr.max_drawdown_usdt.toFixed(2)}</div></div>
      <div class="kpi-card"><div class="kpi-label">Net PnL</div><div class="kpi-value ${pnlCls}">${tr.net_pnl_usdt >= 0 ? "+" : ""}${tr.net_pnl_usdt.toFixed(2)}</div></div>
    `;
    const recTxt = tr.last_reconcile_ms ? fmtTs(Math.floor(tr.last_reconcile_ms / 1000)) + " UTC" : "нет";
    const dbTxt = tr.execution_available ? "execution.db: доступна (ro)" : "execution.db: отсутствует";
    const exCls = tr.executor_status === "ONLINE" ? "status-online" : "status-offline";
    summaryEl.innerHTML = `${dbTxt} · pt-executor: <span class="${exCls}">${tr.executor_status}</span> · Режим: <strong>${tr.executor_mode}</strong> · Сверка: ${recTxt}`;

    tbody.innerHTML = "";
    if (!tr.trades || tr.trades.length === 0) {
      tbody.innerHTML = "<tr><td colspan='8' style='color:var(--muted);text-align:center;'>Нет закрытых сделок</td></tr>";
      return;
    }
    for (const item of tr.trades) {
      const row = document.createElement("tr");
      row.className = "clickable";
      const sideCls = item.side === "LONG" || item.side === "BUY" ? "tag-bull" : "tag-bear";
      const netCls = item.net_pnl >= 0 ? "tag-bull" : "tag-bear";
      row.innerHTML = `
        <td>${item.trade_id.slice(0, 10)}</td>
        <td>${tickerHtml(item.symbol)}</td>
        <td class="${sideCls}">${item.side}</td>
        <td>${fmtNum(item.entry_price)}</td>
        <td>${fmtNum(item.exit_price)}</td>
        <td>${fmtNum(item.amount, 4)}</td>
        <td class="${netCls}">${item.net_pnl >= 0 ? "+" : ""}${item.net_pnl.toFixed(2)}</td>
        <td>${fmtTs(Math.floor(item.closed_at_ms / 1000))}</td>
      `;
      row.addEventListener("click", () => selectView({ symbol: item.symbol }));
      tbody.appendChild(row);
    }
  }

  function selectView({ symbol = state.symbol, tf = state.tf, forceScanners = false } = {}) {
    const tfChanged = tf !== state.tf;
    state.symbol = symbol;
    state.tf = tf;
    state.requestSeq += 1;
    const chartSeq = state.requestSeq;

    searchInput.value = shortTicker(symbol);
    document.querySelectorAll(".tf-btn").forEach((b) => b.classList.toggle("active", b.dataset.tf === tf));

    loadChart(chartSeq, symbol, tf).catch((err) => console.error(err));
    if (tfChanged || forceScanners) {
      state.scannerSeq += 1;
      const scanSeq = state.scannerSeq;
      loadScannersForTf(scanSeq, tf).catch((err) => console.error(err));
    }
  }

  function updateLivePriceLine(lastPrice, ageMs) {
    if (!lastPrice || lastPrice <= 0) return;
    const ageS = Math.max(0, Math.round((ageMs || 0) / 1000));
    const title = ageS > 60 ? `Last (${ageS}s)` : "Last";
    if (state.livePriceLine) {
      try { candleSeries.removePriceLine(state.livePriceLine); } catch (_e) { /* ignore */ }
      state.livePriceLine = null;
    }
    state.livePriceLine = candleSeries.createPriceLine({
      price: lastPrice,
      color: "#0ea5e9",
      lineWidth: 1,
      lineStyle: LightweightCharts.LineStyle.Dotted,
      axisLabelVisible: true,
      title,
    });
  }

  function syncLiveWs() {
    if (state.ws && state.ws.readyState === WebSocket.OPEN) {
      state.ws.send(JSON.stringify({ symbol: state.symbol, tf: state.tf }));
      return;
    }
    if (state.ws && state.ws.readyState === WebSocket.CONNECTING) return;
    const proto = location.protocol === "https:" ? "wss:" : "ws:";
    const url = `${proto}//${location.host}/ws/live?symbol=${encodeURIComponent(state.symbol)}&tf=${state.tf}`;
    try {
      const ws = new WebSocket(url);
      state.ws = ws;
      ws.onopen = () => {
        if (ws.readyState === WebSocket.OPEN) {
          ws.send(JSON.stringify({ symbol: state.symbol, tf: state.tf }));
        }
      };
      ws.onmessage = (ev) => {
        const msg = JSON.parse(ev.data);
        if (msg.symbol !== state.symbol || msg.tf !== state.tf) return;
        // P0.2: NEVER mutate an already-closed bar; show live last_price as separate priceLine
        if (msg.last_price) {
          updateLivePriceLine(msg.last_price, msg.price_age_ms);
          const inst = state.instBySymbol.get(msg.symbol);
          if (inst) inst.last_price = msg.last_price;
        }
        // Only append when a genuinely NEW closed bar arrives from market.db
        const cb = msg.closed_bar;
        if (cb && state.lastBars.length > 0) {
          const prevLast = state.lastBars[state.lastBars.length - 1];
          if (cb.time > prevLast.time) {
            candleSeries.update(cb);
            state.lastBars.push(cb);
            state.barByTime.set(cb.time, cb);
            loadChart(state.requestSeq, state.symbol, state.tf).catch((e) => console.error(e));
          }
        }
      };
      ws.onclose = () => {
        state.ws = null;
        if (state.wsRetryTimer) clearTimeout(state.wsRetryTimer);
        state.wsRetryTimer = setTimeout(() => syncLiveWs(), 4000);
      };
    } catch (e) { console.error("WS init error:", e); }
  }

  searchInput.addEventListener("focus", () => {
    renderDropdown("");
    dropdown.classList.add("open");
  });
  searchInput.addEventListener("input", () => {
    renderDropdown(searchInput.value);
    dropdown.classList.add("open");
  });
  searchInput.addEventListener("keydown", (e) => {
    if (e.key === "Escape") {
      dropdown.classList.remove("open");
      searchInput.blur();
    } else if (e.key === "Enter") {
      const filtered = getFilteredInstruments(searchInput.value);
      if (filtered.length > 0) {
        dropdown.classList.remove("open");
        selectView({ symbol: filtered[0].symbol });
      } else {
        renderDropdown(searchInput.value);
        dropdown.classList.add("open");
      }
    }
  });
  document.addEventListener("click", (e) => {
    if (!e.target.closest(".search-wrap")) dropdown.classList.remove("open");
  });
  bingxFilter.addEventListener("change", () => renderDropdown(searchInput.value));

  document.querySelectorAll(".tf-btn").forEach((btn) => {
    btn.addEventListener("click", () => selectView({ tf: btn.dataset.tf }));
  });

  ["liquidity", "heatmap", "neon", "disbalance", "peak_dump", "reversal", "divergences"].forEach((key) => {
    const el = document.getElementById(`layer-${key}`);
    el.addEventListener("change", () => {
      state.layers[key] = el.checked;
      if (el.checked && !state.loadedLayers.has(key)) {
        fetchMissingLayer(key).catch(console.error);
      } else {
        applyOverlays();
      }
    });
  });

  document.getElementById("autoscale-btn").addEventListener("click", () => resetAutoScale(150));
  document.getElementById("refresh-btn").addEventListener("click", () => {
    state.requestSeq += 1;
    const seq = state.requestSeq;
    Promise.all([
      loadChart(seq, state.symbol, state.tf),
      loadLiveSignals(),
      loadScannersForTf(seq, state.tf),
      loadReversalScanner(),
      loadTradesAndHealth(),
    ]).catch(console.error);
  });
  chartEl.addEventListener("dblclick", () => resetAutoScale(150));
  document.addEventListener("keydown", (e) => {
    if (document.activeElement && document.activeElement.tagName === "INPUT") return;
    if (e.key === "a" || e.key === "A" || e.key === "ф" || e.key === "Ф") resetAutoScale(150);
  });

  document.getElementById("theme-toggle").addEventListener("click", (e) => {
    state.theme = state.theme === "lightRef" ? "dark" : "lightRef";
    e.currentTarget.textContent = state.theme === "lightRef" ? "☀ Light" : "🌙 Dark";
    const t = THEMES[state.theme];
    chart.applyOptions({ layout: t.layout, grid: t.grid });
    candleSeries.applyOptions({
      upColor: t.upColor,
      downColor: t.downColor,
      wickUpColor: t.wickUpColor,
      wickDownColor: t.wickDownColor,
      borderUpColor: t.borderUpColor,
      borderDownColor: t.borderDownColor,
    });
  });

  document.getElementById("panel-toggle").addEventListener("click", (e) => {
    const panel = document.querySelector(".bottom-panel");
    const collapsed = panel.classList.toggle("collapsed");
    e.currentTarget.textContent = collapsed ? "▲" : "▼";
  });

  document.querySelectorAll(".tab-btn").forEach((btn) => {
    btn.addEventListener("click", () => {
      document.querySelectorAll(".tab-btn").forEach((b) => b.classList.remove("active"));
      btn.classList.add("active");
      const target = btn.dataset.tab;
      document.querySelectorAll(".tab-pane").forEach((p) => {
        p.style.display = p.id === `tab-${target}` ? "block" : "none";
      });
    });
  });

  async function init() {
    state.instruments = await apiJson("/api/instruments?limit=800");
    state.instBySymbol = new Map(state.instruments.map((i) => [i.symbol, i]));
    if (state.instruments.length > 0 && !state.instBySymbol.has(state.symbol)) {
      state.symbol = state.instruments[0].symbol;
    }
    searchInput.value = shortTicker(state.symbol);
    state.requestSeq += 1;
    const seq = state.requestSeq;
    await Promise.all([
      loadChart(seq, state.symbol, state.tf),
      loadLiveSignals(),
      loadScannersForTf(seq, state.tf),
      loadReversalScanner(),
      loadTradesAndHealth(),
    ]);
  }

  init().catch((err) => {
    hud.textContent = `Init error: ${err.message}`;
    console.error(err);
  });
})();
