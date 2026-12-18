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
      upColor: "#14b87a",
      downColor: "#ef4444",
      wickUpColor: "#14b87a",
      wickDownColor: "#ef4444",
      borderUpColor: "#14b87a",
      borderDownColor: "#ef4444",
    },
  };

  const state = {
    symbol: "BTC/USDT:USDT",
    tf: "1h",
    theme: "lightRef",
    instruments: [],
    lastBars: [],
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

  // Dynamic Multi-Pane sub-panes (created ONLY when layer is enabled -> zero blank panes!)
  let disbSeries = null;
  let capAreaSeries = null;
  let capEmaSeries = null;

  function syncSubPanes() {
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
          lineColor: "#14b8a6",
          topColor: "rgba(20,184,166,0.35)",
          bottomColor: "rgba(20,184,166,0.02)",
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
    return new Date(sec * 1000).toISOString().slice(0, 16).replace("T", " ");
  }

  async function apiJson(url, opts) {
    const res = await fetch(url, opts);
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    return res.json();
  }

  function renderDropdown(filterText = "") {
    const q = filterText.trim().toUpperCase();
    const onlyBingx = bingxFilter.checked;
    const filtered = state.instruments.filter((item) => {
      if (onlyBingx && !item.tradable_on_bingx) return false;
      if (!q) return true;
      return item.symbol.toUpperCase().includes(q) || item.exchange_id.toUpperCase().includes(q);
    }).slice(0, 80);

    dropdown.innerHTML = "";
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
        selectSymbol(item.symbol);
      });
      dropdown.appendChild(row);
    }
  }

  function renderZonesTable(zones) {
    const body = document.getElementById("zones-tbody");
    body.innerHTML = "";
    const recent = zones.slice(-40).reverse();
    for (const z of recent) {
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

  function applyOverlays() {
    const ind = state.lastIndicators;
    if (!ind) return;
    syncSubPanes();
    liqPrim.setData(ind.liquidity_zones, state.layers.liquidity);
    hmPrim.setData(ind.heatmap_bands, state.layers.heatmap);
    divPrim.setData(ind.divergences, state.layers.divergences);
    neonPrim.setData(ind.neon_channel ? ind.neon_channel.points : [], state.layers.neon);
    pdPrim.setData(ind.peak_dump, state.layers.peak_dump);
    revPrim.setData(ind.reversal ? ind.reversal.points : [], state.layers.reversal);

    const barMap = new Map(state.lastBars.map((b) => [b.time, b]));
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
          const b = barMap.get(p.time);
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
    renderZonesTable(ind.liquidity_zones);
  }

  async function loadChart() {
    hud.textContent = `${state.symbol} · ${state.tf} · loading...`;
    const [candlesData, indData] = await Promise.all([
      apiJson(`/api/candles?symbol=${encodeURIComponent(state.symbol)}&tf=${state.tf}&limit=500`),
      apiJson(`/api/indicators?symbol=${encodeURIComponent(state.symbol)}&tf=${state.tf}&limit=500&layers=liquidity,heatmap,divergences,neon,disbalance,peak_dump,reversal`),
    ]);

    const inst = state.instruments.find((i) => i.symbol === state.symbol);
    const priceFmt = calcPriceFormat(candlesData.bars, inst ? inst.price_precision : 4);
    candleSeries.applyOptions({ priceFormat: priceFmt });
    state.lastBars = candlesData.bars;
    candleSeries.setData(candlesData.bars);
    state.lastIndicators = indData;
    applyOverlays();
    resetAutoScale(150);

    const activeZones = indData.liquidity_zones.filter((z) => z.state !== "MITIGATED").length;
    const activeHm = indData.heatmap_bands.filter((b) => b.state === "ACTIVE").length;
    const neonSt = indData.neon_channel ? `<span class="hud-chip">${indData.neon_channel.status}</span>` : "";
    const disbSt = indData.disbalance ? `<span class="hud-chip">${indData.disbalance.status}</span>` : "";
    hud.innerHTML = `<strong>${state.symbol}</strong> · ${state.tf}<span class="hud-chip">Зоны: ${activeZones}</span><span class="hud-chip">Heatmap: ${activeHm}</span><span class="hud-chip">Див: ${indData.divergences.length}</span>${neonSt}${disbSt}`;

    fetch("/api/focus", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ symbol: state.symbol, tf: state.tf }),
    }).catch(() => {});
  }

  async function loadLiveSignals() {
    const tbody = document.getElementById("signals-tbody");
    const data = await apiJson("/api/signals?limit=100");
    tbody.innerHTML = "";
    for (const s of data.items) {
      const tr = document.createElement("tr");
      tr.className = "clickable";
      const cls = s.direction === "LONG" ? "tag-bull" : "tag-bear";
      tr.innerHTML = `
        <td><strong>${s.symbol}</strong></td>
        <td>${s.tf}</td>
        <td>${s.strategy.replace("_strategy", "")}</td>
        <td class="${cls}">${s.direction}</td>
        <td>${fmtNum(s.entry_price)}</td>
        <td>${fmtNum(s.sl_price)} (${s.stop_pct.toFixed(2)}%)</td>
        <td>${fmtNum(s.tp_price)}</td>
        <td>${s.reason}</td>
        <td>${fmtTs(Math.floor(s.created_at_ms / 1000))}</td>
      `;
      tr.addEventListener("click", () => {
        state.tf = s.tf;
        document.querySelectorAll(".tf-btn").forEach((b) => b.classList.toggle("active", b.dataset.tf === s.tf));
        selectSymbol(s.symbol);
      });
      tbody.appendChild(tr);
    }
  }

  async function loadDivergencesScanner() {
    const tbody = document.getElementById("div-tbody");
    tbody.innerHTML = "<tr><td colspan='7'>Scanning market...</td></tr>";
    const data = await apiJson(`/api/divergences?tf=${state.tf}&limit=120`);
    tbody.innerHTML = "";
    for (const d of data.items) {
      const tr = document.createElement("tr");
      tr.className = "clickable";
      const cls = d.kind.includes("BULL") ? "tag-bull" : "tag-bear";
      tr.innerHTML = `
        <td><strong>${d.symbol}</strong></td>
        <td>${d.tf}</td>
        <td class="${cls}">${d.kind}</td>
        <td>${d.metric}</td>
        <td>${fmtNum(d.price1)} -> ${fmtNum(d.price2)}</td>
        <td>${d.strength.toFixed(1)}</td>
        <td>${fmtTs(d.confirmed_time)}</td>
      `;
      tr.addEventListener("click", () => selectSymbol(d.symbol));
      tbody.appendChild(tr);
    }
  }

  async function loadPeakDumpScanner() {
    const tbody = document.getElementById("pd-tbody");
    const data = await apiJson(`/api/scanners/peak-dump?tf=${state.tf}&limit=120`);
    tbody.innerHTML = "";
    for (const item of data.items) {
      const tr = document.createElement("tr");
      tr.className = "clickable";
      const cls = item.side === "DUMP" ? "tag-bull" : "tag-bear";
      tr.innerHTML = `
        <td><strong>${item.symbol}</strong></td>
        <td>${item.tf}</td>
        <td class="${cls}">${item.side}</td>
        <td>${item.grade}</td>
        <td>${item.z_dev.toFixed(2)}</td>
        <td>${item.rsi7.toFixed(1)}</td>
        <td>${item.v_spike.toFixed(2)}x</td>
        <td>${fmtTs(item.time)}</td>
      `;
      tr.addEventListener("click", () => selectSymbol(item.symbol));
      tbody.appendChild(tr);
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
        <td><strong>${item.symbol}</strong></td>
        <td>${fmtNum(item.close)}</td>
        <td>${fmtNum(item.macro_floor)}</td>
        <td>-${item.drawdown_pct.toFixed(1)}%</td>
        <td>${item.capitulation.toFixed(1)}</td>
        <td class="${cls}">${item.status}</td>
      `;
      tr.addEventListener("click", () => {
        state.tf = "1d";
        document.querySelectorAll(".tf-btn").forEach((b) => b.classList.toggle("active", b.dataset.tf === "1d"));
        selectSymbol(item.symbol);
      });
      tbody.appendChild(tr);
    }
  }

  async function loadTradesAndHealth() {
    const [h, tr] = await Promise.all([apiJson("/api/health"), apiJson("/api/trades")]);
    healthPill.innerHTML = `Pairs: <strong>${h.market_symbols}</strong> · Candles: <strong>${h.market_candles.toLocaleString()}</strong> · DB: ${h.db_modes.market}/${h.db_modes.delivery}`;
    const kpiEl = document.getElementById("trades-kpis");
    const summaryEl = document.getElementById("trades-summary");
    const tbody = document.getElementById("trades-tbody");
    const pnlCls = tr.net_pnl_usdt >= 0 ? "tag-bull" : "tag-bear";
    kpiEl.innerHTML = `
      <div class="kpi-card"><div class="kpi-label">Сделок (VST)</div><div class="kpi-value">${tr.total_trades}</div></div>
      <div class="kpi-card"><div class="kpi-label">Winrate</div><div class="kpi-value">${tr.winrate_pct.toFixed(2)}%</div></div>
      <div class="kpi-card"><div class="kpi-label">Profit Factor</div><div class="kpi-value">${tr.profit_factor.toFixed(2)}</div></div>
      <div class="kpi-card"><div class="kpi-label">Max Drawdown</div><div class="kpi-value tag-bear">${tr.max_drawdown_usdt.toFixed(2)}</div></div>
      <div class="kpi-card"><div class="kpi-label">Net PnL</div><div class="kpi-value ${pnlCls}">${tr.net_pnl_usdt >= 0 ? "+" : ""}${tr.net_pnl_usdt.toFixed(2)}</div></div>
    `;
    summaryEl.textContent = tr.execution_available
      ? "Режим демо-счёта BingX VST активен (чтение execution.db в mode=ro)."
      : "База execution.db ожидает запуска pt-executor с ключами BingX VST.";
    tbody.innerHTML = "";
    for (const item of tr.trades || []) {
      const row = document.createElement("tr");
      row.className = "clickable";
      const sideCls = item.side === "LONG" || item.side === "BUY" ? "tag-bull" : "tag-bear";
      const netCls = item.net_pnl >= 0 ? "tag-bull" : "tag-bear";
      row.innerHTML = `
        <td>${item.trade_id.slice(0, 10)}</td>
        <td><strong>${item.symbol}</strong></td>
        <td class="${sideCls}">${item.side}</td>
        <td>${fmtNum(item.entry_price)}</td>
        <td>${fmtNum(item.exit_price)}</td>
        <td>${fmtNum(item.amount, 4)}</td>
        <td class="${netCls}">${item.net_pnl >= 0 ? "+" : ""}${item.net_pnl.toFixed(2)}</td>
        <td>${fmtTs(Math.floor(item.closed_at_ms / 1000))}</td>
      `;
      row.addEventListener("click", () => selectSymbol(item.symbol));
      tbody.appendChild(row);
    }
  }

  function selectSymbol(symbol) {
    state.symbol = symbol;
    searchInput.value = symbol;
    loadChart().catch(console.error);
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
      const q = searchInput.value.trim().toUpperCase();
      const match = state.instruments.find(
        (i) => i.symbol.toUpperCase().includes(q) || i.exchange_id.toUpperCase().includes(q)
      );
      if (match) {
        dropdown.classList.remove("open");
        selectSymbol(match.symbol);
      }
    }
  });
  document.addEventListener("click", (e) => {
    if (!e.target.closest(".search-wrap")) dropdown.classList.remove("open");
  });
  bingxFilter.addEventListener("change", () => renderDropdown(searchInput.value));

  document.querySelectorAll(".tf-btn").forEach((btn) => {
    btn.addEventListener("click", () => {
      document.querySelectorAll(".tf-btn").forEach((b) => b.classList.remove("active"));
      btn.classList.add("active");
      state.tf = btn.dataset.tf;
      loadChart().catch(console.error);
      loadDivergencesScanner().catch(console.error);
      loadPeakDumpScanner().catch(console.error);
    });
  });

  ["liquidity", "heatmap", "neon", "disbalance", "peak_dump", "reversal", "divergences"].forEach((key) => {
    const el = document.getElementById(`layer-${key}`);
    el.addEventListener("change", () => {
      state.layers[key] = el.checked;
      applyOverlays();
    });
  });

  document.getElementById("autoscale-btn").addEventListener("click", () => resetAutoScale(150));
  chartEl.addEventListener("dblclick", () => resetAutoScale(150));
  document.addEventListener("keydown", (e) => {
    if (document.activeElement && document.activeElement.tagName === "INPUT") return;
    if (e.key === "a" || e.key === "A" || e.key === "ф" || e.key === "Ф") {
      resetAutoScale(150);
    }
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
    if (state.instruments.length > 0 && !state.instruments.some((i) => i.symbol === state.symbol)) {
      state.symbol = state.instruments[0].symbol;
    }
    searchInput.value = state.symbol;
    await Promise.all([
      loadChart(),
      loadLiveSignals(),
      loadDivergencesScanner(),
      loadPeakDumpScanner(),
      loadReversalScanner(),
      loadTradesAndHealth(),
    ]);
  }

  init().catch((err) => {
    hud.textContent = `Init error: ${err.message}`;
    console.error(err);
  });
})();
