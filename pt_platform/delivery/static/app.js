(() => {
  const EXPECTED_API_BUILD = "canonical";
  const MOBILE_PAGE_SIZE = 20;

  const LS = {
    theme: "pt_ui_v3_theme",
    symbol: "pt_ui_v3_symbol",
    tf: "pt_ui_v3_tf",
    marketMode: "pt_ui_v3_market",
    layersFutures: "pt_ui_v4_layers_futures",
    layersSpot: "pt_ui_v3_layers_spot",
    sidebarWidth: "pt_ui_v3_sidebar_w",
    sidebarCollapsed: "pt_ui_v3_sidebar_col",
    bottomHeight: "pt_ui_v3_bottom_h",
    activeTab: "pt_ui_v3_active_tab",
    filters: "pt_ui_v3_filters",
    volumePane: "pt_ui_v3_vol_pane",
    decisionBar: "pt_ui_v3_decision_bar",
    decisionExpanded: "pt_ui_v3_decision_exp",
  };

  function lsGetJson(key, fallback) {
    try {
      const raw = localStorage.getItem(key);
      if (!raw) return fallback;
      const parsed = JSON.parse(raw);
      return parsed && typeof parsed === "object" ? parsed : fallback;
    } catch (_e) {
      return fallback;
    }
  }

  const THEMES = {
    dark: {
      layout: {
        background: { type: "solid", color: "#0b1220" },
        textColor: "#b8c6dc",
        panes: {
          separatorColor: "#1f2e4a",
          separatorHoverColor: "#14b8a6",
          enableResize: true,
        },
      },
      grid: {
        vertLines: { color: "rgba(148, 163, 184, 0.07)" },
        horzLines: { color: "rgba(148, 163, 184, 0.07)" },
      },
      borderColor: "#1f2e4a",
      // Turquoise bull & Coral bear — both >= 4.65:1 contrast against white axis labels
      upColor: "#0d8374",
      downColor: "#d13b4c",
      wickUpColor: "#14b8a6",
      wickDownColor: "#f43f5e",
      borderUpColor: "#0d8374",
      borderDownColor: "#d13b4c",
    },
    light: {
      layout: {
        background: { type: "solid", color: "#ffffff" },
        textColor: "#334155",
        panes: {
          separatorColor: "#d8e0ec",
          separatorHoverColor: "#0d8374",
          enableResize: true,
        },
      },
      grid: {
        vertLines: { color: "rgba(15, 23, 42, 0.06)" },
        horzLines: { color: "rgba(15, 23, 42, 0.06)" },
      },
      borderColor: "#d8e0ec",
      upColor: "#0d8374",
      downColor: "#d13b4c",
      wickUpColor: "#0d8374",
      wickDownColor: "#d13b4c",
      borderUpColor: "#0d8374",
      borderDownColor: "#d13b4c",
    },
  };

  const courseDefaults = {ma200:false, ema200:false, bb:false, rsi:false, macd:false};
  const PRESETS = {
    structure: { ...courseDefaults, liquidity: true, early_pp: false, htf_1d: false, vrvp: true, heatmap: false, neon: false, disbalance: false, peak_dump: false, reversal: false, divergences: false },
    exhaustion: { ...courseDefaults, liquidity: false, early_pp: false, htf_1d: false, vrvp: false, heatmap: false, neon: false, disbalance: false, peak_dump: true, reversal: false, divergences: false },
    neon: { ...courseDefaults, liquidity: false, early_pp: false, htf_1d: false, vrvp: false, heatmap: false, neon: true, disbalance: false, peak_dump: false, reversal: false, divergences: false },
    bottom1d: { ...courseDefaults, liquidity: true, early_pp: false, htf_1d: false, vrvp: false, heatmap: false, neon: true, disbalance: false, peak_dump: false, reversal: true, divergences: false },
  };

  const ENUM_RU = {
    REGULAR_BULL: "Бычья дивергенция",
    REGULAR_BEAR: "Медвежья дивергенция",
    HIDDEN_BULL: "Скрытая бычья",
    HIDDEN_BEAR: "Скрытая медвежья",
    ABOVE_FLOOR: "Выше Macro Floor",
    NEAR_FLOOR: "У Macro Floor",
    BELOW_FLOOR: "Ниже Macro Floor",
    RECLAIM: "Возврат выше Floor",
    NEUTRAL: "Нейтрально",
    DIAMOND: "Алмаз",
    GOLDEN: "Золотой",
    SNIPER: "Снайпер",
    PEAK: "Пик (SHORT)",
    DUMP: "Дамп (LONG)",
    BASE: "База",
    MICRO_BASE: "Микро-база",
    RANGE: "Боковик",
    SETUP2_RANGE: "Сетап 2 (граница)",
    PP: "ПереПриор", PP_TRUE: "ПП", PP_EARLY: "Ранний ПП",
    PURE_BASE: "Чистая база",
    BASE_IN_BASE: "База в базе",
    BASE_ON_BASE: "База на базе",
    BASE_PLUS_BASE: "База + база",
    RANGE_BOX: "База",
    WICK_REJECTION: "Отбой фитилём", SWING_BREAK: "Слом свинга",
    CHOPPED: "Распил", INVALIDATED: "Аннулирована",
    WATCH_REACTION: "Ждём отбоя", AUTO_LIMIT: "Лимит",
    RSI_TRENDLINE_BREAK_UP: "Пробой вверх", RSI_TRENDLINE_BREAK_DOWN: "Пробой вниз",
    SIDEWAYS: "Боковое остывание", NONE: "Нет пробоя",
    ACTIVE: "Активна",
    MITIGATED: "Снята",
    TRAP: "Ловушка",
    DOUBLE_TRAP: "Ловушка ×2",
    LONG: "Лонг", SHORT: "Шорт",
    BULL: "Лонг",
    BEAR: "Шорт",
    FIRST_TOUCH: "Первое касание зоны",
    BREAKOUT_LIMIT: "Лимит у зоны",
    FRVP_POC: "POC базы", RANGE_EDGE: "Граница флэта", RANGE_BOUNDARY: "Граница базы", EARLY_PP: "Ранний ПП",
    SAME_TF_POC: "встречный POC", HTF_POC: "POC старшего ТФ",
    STRUCTURAL: "встречная зона",
    HEATMAP: "пул ликвидности",
    INTERMEDIATE: "промежуточный ориентир",
  };

  function safeFixed(val, digits = 2) {
    return Number.isFinite(val) ? val.toFixed(digits) : "—";
  }

  function trEnum(code) {
    if (!code) return "—";
    return Object.hasOwn(ENUM_RU, code) ? ENUM_RU[code] : String(code);
  }

  function translateFact(text) {
    return String(text).replace("WICK_REJECTION (WICK_REJECTION, ", "WICK_REJECTION (").split(/([A-Z][A-Z_]+)/).map(token => Object.hasOwn(ENUM_RU, token) ? ENUM_RU[token] : token).join("");
  }

  function distanceText(p) {
    return Number.isFinite(p.distance_pct)
      ? fmtNum(p.distance_pct, 2) + "%" + (Number.isFinite(p.distance_atr) ? " · " + fmtNum(p.distance_atr, 2) + " ATR" : "")
      : "—";
  }

  const savedTheme = localStorage.getItem(LS.theme) === "light" ? "light" : "dark";
  const savedVolPane = localStorage.getItem(LS.volumePane) !== "0";
  const savedDecBar = localStorage.getItem(LS.decisionBar) !== "0";
  const savedDecExpanded = localStorage.getItem(LS.decisionExpanded) === "1";
  const savedMarket = localStorage.getItem(LS.marketMode) === "spot" ? "spot" : "futures";
  const savedTf = localStorage.getItem(LS.tf) || "1h";
  const savedSym = localStorage.getItem(LS.symbol) || "BTC/USDT:USDT";
  const savedActiveTab = localStorage.getItem(LS.activeTab) || "signals";
  const savedFilters = {
    activeOnly: false, side: "ALL", grade: "ALL", bingxOnly: false, tier: "ALL", maxDistanceAtr: 5,
    ...lsGetJson(LS.filters, {}),
  };
  if (!(Number.isFinite(savedFilters.maxDistanceAtr) && savedFilters.maxDistanceAtr > 0 && savedFilters.maxDistanceAtr <= 100))
    savedFilters.maxDistanceAtr = 5;
  const savedLayersFutures = { ...PRESETS.structure, ...lsGetJson(LS.layersFutures, {}) };
  const savedLayersSpot = { ...PRESETS.bottom1d, ...lsGetJson(LS.layersSpot, {}) };

  const state = {
    symbol: savedSym,
    tf: savedMarket === "spot" ? "1d" : savedTf,
    prevFuturesTf: savedTf !== "1d" ? savedTf : "1h",
    marketMode: savedMarket,
    theme: savedTheme,
    showVolumePane: savedVolPane,
    showDecisionBar: savedDecBar,
    decisionExpanded: savedDecExpanded,
    oscHidden: false,
    fullscreen: false,
    instruments: [],
    instBySymbol: new Map(),
    kbIdx: -1,
    committed: false,
    lastBars: [],
    formingBar: null,
    hoverTime: null,
    serverOffsetMs: 0,
    decisionRetryTimer: null,
    signalsRefreshTimer: null,
    barByTime: new Map(),
    layersByMarket: {
      futures: savedLayersFutures,
      spot: savedLayersSpot,
    },
    layers: savedMarket === "spot" ? { ...savedLayersSpot } : { ...savedLayersFutures },
    lastIndicators: null,
    lastDecisionTrace: null,
    historicalPlanId: null,
    historicalBarTs: null,
    loadedLayers: new Set(),
    chartSeq: 0,
    chartAbort: null,
    decisionSeq: 0,
    decisionAbort: null,
    // Independent requestSeq & AbortController per scanner tab
    tabSeq: { signals: 0, divergences: 0, peakdump: 0, reversal: 0, zones: 0, trades: 0 },
    tabAbort: { signals: null, divergences: null, peakdump: null, reversal: null, trades: null },
    tabData: { signals: [], divergences: [], peakdump: [], reversal: [], spotPlans: null, zones: [], trades: null },
    tabMeta: { divergences: null, peakdump: null, reversal: null },
    mobileLimit: {
      signals: MOBILE_PAGE_SIZE,
      divergences: MOBILE_PAGE_SIZE,
      peakdump: MOBILE_PAGE_SIZE,
      reversal: MOBILE_PAGE_SIZE,
      zones: MOBILE_PAGE_SIZE,
      trades: MOBILE_PAGE_SIZE,
    },
    activeTab: savedActiveTab,
    sort: {
      signals: { col: "created_at_ms", dir: -1 },
      divergences: { col: "confirmed_time", dir: -1 },
      peakdump: { col: "time", dir: -1 },
      reversal: { col: "capitulation", dir: -1 },
      zones: { col: "confirmed_time", dir: -1 },
      trades: { col: "closed_at_ms", dir: -1 },
    },
    filters: savedFilters,
    livePriceLine: null,
    focusPriceLine: null,
    planLines: { planId: null, entry: null, sl: null, tp: null, tp1: null },
    expandPlanTarget: false,
    expandedFrom: "top",
    planTimelineId: null,
    lastPrice: null,
    lastPricePct24h: null,
    lastPriceTsMs: 0,
    lastRefreshedCloseKey: new Map(),
    lastHealth: null,
    lastHealthTsMs: 0,
    ws: null,
    wsRetryTimer: null,
  };

  function persistState() {
    try {
      if (state.committed) {
        localStorage.setItem(LS.symbol, state.symbol);
        localStorage.setItem(LS.tf, state.tf);
        localStorage.setItem(LS.marketMode, state.marketMode);
      }
      localStorage.setItem(LS.layersFutures, JSON.stringify(state.layersByMarket.futures));
      localStorage.setItem(LS.layersSpot, JSON.stringify(state.layersByMarket.spot));
      localStorage.setItem(LS.activeTab, state.activeTab);
      localStorage.setItem(LS.filters, JSON.stringify(state.filters));
      localStorage.setItem(LS.decisionExpanded, state.decisionExpanded ? "1" : "0");
    } catch (_e) { /* ignore quota */ }
  }

  function syncLayerCheckboxes() {
    for (const [k, v] of Object.entries(state.layers)) {
      const el = document.getElementById(`layer-${k}`);
      if (el) el.checked = Boolean(v);
    }
  }

  // Apply initial theme & options
  document.documentElement.dataset.theme = state.theme;
  const themeBtn = document.getElementById("theme-toggle");
  themeBtn.textContent = state.theme === "dark" ? "☾" : "☀";

  const chartEl = document.getElementById("chart-container");
  const t0 = THEMES[state.theme];
  const chart = LightweightCharts.createChart(chartEl, {
    autoSize: true,
    layout: t0.layout,
    grid: t0.grid,
    crosshair: { mode: LightweightCharts.CrosshairMode.Normal },
    rightPriceScale: {
      borderColor: t0.borderColor,
      autoScale: true,
      entireTextOnly: true, scaleMargins: { top: 0.13, bottom: 0.15 },
    },
    timeScale: {
      borderColor: t0.borderColor,
      timeVisible: true,
      secondsVisible: false,
      rightOffset: 10,
    },
  });

  function candleAutoscale(original) {
    const extras = [];
    const vr = chart.timeScale().getVisibleRange?.();
    const neonPts = state.layers.neon ? (state.lastIndicators?.neon_channel?.points || []) : [];
    let neon = neonPts.at(-1) || null;
    if (vr && neonPts.length) {
      neon = null;
      for (let i = neonPts.length - 1; i >= 0; i--) {
        const pt = neonPts[i];
        if (pt.time >= vr.from && pt.time <= vr.to) {
          neon = pt;
          break;
        }
      }
    }
    if (neon) extras.push(neon.lower_outer, neon.upper_outer);
    const peak = state.layers.peak_dump ? state.lastIndicators?.peak_dump : null;
    const lastClosedSec = state.lastBars.at(-1)?.time;
    if (peak && (!vr || (Number.isFinite(lastClosedSec) && lastClosedSec >= vr.from && lastClosedSec <= vr.to))) {
      extras.push(peak.interest_zone, peak.threshold_star_high);
    }
    const plan = state.planLines.planId ? state.lastDecisionTrace?.active_plan : null;
    let planInRange = true;
    if (plan && vr) {
      const step = { "1m": 60, "5m": 300, "15m": 900, "30m": 1800, "1h": 3600, "4h": 14400, "1d": 86400 }[state.tf] || 3600;
      const planStart = Math.floor((plan.strategy_bar_ts || plan.created_at_ms || 0) / 1000) || null;
      const planEnd = plan.resolved_at_ms ? Math.floor(plan.resolved_at_ms / 1000) : (state.formingBar?.time ?? lastClosedSec ?? null);
      if (planStart && planEnd) {
        planInRange = !(planEnd < vr.from - step || planStart > vr.to + step);
      }
    }
    return window.PTPrimitives.planAutoscale(original(), plan, state.expandPlanTarget, extras, { planInRange });
  }

  const candleSeries = chart.addSeries(LightweightCharts.CandlestickSeries, {
    autoscaleInfoProvider: candleAutoscale,
    upColor: t0.upColor,
    downColor: t0.downColor,
    wickUpColor: t0.wickUpColor,
    wickDownColor: t0.wickDownColor,
    borderUpColor: t0.borderUpColor,
    borderDownColor: t0.borderDownColor,
  });

  const profile = new window.PTPrimitives.VisibleVolumeProfile();
  candleSeries.attachPrimitive(profile);
  const liqPrim = new window.PTPrimitives.LiquidityDetectorPrimitive();
  const hmPrim = new window.PTPrimitives.HeatmapPrimitive();
  const divPrim = new window.PTPrimitives.DivergenceRayPrimitive();
  const neonPrim = new window.PTPrimitives.NeonChannelPrimitive();
  const pdPrim = new window.PTPrimitives.PeakDumpPrimitive();
  const revPrim = new window.PTPrimitives.ReversalOverlayPrimitive();
  const disbMarkerPrim = new window.PTPrimitives.DisbalanceMarkerPrimitive();
  candleSeries.attachPrimitive(hmPrim);
  candleSeries.attachPrimitive(divPrim);
  candleSeries.attachPrimitive(neonPrim);
  candleSeries.attachPrimitive(pdPrim);
  candleSeries.attachPrimitive(revPrim);
  candleSeries.attachPrimitive(disbMarkerPrim);
  candleSeries.attachPrimitive(liqPrim);

  const edgeButtons = {};
  for (const side of ["top", "bottom"]) {
    const button = document.createElement("button");
    button.type = "button";
    button.className = "plan-target-edge";
    button.hidden = true;
    button.addEventListener("click", () => {
      state.expandedFrom = side;
      state.expandPlanTarget = !state.expandPlanTarget;
      candleSeries.applyOptions({autoscaleInfoProvider: candleAutoscale});
      chart.priceScale("right").setAutoScale(true);
      syncPlanOverlay();
    });
    edgeButtons[side] = button;
    chartEl.parentElement.appendChild(button);
  }

  function setTargetEdgeBadge(badges, paneHeight) {
    const expanded = state.expandPlanTarget && state.planLines.planId;
    for (const [side, button] of Object.entries(edgeButtons)) {
      const label = expanded ? (side === (state.expandedFrom || "top") ? "По свечам" : "") : badges?.[side];
      button.hidden = !label;
      if (!label) continue;
      const text = expanded ? label : label + "\nВписать план целиком";
      if (button.textContent !== text) button.textContent = text;
      button.style.top = (side === "bottom" ? paneHeight - 4 : 4) + "px";
      button.style.transform = side === "bottom" ? "translateY(-100%)" : "";
    }
  }
  const planOverlay = new window.PTPrimitives.PlanOverlayPrimitive(setTargetEdgeBadge);

  candleSeries.attachPrimitive(planOverlay);

  function syncPlanOverlay() {
    const trace = state.lastDecisionTrace;
    const plan = state.planLines.planId && trace?.active_plan;
    const step = {"1m":60,"5m":300,"15m":900,"30m":1800,"1h":3600,"4h":14400,"1d":86400}[state.tf] || 3600;
    const bars = state.formingBar ? [...state.lastBars, state.formingBar] : state.lastBars;
    const events = window.PTPrimitives.planEvents(plan,bars,step);
    planOverlay.setData(plan || null,events,trace?.target_zone || plan?.target_zone || null);
  }

  function fitPlanTimeline() {
    const p = state.lastDecisionTrace?.active_plan;
    if (!state.committed || !state.historicalPlanId || p?.plan_id !== state.historicalPlanId ||
        state.planTimelineId === p.plan_id || !state.lastBars.length) return;
    const step = {"15m":900,"1h":3600,"4h":14400,"1d":86400}[state.tf] || 3600;
    const bars = state.formingBar ? [...state.lastBars, state.formingBar] : state.lastBars;
    const events = window.PTPrimitives.planEvents(p,bars,step);
    const start = Math.floor((p.strategy_bar_ts || p.created_at_ms)/1000);
    const timeline = [start,...events.map(e=>e.time)];
    const indices = timeline.map(t=>bars.findIndex(b=>b.time===t)).filter(i=>i>=0);
    if (!indices.length) return;
    state.planTimelineId=p.plan_id;
    const a=Math.min(...indices), b=Math.max(...indices);
    const margin=Math.max(10,Math.ceil((90-(b-a))/2));
    // Shared scale may contain earlier timestamps from overlay/pane series.
    // Use actual candle time, not the index in the candles array.
    const from=bars[Math.max(0,a-margin)].time;
    const to=bars[Math.min(bars.length-1,b+margin)].time;
    if (from < to) chart.timeScale().setVisibleRange({from,to});
    else chart.timeScale().fitContent();
    chart.priceScale("right").setAutoScale(true);
    const missing = (!state.barByTime.has(start) && state.formingBar?.time !== start) ||
      ((p.filled_bar_ts != null || p.filled_at_ms != null) && !events.some(e=>e.label==="IN")) ||
      (p.tp1_hit_at_ms != null && !events.some(e=>e.label==="TP1")) ||
      (p.resolved_at_ms != null && ["HIT_SL","HIT_TP"].includes(p.outcome_status) && !events.some(e=>e.label.startsWith("SL")||e.label.startsWith("TP ✓")));
    document.getElementById("history-missing").hidden = !missing;
  }

  const neonLabels = [];
  function setNeonLabels(point) {
    while (neonLabels.length) candleSeries.removePriceLine(neonLabels.pop());
    if (!point) return;
    for (const [price, color] of [[point.upper_inner, "#8758d4"], [point.mid, "#64748b"], [point.lower_inner, "#0d9488"]]) {
      neonLabels.push(candleSeries.createPriceLine({price, color, lineVisible: false, axisLabelVisible: true, title: ""}));
    }
  }
  let volSeries = null;
  let disbSeries = null;
  let capAreaSeries = null;
  let capEmaSeries = null;
  let panesSig = "";

  const courseSeries = {};
  function createCourseSeries() {
    const line = (color, pane = 0, options = {}) => chart.addSeries(LightweightCharts.LineSeries, {
      color, lineWidth: 1, priceLineVisible: false, lastValueVisible: false,
      crosshairMarkerVisible: false, ...options,
    }, pane);
    courseSeries.ma200 = line("#f59e0b");
    courseSeries.ema200 = line("#06b6d4");
    courseSeries.bb_upper = line("#8b5cf6");
    courseSeries.bb_lower = line("#8b5cf6");
    courseSeries.rsi = line("#a78bfa", 4, {
      title:"RSI 14", lastValueVisible:true, lineWidth:2,
      autoscaleInfoProvider: () => ({priceRange:{minValue:0, maxValue:100}}),
    });
    for (const price of [30,70]) {
      courseSeries.rsi.createPriceLine({price, color:"#64748b", lineWidth:1, lineStyle:2, axisLabelVisible:false});
    }
    courseSeries.rsi_trend = line("#f59e0b", 4, {lineWidth:2});
    courseSeries.histogram = chart.addSeries(LightweightCharts.HistogramSeries, {
      priceLineVisible:false, lastValueVisible:false,
    }, 5);
    courseSeries.macd = line("#38bdf8", 5, {title:"MACD", lastValueVisible:true, lineWidth:2});
    courseSeries.signal = line("#f59e0b", 5);
    configureSubPaneScale(4);
    configureSubPaneScale(5);
  }

  function applyCourseLayers(course) {
    const precision = state.instBySymbol.get(state.symbol)?.price_precision ?? 4;
    const group = {bb_upper:"bb", bb_lower:"bb", rsi_trend:"rsi", signal:"macd", histogram:"macd"};
    for (const [key, series] of Object.entries(courseSeries)) {
      const layer = group[key] || key;
      const values = state.layers[layer] && course?.[key];
      const points = [];
      if (values) {
        if (layer !== "rsi") {
          series.applyOptions({priceFormat:calcPriceFormat(precision + (layer === "macd" ? 2 : 0))});
        }
        values.forEach((value, i) => {
          if (!Number.isFinite(value)) return;
          const point = {time:course.time[i], value};
          if (key === "histogram") point.color = value >= 0 ? "#0d9488" : "#dc5262";
          // A native line would otherwise connect distinct runs across missing confirmations.
          if (key === "rsi_trend" && !Number.isFinite(values[i+1])) point.color = "transparent";
          points.push(point);
        });
      }
      series.setData(points);
    }
  }

  function configureSubPaneScale(paneIdx) {
    // A small volume pane needs the full height for at least two readable ticks.
    const margins = [{}, { top: 0.18, bottom: 0.18 }, { top: 0.13, bottom: 0.13 }, { top: 0.2, bottom: 0.2 }];
    chart.priceScale("right", paneIdx).applyOptions({
      borderColor: THEMES[state.theme].borderColor,
      entireTextOnly: true,
      tickMarkDensity: paneIdx === 1 ? 1.5 : 2.5,
      ensureEdgeTickMarksVisible: paneIdx === 1,
      scaleMargins: margins[paneIdx] || {top:0.12, bottom:0.12},
    });
  }

  function ensureSubPanes() {
    const showDisb = state.layers.disbalance;
    const showRev = state.layers.reversal && state.marketMode === "spot";
    const showVol = state.showVolumePane;
    if (!volSeries) {
      let nextPane = 1;
      volSeries = chart.addSeries(
        LightweightCharts.HistogramSeries,
        {
          priceFormat: { type: "custom", minMove: 1, formatter: compactVolume,
            tickmarksFormatter: ticks => ticks.map(v => v < 0 ? "" : compactVolume(v)) },
          autoscaleInfoProvider: base => {
            const info = base();
            if (info?.priceRange) info.priceRange.minValue = 0;
            return info;
          },
          priceLineVisible: false,
          lastValueVisible: false,
        },
        nextPane
      );
      configureSubPaneScale(nextPane);
      nextPane += 1;
      disbSeries = chart.addSeries(
        LightweightCharts.HistogramSeries,
        {
          priceFormat: { type: "custom", minMove: 0.1, formatter: v => v.toFixed(1),
            tickmarksFormatter: ticks => ticks.map(() => "") },
          priceLineVisible: false,
          lastValueVisible: true,
          autoscaleInfoProvider: () => ({ priceRange: { minValue: -100, maxValue: 100 } }),
        },
        nextPane
      );
      disbSeries.createPriceLine({ price: 55, color: "rgba(209,59,76,0.5)", lineWidth: 1, lineStyle: 2, axisLabelVisible: false });
      disbSeries.createPriceLine({ price: -55, color: "rgba(13,131,116,0.5)", lineWidth: 1, lineStyle: 2, axisLabelVisible: false });
      disbSeries.createPriceLine({ price: 0, color: "#475569", lineWidth: 1, lineStyle: 0, axisLabelVisible: true });
      configureSubPaneScale(nextPane);
      nextPane += 1;
      capAreaSeries = chart.addSeries(
        LightweightCharts.AreaSeries,
        {
          title: "Капитуляция",
          lineColor: "#0d8374",
          topColor: "rgba(13,131,116,0.32)",
          bottomColor: "rgba(13,131,116,0.02)",
          lineWidth: 1.5,
          autoscaleInfoProvider: () => ({ priceRange: { minValue: 0, maxValue: 100 } }),
        },
        nextPane
      );
      capEmaSeries = chart.addSeries(
        LightweightCharts.LineSeries,
        { title: "EMA14", color: "#a78bfa", lineWidth: 1.4 },
        nextPane
      );
      configureSubPaneScale(nextPane);
    }

    if (!courseSeries.rsi) createCourseSeries();
    const visible = [true, showVol, showDisb, showRev, state.layers.rsi, state.layers.macd];
    const sig = visible.join() + state.oscHidden;
    if (sig === panesSig) return;
    panesSig = sig;
    chart.panes().forEach((pane, i) => {
      if (i) pane.setVisible(!state.oscHidden && visible[i]);
      pane.setStretchFactor(i === 0 ? 4.8 : i === 1 ? 1.35 : 1.45);
    });
  }

  // DOM refs
  const searchInput = document.getElementById("symbol-search");
  const dropdown = document.getElementById("symbol-dropdown");
  const bingxFilter = document.getElementById("bingx-only");
  const collectorPill = document.getElementById("collector-pill");
  const executorPill = document.getElementById("executor-pill");
  const macroPill = document.getElementById("macro-pill");
  const chartTitleEl = document.getElementById("chart-title");
  const chartBingxEl = document.getElementById("chart-bingx-badge");
  const chartCountdown = document.getElementById("chart-countdown");
  const chartLiveBadge = document.getElementById("chart-live-badge");
  const chartAgeEl = document.getElementById("chart-age");
  const chartLivePriceEl = document.getElementById("chart-live-price");
  const chartChangeEl = document.getElementById("chart-change-24h");
  const crosshairHud = document.getElementById("crosshair-hud");

  // Formatters
  function signalPrice(symbol, value) {
    return fmtNum(value, state.instBySymbol.get(symbol)?.price_precision);
  }

  function planPrices(plan) {
    const digits = plan.price_precision ?? state.instBySymbol.get(plan.symbol)?.price_precision ?? 8;
    const entry = fmtNum(plan.entry_price, digits);
    const sl = fmtNum(plan.sl_price, digits);
    const stopPct = 100 * Math.abs(Number(entry) - Number(sl)) / Number(entry);
    return {entry, sl, stopPct: fmtNum(stopPct, 2)};
  }

  function fmtNum(v, prec = null) {
    if (v === null || v === undefined || !Number.isFinite(Number(v))) return "—";
    const n = Number(v);
    if (prec !== null) return n.toFixed(Math.min(Math.max(prec, 0), 100));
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

  function compactVolume(value) {
    return value === 0 ? "0" : fmtCompactUsd(value).replace("$", "");
  }

  function fmtCompactUsd(v) {
    if (v === null || v === undefined || !Number.isFinite(Number(v)) || Number(v) <= 0) return "—";
    const n = Number(v);
    if (n >= 1e9) return `$${(n / 1e9).toFixed(2)}B`;
    if (n >= 1e6) return `$${(n / 1e6).toFixed(1)}M`;
    if (n >= 1e3) return `$${(n / 1e3).toFixed(1)}K`;
    return `$${n.toFixed(0)}`;
  }

  function fmtAge(ms) {
    if (!Number.isFinite(ms)) return "—";
    if (ms <= 0) return "0s";
    const s = Math.floor(ms / 1000);
    if (s < 60) return `${s}s`;
    const m = Math.floor(s / 60);
    if (m < 60) return `${m}м ${s % 60}s`;
    const h = Math.floor(m / 60);
    return `${h}ч ${m % 60}м`;
  }

  function fmtTs(sec) {
    if (!Number.isFinite(sec) || sec <= 0) return "—";
    const date = new Date(sec * 1000);
    if (!Number.isFinite(date.getTime())) return "—";
    return date.toISOString().slice(0, 16).replace("T", " ");
  }

  function shortTicker(sym) {
    const inst = state.instBySymbol.get(sym);
    if (inst) return inst.exchange_id;
    return String(sym || "").replace("/USDT:USDT", "USDT").replace("/", "");
  }

  function isBingxSymbol(sym) {
    const inst = state.instBySymbol.get(sym);
    return Boolean(inst && (inst.tradable_on_bingx === true || inst.tradable_on_bingx_live === true));
  }

  function planBadge(plan) {
    if (plan.meta?.policy_version !== "profile-2026" && (!plan.execution_status || plan.execution_status === "UNAVAILABLE")) {
      return '<span class="badge">Архив</span>';
    }
    return window.PTSignalStats.badge(plan.outcome_status, plan.outcome_r, plan.outcome_tp1_hit, Boolean(plan.same_bar_conflict));
  }

  function signalSetup(plan) {
    const m = plan.meta;
    return m?.structure_type || m?.setup_type || m?.structure || m?.kind || m?.entry_origin || m?.trigger_type || plan.reason;
  }

  function formatPlanDescription(plan) {
    if (!plan) return "—";
    const meta = plan.meta && typeof plan.meta === "object" ? plan.meta : {};
    if (meta.trigger_type || meta.kind || meta.grade) {
      const parts = [];
      if (meta.setup_class && !meta.entry_mode) parts.push(trEnum(meta.setup_class));
      if (meta.entry_origin || meta.trigger_type) parts.push(trEnum(meta.entry_origin || meta.trigger_type));
      if (meta.kind && meta.kind !== meta.entry_origin) parts.push(trEnum(signalSetup(plan)));
      if (meta.state && meta.state !== "ACTIVE" && meta.state !== signalSetup(plan)) parts.push(trEnum(meta.state));
      if (meta.grade) parts.push(`Peak&Dump ${trEnum(meta.grade)}`);
      if (meta.tp_source) parts.push(`цель: ${trEnum(meta.tp_source)} ${meta.target_tf || ""}`);
      if (Number.isFinite(Number(meta.net_rr))) {
        parts.push(`R:R ${Number(meta.net_rr).toFixed(2).replace(".", ",")}`);
      }
      if (parts.length > 0) return parts.join(" · ");
    }
    return plan.reason ? String(plan.reason) : "—";
  }

  function clearPlanLines() {
    for (const k of ["entry", "sl", "tp", "tp1"]) {
      if (state.planLines[k]) {
        try { candleSeries.removePriceLine(state.planLines[k]); } catch (_e) { /* ignore */ }
        state.planLines[k] = null;
      }
    }
    state.planLines.planId = null;
    state.expandPlanTarget = false;
    planOverlay.setData(null, [], null);
    updateReservedLabelPrices();
  }

  function syncPlanPriceLines(plan, planStatus) {
    if (!plan || (planStatus === "ARCHIVED" && !state.historicalPlanId) || !Number.isFinite(plan.entry_price) || state.marketMode !== "futures") {
      clearPlanLines();
      return;
    }
    const suffix = {HIT_SL:" · SL -1.0R", HIT_TP:" · TP" + (Number.isFinite(plan.outcome_r) ? " +" + plan.outcome_r.toFixed(1) + "R" : ""), CANCELLED_BEFORE_FILL:" · отменён", ACTIVE:" · в работе", PENDING:" · ждёт"}[planStatus] || "";
    const specs = [
      { key: "entry", price: plan.entry_price, color: "#38bdf8", title: `Entry ${trEnum(plan.direction)}${suffix}`, style: LightweightCharts.LineStyle.Solid },
      { key: "sl", price: plan.sl_price, color: "#ef4444", title: "SL", style: LightweightCharts.LineStyle.Dashed },
      { key: "tp", price: plan.tp_price, color: "#14b8a6", title: "TP", style: LightweightCharts.LineStyle.Dashed },
    ];
    if (Number.isFinite(plan.meta?.tp1_price)) {
      specs.push({ key: "tp1", price: plan.meta.tp1_price, title: "TP1", color: "#2dd4bf", style: LightweightCharts.LineStyle.Dotted });
    }
    if (state.planLines.planId === plan.plan_id && state.planLines.entry) {
      for (const s of specs) {
        if (state.planLines[s.key]) {
          state.planLines[s.key].applyOptions({ price: s.price, title: s.title });
        }
      }
    } else {
      clearPlanLines();
      state.planLines.planId = plan.plan_id;
      chart.priceScale("right").setAutoScale(true);
      for (const s of specs) {
        state.planLines[s.key] = candleSeries.createPriceLine({
          price: s.price,
          color: s.color,
          lineWidth: 1,
          lineStyle: s.style,
          axisLabelVisible: true,
          title: s.title,
        });
      }
    }
    candleSeries.applyOptions({autoscaleInfoProvider: candleAutoscale});
    syncPlanOverlay();
    updateReservedLabelPrices();
  }

  function updateReservedLabelPrices() {
    const prices = [];
    const last = state.marketMode === "spot" ? state.formingBar?.close : state.lastPrice || state.formingBar?.close;
    if (last) prices.push(last);
    const trace = state.lastDecisionTrace;
    if (trace && trace.active_plan && state.planLines.planId) {
      if (Number.isFinite(trace.active_plan.meta?.tp1_price)) prices.push(trace.active_plan.meta.tp1_price);
      prices.push(trace.active_plan.entry_price, trace.active_plan.sl_price, trace.active_plan.tp_price);
    }
    if (pdPrim && typeof pdPrim.setReservedPrices === "function") {
      pdPrim.setReservedPrices(prices);
    }
  }

  function fmtTimeRangeUtc(openSec, closeSec) {
    if (!Number.isFinite(openSec) || openSec <= 0) return "—";
    const oIso = new Date(openSec * 1000).toISOString();
    const datePart = oIso.slice(0, 10);
    const oHm = oIso.slice(11, 16);
    if (!Number.isFinite(closeSec) || closeSec <= openSec) return `${datePart} ${oHm} UTC`;
    const cHm = new Date((closeSec + 1) * 1000).toISOString().slice(11, 16);
    return `${datePart} ${oHm}–${cHm} UTC`;
  }

  function escapeHtml(s) {
    return String(s).replaceAll("&", "&amp;").replaceAll("<", "&lt;")
      .replaceAll(">", "&gt;").replaceAll('"', "&quot;").replaceAll("'", "&#39;");
  }

  function tickerHtml(sym) {
    const inst = state.instBySymbol.get(sym);
    const label = shortTicker(sym);
    const badge = inst && inst.tradable_on_bingx ? '<span class="badge-bingx">BingX</span>' : "";
    return `<strong>${escapeHtml(label)}</strong>${badge}`;
  }

  function calcPriceFormat(precision) {
    return { type: "price", precision, minMove: 10 ** -precision };
  }

  function resetAutoScale(visibleBars = 150) {
    const rightScale = chart.priceScale("right");
    if (rightScale.setAutoScale) rightScale.setAutoScale(true);
    rightScale.applyOptions({ autoScale: true, entireTextOnly: true, scaleMargins: { top: 0.13, bottom: 0.15 } });
    const n = state.lastBars.length;
    if (n > 0) {
      const from = Math.max(0, n - visibleBars);
      // Reserve enough canvas for the price-line clock even on a narrow pane.
      const width = Math.max(240, chart.timeScale().width());
      const labelWidth = state.tf === "4h" || state.tf === "1d" ? 110 : 90;
      const margin = Math.max(10, Math.ceil((n - from) * labelWidth / (width - labelWidth)));
      chart.timeScale().setVisibleLogicalRange({ from, to: n + margin });
    } else {
      chart.timeScale().fitContent();
    }
  }

  function centerOnTime(timeSec, highlightPrice = null) {
    if (!timeSec || state.lastBars.length === 0) return;
    let bestIdx = -1;
    let bestDiff = Infinity;
    for (let i = 0; i < state.lastBars.length; i++) {
      const diff = Math.abs(state.lastBars[i].time - timeSec);
      if (diff < bestDiff) {
        bestDiff = diff;
        bestIdx = i;
      }
    }
    if (bestIdx >= 0) {
      const from = Math.max(0, bestIdx - 45);
      const to = Math.min(state.lastBars.length + 10, bestIdx + 45);
      chart.timeScale().setVisibleLogicalRange({ from, to });
    }
    if (highlightPrice && Number.isFinite(highlightPrice)) {
      if (state.focusPriceLine) {
        try { candleSeries.removePriceLine(state.focusPriceLine); } catch (_e) { /* ignore */ }
      }
      state.focusPriceLine = candleSeries.createPriceLine({
        price: highlightPrice,
        color: "#f59e0b",
        lineWidth: 1,
        lineStyle: LightweightCharts.LineStyle.Dashed,
        axisLabelVisible: true,
        title: "Зона",
      });
      setTimeout(() => {
        if (state.focusPriceLine) {
          try { candleSeries.removePriceLine(state.focusPriceLine); } catch (_e) { /* ignore */ }
          state.focusPriceLine = null;
        }
      }, 4500);
    }
  }

  async function apiJson(url, opts) {
    const res = await fetch(url, opts);
    if (!res.ok) {
      const err = new Error(`HTTP ${res.status}`);
      err.status = res.status;
      throw err;
    }
    return res.json();
  }

  function enabledLayersList() {
    return Object.entries(state.layers).filter(([k, v]) => k !== "vrvp" && k !== "early_pp" && v).map(([k]) => k);
  }

  // Smart Search with exact match priority & keyboard navigation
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
      state.kbIdx = -1;
      dropdown.innerHTML = '<div class="symbol-empty">Ничего не найдено</div>';
      return;
    }
    if (state.kbIdx >= filtered.length) state.kbIdx = 0;
    filtered.forEach((item, idx) => {
      const row = document.createElement("div");
      row.className = "symbol-item" + (idx === state.kbIdx ? " kb-active" : "");
      row.dataset.symbol = item.symbol;
      const pct = Number.isFinite(item.price_change_pct_24h) ? item.price_change_pct_24h : null;
      const pctTxt = pct !== null ? `${pct >= 0 ? "+" : ""}${pct.toFixed(2)}%` : "";
      const pctCls = pct !== null && pct >= 0 ? "tag-bull" : "tag-bear";
      row.innerHTML = `
        <span><strong>${escapeHtml(item.exchange_id)}</strong>${item.tradable_on_bingx ? '<span class="badge-bingx">BingX</span>' : ""}</span>
        <span class="tnum ${pctCls}">${escapeHtml(item.last_price ? fmtNum(item.last_price, item.price_precision) : "")} ${escapeHtml(pctTxt)}</span>
      `;
      row.addEventListener("mousedown", (e) => {
        e.preventDefault();
        dropdown.classList.remove("open");
        selectView({ symbol: item.symbol });
      });
      dropdown.appendChild(row);
    });
  }

  function updateKbHighlight() {
    const items = dropdown.querySelectorAll(".symbol-item");
    items.forEach((el, i) => {
      el.classList.toggle("kb-active", i === state.kbIdx);
      if (i === state.kbIdx) el.scrollIntoView({ block: "nearest" });
    });
  }

  // Unified LIVE freshness coloring (<15s green, 15-60s yellow, >60s STALE)
  function applyLiveFreshness(ageMs) {
    if (state.marketMode !== "futures" || !state.lastPriceTsMs) return;
    chartAgeEl.textContent = fmtAge(ageMs);
    chartLiveBadge.classList.remove("stale", "warn");
    if (ageMs > 60_000) {
      chartLiveBadge.classList.add("stale");
      chartLiveBadge.innerHTML = '<span class="dot dot-off"></span> STALE';
    } else if (ageMs >= 15_000) {
      chartLiveBadge.classList.add("warn");
      chartLiveBadge.innerHTML = '<span class="dot dot-warn"></span> LIVE';
    } else {
      chartLiveBadge.innerHTML = '<span class="dot dot-live"></span> LIVE';
    }
  }

  function showChartEmptyState(title, sub, { showFuturesBtn = false, retryFn = null } = {}) {
    const el = document.getElementById("chart-empty-state");
    if (!el) return;
    el.innerHTML = `
      <div class="chart-empty-title">${escapeHtml(title)}</div>
      <div class="chart-empty-sub">${escapeHtml(sub)}</div>
      <div class="chart-empty-actions"></div>
    `;
    const actions = el.querySelector(".chart-empty-actions");
    if (showFuturesBtn) {
      const btn = document.createElement("button");
      btn.type = "button";
      btn.className = "ghost-btn";
      btn.textContent = "Открыть на Futures";
      btn.addEventListener("click", () => selectView({ tf: state.prevFuturesTf || "1h", market: "futures" }));
      actions.appendChild(btn);
    }
    if (retryFn) {
      const btn = document.createElement("button");
      btn.type = "button";
      btn.className = "ghost-btn";
      btn.textContent = "Повторить";
      btn.addEventListener("click", () => retryFn());
      actions.appendChild(btn);
    }
    el.style.display = "flex";
  }

  function hideChartEmptyState() {
    const el = document.getElementById("chart-empty-state");
    if (el) el.style.display = "none";
  }

  function clearChartScene() {
    state.committed = false;
    state.lastDecisionTrace = null;
    liqPrim.setRange(null);
    document.getElementById("decision-hist-banner").style.display = "none";
    document.getElementById("decision-bar-ts").textContent = "—";
    clearTimeout(state.decisionRetryTimer);
    state.decisionAbort?.abort();
    state.decisionSeq++;
    document.getElementById("market-state-body").textContent = "—";
    profile.setData([]);
    state.tabData.zones = [];
    renderZonesTab();
    state.formingBar = null;
    state.hoverTime = null;
    chartCountdown.textContent = "";
    state.lastBars = [];
    state.barByTime = new Map();
    state.lastIndicators = null;
    state.loadedLayers = new Set();
    candleSeries.setData([]);
    if (volSeries) volSeries.setData([]);
    if (disbSeries) disbSeries.setData([]);
    applyCourseLayers(null);
    if (capAreaSeries) capAreaSeries.setData([]);
    if (capEmaSeries) capEmaSeries.setData([]);
    liqPrim.setData([], false, [], false);
    hmPrim.setData([], false);
    divPrim.setData([], false);
    neonPrim.setData([], false);
    setNeonLabels(null);
    pdPrim.setData(null, false);
    revPrim.setData([], false);
    disbMarkerPrim.setData([], false);
    clearPlanLines();
    clearLivePriceState();
    chartLivePriceEl.textContent = "—";
    chartChangeEl.textContent = "";
    const nzList = document.getElementById("nearest-zones-list");
    if (nzList) nzList.innerHTML = '<div class="empty-muted">Нет данных по зонам</div>';
    const nzCnt = document.getElementById("nearest-zones-cnt");
    if (nzCnt) nzCnt.textContent = "0";
    const tabZonesCnt = document.getElementById("cnt-zones");
    if (tabZonesCnt) tabZonesCnt.textContent = "0";
  }

  // Chart Header & Crosshair HUD
  function updateChartHeader() {
    const inst = state.instBySymbol.get(state.symbol);
    const tfLbl = state.tf === "1d" ? "1D" : state.tf;
    const mktLbl = state.marketMode === "spot" ? "BINANCE SPOT" : "BINANCE FUTURES";
    chartTitleEl.textContent = `${shortTicker(state.symbol)} · ${tfLbl} · ${mktLbl}`;
    chartBingxEl.style.display =
      state.marketMode === "futures" && isBingxSymbol(state.symbol)
        ? "inline-block"
        : "none";
    chartBingxEl.textContent = "BingX LIVE";

    const closeP = state.lastBars.length ? state.lastBars[state.lastBars.length - 1].close : null;
    const prec = inst ? inst.price_precision : null;
    if (state.lastPrice !== null && state.lastPrice > 0 && state.marketMode === "futures") {
      chartLivePriceEl.textContent = fmtNum(state.lastPrice, prec);
      chartLivePriceEl.title = closeP ? `Last (Close: ${fmtNum(closeP, prec)})` : "Last";
      const ageMs = state.lastPriceTsMs > 0 ? Math.max(0, Date.now() + state.serverOffsetMs - state.lastPriceTsMs) : Infinity;
      applyLiveFreshness(ageMs);
    } else if (state.formingBar) {
      chartLivePriceEl.textContent = fmtNum(state.formingBar.close, prec);
      chartLivePriceEl.title = "Цена формирующейся свечи";
      chartLiveBadge.classList.remove("stale", "warn");
      chartLiveBadge.innerHTML = state.marketMode === "spot"
        ? '<span class="dot dot-muted"></span> SPOT 1D'
        : '<span class="dot dot-muted"></span> KLINE';
      chartAgeEl.textContent = "";
    } else if (closeP !== null) {
      chartLivePriceEl.textContent = `C ${fmtNum(closeP, prec)}`;
      chartLivePriceEl.title = "Цена закрытия последнего бара";
      chartLiveBadge.classList.remove("stale", "warn");
      chartLiveBadge.innerHTML = state.marketMode === "spot"
        ? '<span class="dot dot-muted"></span> SPOT 1D'
        : '<span class="dot dot-muted"></span> CLOSE';
      chartAgeEl.textContent = "—";
    } else {
      chartLivePriceEl.textContent = "—";
      chartAgeEl.textContent = "—";
      chartLiveBadge.classList.remove("stale", "warn");
      chartLiveBadge.innerHTML = state.marketMode === "spot"
        ? '<span class="dot dot-muted"></span> SPOT 1D'
        : '<span class="dot dot-muted"></span> —';
    }
    // Never show Futures 24h % on Spot 1D
    const pct = state.marketMode === "futures"
      ? state.lastPricePct24h
      : null;
    if (pct !== null && pct !== undefined && state.lastBars.length > 0) {
      chartChangeEl.textContent = `${pct >= 0 ? "+" : ""}${pct.toFixed(2)}%`;
      chartChangeEl.className = "live-change " + (pct >= 0 ? "tag-bull" : "tag-bear");
    } else {
      chartChangeEl.textContent = "";
    }
  }

  function renderCrosshairHud(bar) {
    if (!bar) return;
    const parts = [
      `O ${signalPrice(state.symbol, bar.open)}`,
      `H ${signalPrice(state.symbol, bar.high)}`,
      `L ${signalPrice(state.symbol, bar.low)}`,
      `C ${signalPrice(state.symbol, bar.close)}`,
      bar.provisional ? "V —" : `V ${compactVolume(bar.volume)}`,
    ];
    if (bar === state.formingBar) parts.unshift(bar.provisional ? "Ожидание тика" : "Формируется");
    const ind = state.lastIndicators;
    if (ind && bar !== state.formingBar) {
      if (state.layers.disbalance && ind.disbalance) {
        const pt = ind.disbalance.points.find((p) => p.time === bar.time);
        if (pt) parts.push(`Disb ${pt.score >= 0 ? "+" : ""}${pt.score.toFixed(1)}`);
      }
      if (state.layers.neon && ind.neon_channel) {
        const pt = ind.neon_channel.points.find((p) => p.time === bar.time);
        if (pt) parts.push(`Neon ${signalPrice(state.symbol, pt.lower_inner)}–${signalPrice(state.symbol, pt.upper_inner)}`);
      }
      if (state.layers.reversal && ind.reversal) {
        const pt = ind.reversal.points.find((p) => p.time === bar.time);
        if (pt) parts.push(`Floor ${signalPrice(state.symbol, pt.macro_floor)} · Cap ${pt.capitulation.toFixed(1)}`);
      }
    }
    crosshairHud.textContent = parts.join("  ·  ");
  }

  function refreshHud() {
    renderCrosshairHud(state.barByTime.get(state.hoverTime) || state.formingBar || state.lastBars.at(-1));
  }

  chart.subscribeCrosshairMove((param) => {
    state.hoverTime = param?.time ?? null;
    refreshHud();
  });

  // DecisionTrace Explainability Panel + Market State Card
  function setDecisionLoading() {
    const decBar = document.getElementById("decision-bar");
    const verdictEl = document.getElementById("decision-verdict");
    const mobVerdictEl = document.getElementById("decision-mobile-verdict");
    const factsEl = document.getElementById("decision-facts");
    const reasonsEl = document.getElementById("decision-reasons");
    decBar.classList.remove("state-error");
    verdictEl.className = "verdict-badge verdict-watch";
    verdictEl.textContent = "Загрузка…";
    mobVerdictEl.className = "verdict-badge verdict-watch";
    mobVerdictEl.textContent = "Загрузка…";
    factsEl.innerHTML = '<span class="fact-chip">Загрузка данных коллектора…</span>';
    reasonsEl.innerHTML = '<div class="reason-row">Получение вердикта по свече…</div>';
  }

  function setDecisionError(errMsg, retryFn) {
    state.lastDecisionTrace = null;
    liqPrim.setRange(null);
    clearPlanLines();
    const decBar = document.getElementById("decision-bar");
    const factsEl = document.getElementById("decision-facts");
    const verdictEl = document.getElementById("decision-verdict");
    const mobVerdictEl = document.getElementById("decision-mobile-verdict");
    const reasonsEl = document.getElementById("decision-reasons");
    decBar.classList.add("state-error");
    document.getElementById("decision-bar-ts").textContent = "Ошибка";
    verdictEl.className = "verdict-badge verdict-error";
    verdictEl.textContent = "Анализ недоступен";
    mobVerdictEl.className = "verdict-badge verdict-error";
    mobVerdictEl.textContent = "Анализ недоступен";
    factsEl.innerHTML = `<span class="fact-chip tone-bear">Не удалось загрузить анализ (${escapeHtml(errMsg)})</span>`;
    reasonsEl.innerHTML = "";
    const row = document.createElement("div");
    row.className = "reason-row";
    row.innerHTML = '<span class="tag-bear">Сервер не вернул подтверждённый вердикт.</span> ';
    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = "ghost-btn-sm";
    btn.textContent = "Повторить";
    btn.addEventListener("click", () => retryFn());
    row.appendChild(btn);
    reasonsEl.appendChild(row);
  }

  function renderBarTime(trace) {
    const archived = trace.mode === "historical";
    const range = fmtTimeRangeUtc(trace.bar_time, trace.bar_close_time);
    const el = document.getElementById("decision-bar-ts");
    if (trace.tf === "1d" && trace.bar_time) {
      el.title = range.slice(0, 10) + " UTC";
      el.textContent = (archived ? "Архив · " : "") + "Закрытая свеча " + el.title;
      return;
    }
    el.title = range;
    el.textContent = (archived ? "Архив · " + range.slice(0, 10) + " · " : "") +
      "Закрытая свеча " + range.slice(11);
  }

  function renderTraceFactors(container, metrics, facts = null) {
    if (!metrics) return;
    function chip(label, value) {
      const el = document.createElement("span");
      el.className = "fact-chip trace-factor";
      el.textContent = label + " · " + value;
      container.appendChild(el);
    }
    function rsiBreakText(tl) {
      if (tl.is_flat_cooling) return "Боковое остывание";
      if (tl.break_side === "UP") return "Пробой вверх";
      if (tl.break_side === "DOWN") return "Пробой вниз";
      return "Нет пробоя";
    }
    function appendRsiChip(summary, tl) {
      if (!tl || !tl.touches || tl.line_value == null) {
        chip(summary, "без трендовой");
        return;
      }
      chip(summary, `линия ${fmtNum(tl.line_value, 2)} · касаний ${tl.touches} · ${rsiBreakText(tl)}`);
    }
    const hasRsiFact = Array.isArray(facts) && facts.some((f) => f && f.module === "RSI(14)");
    if (!hasRsiFact && Number.isFinite(metrics.rsi)) {
      appendRsiChip("RSI(14) " + fmtNum(metrics.rsi, 2), metrics.rsi_trendline);
    }
    for (const frame of metrics.higher_timeframes?.frames || []) {
      if (frame.rsi) appendRsiChip(frame.tf.toUpperCase() + " RSI " + fmtNum(frame.rsi.rsi_value, 2), frame.rsi);
    }
    if (metrics.macd != null && metrics.macd_signal != null) {
      const hist = metrics.macd - metrics.macd_signal;
      const divergences = new Set((metrics.macd_div || []).map(k =>
        (k.startsWith("HIDDEN") ? "скрытая " : "") +
        (k.endsWith("BULL") ? "конвергенция" : "дивергенция")));
      const rel = hist > 0 ? "выше сигнальной" : hist < 0 ? "ниже сигнальной" : "на сигнальной";
      const cmp = hist > 0 ? "> 0" : hist < 0 ? "< 0" : "= 0";
      chip("MACD (12,26,9)", [
        rel,
        "гистограмма " + cmp,
        [...divergences].join(", ") || "нет дивергенции / конвергенции",
      ].join(" · "));
    }
  }

  function candidateRows(s, precision) {
    const o = s.observed || {};
    const price = v => fmtNum(v, precision);
    const rows = [];
    if (o.structure && o.bottom != null && o.top != null) {
      const origin = o.structure === "PP_TRUE" ? "середина тени" : "POC";
      rows.push(`Кандидат · ${trEnum(s.direction)} · ${trEnum(o.structure)} · ${price(o.bottom)} – ${price(o.top)} · ${origin} ${price(o.poc)}`);
      const distance = s.status === "PLAN_FORMED" ? "До входа" : "До Entry " + price(o.entry);
      rows.push(`${distance} · ${fmtNum(o.distance_pct,2)}% · ${fmtNum(o.distance_atr,2)} ATR`);
    }
    if (s.status !== "PLAN_FORMED" && o.sl != null && !s.reason_code?.startsWith("STOP_TOO_"))
      rows.push(`SL ${price(o.sl)} · ${fmtNum(o.stop_pct, 2)}%`);
    if (o.range_top != null)
      rows.push(`Границы ${price(o.range_bottom)} – ${price(o.range_top)} · цена на ${fmtNum(100*o.position, 1)}% диапазона`);
    return rows;
  }

  function renderDecisionTrace(trace) {
    state.lastDecisionTrace = trace;
    liqPrim.setRange(trace);
    const decBar = document.getElementById("decision-bar");
    const histBanner = document.getElementById("decision-hist-banner");
    const histTitle = document.getElementById("decision-hist-title");
    const factsEl = document.getElementById("decision-facts");
    const verdictEl = document.getElementById("decision-verdict");
    const mobVerdictEl = document.getElementById("decision-mobile-verdict");
    const reasonsEl = document.getElementById("decision-reasons");
    decBar.classList.remove("state-error");

    const rangeTxt = fmtTimeRangeUtc(trace.bar_time, trace.bar_close_time);
    renderBarTime(trace);

    if (trace.mode === "historical") {
      histBanner.style.display = "flex";
      const pidTxt = trace.plan_id ? ` · Plan ID ${trace.plan_id.slice(0, 10)}` : "";
      const stTxt = trace.plan_status ? " · " + translateFact(trace.verdict_label) : "";
      const archNote = trace.source === "reconstructed" ? " · архивный trace >14д отсутствует (восстановлен по закрытым свечам)" : "";
      histTitle.textContent = `Анализ выбранного сигнала · Свеча ${rangeTxt}${pidTxt}${stTxt}${archNote}`;
    } else {
      histBanner.style.display = "none";
    }

    const vCls =
      trace.active_plan ? (trace.plan_status === "HIT_SL" ? "verdict-reject" : trace.plan_status === "HIT_TP" ? "verdict-plan" : "verdict-watch")
        : (trace.verdict === "REJECTED" || trace.verdict === "CONFLICT") ? "verdict-reject"
          : "verdict-watch";
    verdictEl.className = `verdict-badge ${vCls}`;
    verdictEl.textContent = translateFact(trace.verdict_label);
    mobVerdictEl.className = `verdict-badge ${vCls}`;
    mobVerdictEl.textContent = verdictEl.textContent;

    if (!trace.facts || trace.facts.length === 0) {
      factsEl.innerHTML = '<span class="fact-chip">Значимых событий на закрытой свече не обнаружено</span>';
    } else {
      factsEl.innerHTML = trace.facts.map((f) => {
        const m = trace.metrics || {};
        if (f.module === "BB(20,2)" && m.bb_percentile != null)
          return `<span class="fact-chip"><strong>BB(20,2)</strong> ${escapeHtml(f.label)} (${fmtNum(m.bb_percentile,0)}%) · ${escapeHtml(f.detail)}</span>`;
        if (f.module === "MA / EMA 200") {
          const matches = m.ma_locations || m.ma_confluence || [];
          return `<span class="fact-chip"><strong>MA / EMA 200</strong> ${escapeHtml(f.detail)}${escapeHtml(matches.length ? " · " + matches.join(", ") : "")}</span>`;
        }
        const tCls = f.tone === "bull" ? "tone-bull" : f.tone === "bear" ? "tone-bear" : f.tone === "warn" ? "tone-warn" : "";
        if (f.module === "RSI(14)") {
          return `<span class="fact-chip ${tCls}"><strong>RSI(14)</strong> ${escapeHtml(translateFact(f.label))} · ${escapeHtml(translateFact(f.detail))}</span>`;
        }
        return `<span class="fact-chip ${tCls}"><strong>${escapeHtml(f.module)}:</strong> ${escapeHtml(translateFact(f.label))} · ${escapeHtml(translateFact(f.detail))}</span>`;
      }).join("");
    }

    if (trace.market === "futures") {
      for (const name of ["Heatmap", "Peak & Dump"]) {
        if (trace.facts?.some(f => f.module === name)) continue;
        const chip = document.createElement("span");
        chip.className = "fact-chip";
        chip.textContent = name + " · нет событий";
        factsEl.appendChild(chip);
      }
    }
    const brief = document.createElement("span");
    brief.className = "fact-chip liquidity-brief";
    const liquidity = trace.facts?.find(f => f.module === "Liquidity");
    brief.textContent = "Liquidity · " + (liquidity?.label === "Активные зоны" ? translateFact(liquidity.detail) : translateFact(liquidity?.label || "нет событий"));
    if (trace.active_plan && trace.mode !== "historical") {
      const link = document.createElement("button");
      link.type = "button";
      link.className = "ghost-btn-sm plan-link";
      link.textContent = "К плану · " + distanceText(trace.active_plan);
      link.addEventListener("click", () => openPublishedSignal(trace.active_plan));
      brief.append(" ", link);
    }
    factsEl.prepend(brief);
    if (trace.market === "futures") {
      const map = document.createElement("div");
      map.className = "htf-map tnum";
      map.textContent = window.PTPrimitives.mapText(trace, trEnum, p => signalPrice(trace.symbol,p));
      factsEl.prepend(map);
    }
    verdictEl.onclick = trace.active_plan ? () => openPublishedSignal(trace.active_plan) : null;
    verdictEl.title = trace.active_plan ? "Открыть план" : "";

    renderTraceFactors(factsEl, trace.metrics, trace.facts);
    const rowsHtml = [];
    if (trace.active_plan) {
      const p = trace.active_plan;
      const dirCls = p.direction === "LONG" ? "tag-bull" : "tag-bear";
      const prices = planPrices(p);
      const m = p.meta || {};
      rowsHtml.push(
        `<div class="reason-row tnum"><span class="${dirCls}">${escapeHtml(trEnum(p.direction))}</span> ${escapeHtml(trEnum(p.entry_mode))} · ${escapeHtml(trEnum(signalSetup(p)))} · цель: ${escapeHtml(trEnum(m.tp_source))} ${escapeHtml(m.target_tf || "")} · ${fmtNum(m.net_rr,2)}R</div>`,
        `<div class="reason-row tnum">Entry ${prices.entry} · SL ${prices.sl} (${prices.stopPct}%)</div>`,
        `<div class="reason-row tnum">TP1 ${signalPrice(p.symbol,m.tp1_price)} · TP ${signalPrice(p.symbol,p.tp_price)} · Net R:R ${fmtNum(m.net_rr,2)} · До входа ${distanceText(p)}</div>`
      );
      rowsHtml.push(tierHtml(p));
      syncPlanPriceLines(p, trace.plan_status);
      fitPlanTimeline();
      if (trace.mode === "historical" && (
          (["HIT_SL","HIT_TP"].includes(p.outcome_status) && p.resolved_at_ms == null) ||
          (["ACTIVE","HIT_SL","HIT_TP"].includes(p.outcome_status) && p.filled_bar_ts == null && p.filled_at_ms == null))) {
        rowsHtml.push('<div class="reason-row">Точные метки исполнения недоступны в полученной версии API.</div>');
      }
      const target = trace.target_zone || p.target_zone;
      if (target) {
        rowsHtml.push('<div class="reason-row tnum">Источник цели: ' +
          escapeHtml(target.tf) + ' ' + escapeHtml(trEnum(target.source)) + ' · ' +
          signalPrice(p.symbol,target.bottom) + ' – ' + signalPrice(p.symbol,target.top) +
          ' · POC ' + signalPrice(p.symbol,target.poc) + ' · ' +
          escapeHtml(fmtTs(target.confirmed_time)) + ' UTC' +
          (target.reconstructed ? ' (восстановлено по ID и цене)' : '') + '</div>');
      } else if (m.target_zone_id) {
        rowsHtml.push('<div class="reason-row">Историческая геометрия TP недоступна; уровень сохранён из плана.</div>');
      }
    } else {
      clearPlanLines();
    }
    for (const s of (trace.strategies || [])) {
      for (const line of candidateRows(s, trace.market_context?.price_precision ?? 8))
        rowsHtml.push(`<div class="reason-row tnum">${escapeHtml(line)}</div>`);
      if (s.status === "PLAN_FORMED") continue;
      const stCls = (s.status === "REJECTED") ? "tag-bear" : "";
      rowsHtml.unshift(`<div class="reason-row"><span class="reason-strat">${escapeHtml(translateFact(s.label))}:</span><span class="${stCls}">${escapeHtml(translateFact(s.reason_text))}</span></div>`);
    }
    reasonsEl.innerHTML = rowsHtml.join("") || '<div class="reason-row">Нет активных условий</div>';

    if (trace.market_context) {
      renderMarketState(trace.market_context);
    }
  }

  function renderMarketState(mc) {
    const body = document.getElementById("market-state-body");
    const age = mc.ts_ticker_ms ? Date.now() - mc.ts_ticker_ms : Infinity;
    const volAge = Number.isFinite(age) ? ` <span class="ms-sub">${fmtAge(Math.max(0, age))}</span>` : "";
    const oiTxt = Number.isFinite(mc.oi_delta_pct)
      ? `<span class="${mc.oi_delta_pct >= 0 ? "tag-bull" : "tag-bear"}">${mc.oi_delta_pct >= 0 ? "+" : ""}${mc.oi_delta_pct.toFixed(2)}%</span>`
      : '<span class="ms-sub">Нет данных</span>';

    let fundTxt = '<span class="ms-sub">—</span>';
    if (Number.isFinite(mc.funding_rate)) {
      const fPct = mc.funding_rate * 100;
      const fCls = fPct > 0.03 ? "tag-bear" : fPct < -0.01 ? "tag-bull" : "";
      const nextRem = mc.next_funding_ts_ms && mc.next_funding_ts_ms > Date.now()
        ? `<span class="ms-sub">через ${fmtAge(mc.next_funding_ts_ms - Date.now())}</span>`
        : "";
      fundTxt = `<span class="${fCls}">${fPct >= 0 ? "+" : ""}${fPct.toFixed(4)}%</span>${nextRem}`;
    }

    const exOnline = Boolean(state.lastHealth && state.lastHealth.executor && state.lastHealth.executor.status === "ONLINE");
    const liveTxt = (mc.tradable_on_bingx_live === true || mc.tradable_on_bingx === true)
      ? '<span class="tag-bull">Доступна</span>'
      : '<span class="ms-sub">Нет</span>';
    const execTxt = exOnline
      ? '<span class="tag-bull">ONLINE</span>'
      : '<span class="tag-warn">OFFLINE</span>';

    const metrics = state.lastDecisionTrace?.metrics;
    body.innerHTML = `
      <div class="ms-row"><strong>Контекст BTC · RSI(14)</strong></div>
      ${["4h", "1d"].map(tf => `<div class="ms-row"><span class="ms-k">${tf === "1d" ? "1D" : tf}</span><span class="ms-v">${mc.btc?.[tf] && Number.isFinite(mc.btc[tf].rsi) ? mc.btc[tf].rsi.toFixed(1) + " · " + escapeHtml(trEnum(mc.btc[tf].trend)) : "Нет данных"}</span></div>`).join("")}
      <div class="ms-row"><span class="ms-k">Объём 24ч</span><span class="ms-v">${fmtCompactUsd(mc.volume_24h_usdt)}${volAge}</span></div>
      <div class="ms-row"><span class="ms-k">ΔOI</span><span class="ms-v">${oiTxt}</span></div>
      <div class="ms-row"><span class="ms-k">Funding</span><span class="ms-v">${fundTxt}</span></div>
      <div class="ms-row"><span class="ms-k">BingX LIVE</span><span class="ms-v">${liveTxt}</span></div>
      <div class="ms-row"><span class="ms-k">Исполнитель</span><span class="ms-v">${execTxt}</span></div>
    `;
  }

  // Right Sidebar: Nearest Zones (always populated from unmitigated liquidity zones + active heatmap pools)
  function renderNearestZones() {
    const listEl = document.getElementById("nearest-zones-list");
    const cntEl = document.getElementById("nearest-zones-cnt");
    const ind = state.lastIndicators;
    if (!ind) {
      cntEl.textContent = "0";
      listEl.innerHTML = '<div class="empty-muted">Нет данных по зонам</div>';
      return;
    }

    const items = [];
    const daily = state.layers.htf_1d ? ind.htf_liquidity_zones || [] : [];
    const showEarlyPp = Boolean(state.layers.early_pp);
    for (const z of [...(ind.liquidity_zones || []), ...daily]) {
      if (!["ACTIVE", "TRAP", "DOUBLE_TRAP"].includes(z.state)) continue;
      if (z.structure === "PP_EARLY" && !showEarlyPp) continue;
      const mid = z.poc || (z.top + z.bottom) * 0.5;
      const distPct = window.PTPrimitives.zoneDistancePct(state, mid);
      if (distPct === null) continue;
      const structMap = { BASE_IN_BASE: "БвБ", BASE_ON_BASE: "БнБ", BASE_PLUS_BASE: "Б+Б" };
      const structLbl = structMap[z.structure] ? ` · ${structMap[z.structure]}` : "";
      const stateLbl = z.state === "TRAP" ? " · Ловушка" : z.state === "DOUBLE_TRAP" ? " · 2x Ловушка" : "";
      const isEarlyPp = z.kind === "PP" && z.structure === "PP_EARLY";
      const baseKind = isEarlyPp ? "Ранний ПП (инфо)" : trEnum(z.kind);
      items.push({
        kind: `${z.tf === "1d" ? "1D · " : ""}${baseKind}${structLbl}${stateLbl}`,
        range: `${signalPrice(state.symbol, z.bottom)} – ${signalPrice(state.symbol, z.top)}` + (z.kind === "PP" ? "" : " · POC " + candleSeries.priceFormatter().format(z.poc)),
        structural: true, zone: z,
        price: mid,
        distPct,
        time: z.confirmed_time || z.start_time,
        tone: isEarlyPp ? "ms-sub" : (z.direction === "BULL" ? "tag-bull" : "tag-bear"),
      });
    }
    const refPrice = Number(state.formingBar?.close ?? state.lastBars.at(-1)?.close ?? 0);
    const activePools = state.marketMode === "spot"
      ? []
      : window.PTPrimitives.selectActiveHeatmapPools(ind.heatmap_bands || [], refPrice, 12);
    for (const b of activePools) {
      const distPct = window.PTPrimitives.zoneDistancePct(state, b.price);
      if (distPct === null) continue;
      items.push({
        kind: `Пул ${b.tier} (${b.leverage}x)`,
        range: `${signalPrice(state.symbol, b.price_low)} – ${signalPrice(state.symbol, b.price_high)}`,
        price: b.price,
        distPct,
        time: b.start_time,
        tone: b.tier === "HIGH" ? "tag-bear" : "tag-warn",
      });
    }

    items.sort((a, b) => Math.abs(a.distPct) - Math.abs(b.distPct));
    const top = items.filter((item, i) => i < 14 || item.structural);
    cntEl.textContent = String(items.length);

    if (top.length === 0) {
      listEl.innerHTML = '<div class="empty-muted">Нет активных уровней</div>';
      return;
    }

    listEl.innerHTML = "";
    for (const it of top) {
      const row = document.createElement("div");
      row.className = "zone-row";
      const sign = it.distPct >= 0 ? "+" : "";
      row.innerHTML = `
        <div class="zone-row-left">
          <span class="zone-title">${escapeHtml(it.kind)}</span>
          <span class="zone-sub">${escapeHtml(it.range)}</span>
          ${it.zone ? tierHtml(it.zone) : ""}
        </div>
        <span class="zone-dist ${escapeHtml(it.tone)}">${sign}${it.distPct.toFixed(2)}%</span>
      `;
      row.addEventListener("click", () => centerOnTime(it.time, it.price));
      listEl.appendChild(row);
    }
  }

  // Overlays & Sub-panes
  function applyOverlays() {
    const ind = state.lastIndicators;
    ensureSubPanes();

    if (volSeries && state.lastBars.length > 0) {
      const volume = state.lastBars.map(volumePoint);
      if (state.formingBar && !state.formingBar.provisional) volume.push(volumePoint(state.formingBar));
      volSeries.setData(volume);
    }

    if (!ind) return;
    applyCourseLayers(ind.course);
    profile.setData(state.layers.vrvp ? state.lastBars : []);
    const htfVisible = state.marketMode === "futures" && (state.tf === "1h" || state.tf === "4h") && Boolean(state.layers.htf_1d);
    liqPrim.setData(ind.liquidity_zones || [], state.layers.liquidity, ind.htf_liquidity_zones || [], htfVisible, Boolean(state.layers.early_pp));
    const hmRefPrice = Number(state.formingBar?.close ?? state.lastBars.at(-1)?.close ?? 0);
    hmPrim.setData(state.marketMode === "spot" ? [] : (ind.heatmap_bands || []), state.layers.heatmap && state.marketMode !== "spot", hmRefPrice);
    divPrim.setData(ind.divergences || [], state.layers.divergences, state.layers.neon);
    neonPrim.setData(ind.neon_channel ? ind.neon_channel.points : [], state.layers.neon);
    const neon = state.layers.neon ? ind.neon_channel?.points.at(-1) : null;
    setNeonLabels(neon);
    pdPrim.setData(ind.peak_dump, state.layers.peak_dump);
    revPrim.setData(state.marketMode === "spot" && ind.reversal ? ind.reversal.points : [], state.layers.reversal && state.marketMode === "spot");

    if (state.layers.disbalance && ind.disbalance && disbSeries) {
      disbSeries.setData(
        ind.disbalance.points.map((p) => ({
          time: p.time,
          value: Number(p.score.toFixed(1)),
          color: p.score >= 0 ? "rgba(209, 59, 76, 0.85)" : "rgba(13, 131, 116, 0.85)",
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

    state.tabData.zones = ind.liquidity_zones || [];
    renderNearestZones();
    renderZonesTab();
    refreshHud();
  }

  // Load Chart + Indicators + DecisionTrace
  async function loadChart(seq, sym, tf, focusTimeSec = null, { preserveRange = false, resync = false, market = state.marketMode } = {}) {
    if (state.chartAbort) state.chartAbort.abort();
    const ac = new AbortController();
    state.chartAbort = ac;

    // Always include liquidity + heatmap (for Futures) so "БЛИЖАЙШИЕ ЗОНЫ" is populated
    const reqSet = new Set(enabledLayersList());
    reqSet.add("liquidity");
    if (market !== "spot") reqSet.add("heatmap");
    if (market === "futures" && (tf === "1h" || tf === "4h") && state.layers.htf_1d) {
      reqSet.add("htf_1d");
    }
    const reqLayers = Array.from(reqSet);

    const indicatorsUrl = `/api/indicators?symbol=${encodeURIComponent(sym)}&market=${market}&tf=${tf}&limit=500&layers=${reqLayers.join(",")}&max_distance_atr=${state.filters.maxDistanceAtr}`;
    if (preserveRange && !resync) {
      // The socket has already finalized the price and volume points in place.
      const ind = await apiJson(indicatorsUrl, { signal: ac.signal }).catch(err => {
        if (err.name !== "AbortError") console.error(err);
      });
      if (!ind || seq !== state.chartSeq || ac.signal.aborted || ind.symbol !== sym ||
          ind.market !== market || ind.tf !== tf || ind.bar_open_ts !== state.lastBars.at(-1)?.time * 1000) return;
      state.lastIndicators = ind;
      state.loadedLayers = reqSet;
      applyOverlays();
      return;
    }
    if (!preserveRange) {
      hideChartEmptyState();
      crosshairHud.textContent = `${shortTicker(sym)} · ${tf} · загрузка...`;
      updateChartHeader();
    }

    let candlesData;
    let indData;
    try {
      if (market === "spot" && state.instBySymbol.get(sym)?.has_spot_1d === false) {
        throw Object.assign(new Error("Spot 1D недоступен"), { status: 404 });
      }
      // Request enough chart history for retained plans without changing the indicator window.
      const candleLimit = state.historicalPlanId ? ({ "15m": 1400, "30m": 700 }[tf] || 500) : 500;
      [candlesData, indData] = await Promise.all([
        apiJson(`/api/candles?symbol=${encodeURIComponent(sym)}&market=${market}&tf=${tf}&limit=${candleLimit}`, { signal: ac.signal }),
        apiJson(indicatorsUrl, { signal: ac.signal }),
      ]);
    } catch (err) {
      if (err && err.name === "AbortError") return;
      if (seq !== state.chartSeq || ac.signal.aborted) return;
      if (preserveRange) {
        console.error("Не удалось синхронизировать историю свечей", err);
        return;
      }
      clearChartScene();
      updateChartHeader();
      if (err && err.status === 404 && market === "spot") {
        const message = "Нет дневной истории Binance Spot";
        document.getElementById("decision-bar").classList.remove("state-error");
        for (const id of ["decision-verdict", "decision-mobile-verdict"]) {
          const badge = document.getElementById(id);
          badge.className = "verdict-badge verdict-watch";
          badge.textContent = "Нет данных";
        }
        document.getElementById("decision-facts").textContent = message;
        document.getElementById("decision-reasons").textContent = "";
        crosshairHud.textContent = "";
        showChartEmptyState(
          message,
          "Для этой монеты нет дневной спотовой серии на Binance. Вы можете открыть её фьючерсный график.",
          { showFuturesBtn: true }
        );
      } else {
        setDecisionError("Нет данных по этой паре", () => selectView());
        crosshairHud.textContent = `Ошибка загрузки графика: ${err ? err.message : "network"}`;
        showChartEmptyState(
          "Не удалось загрузить график",
          `Ошибка сети или сервера (${err ? err.message : "network"}).`,
          { retryFn: () => loadChart(state.chartSeq, sym, tf, focusTimeSec, { market }) }
        );
      }
      return;
    }
    if (seq !== state.chartSeq || ac.signal.aborted) return;
    if (![candlesData, indData].every(d => d.symbol === sym && d.tf === tf && d.market === market)
        || candlesData.bar_open_ts !== indData.bar_open_ts) {
      if (preserveRange) return;
      clearChartScene();
      showChartEmptyState("Данные обновились", "Срезы не совпадают", { retryFn: () => selectView() });
      return;
    }
    const prevRange = preserveRange ? chart.timeScale().getVisibleLogicalRange() : null;
    const currentBar = preserveRange ? state.formingBar : null;
    state.committed = true;
    hideChartEmptyState();
    const inst = state.instBySymbol.get(sym);
    const priceFmt = calcPriceFormat(inst?.price_precision ?? 4);
    candleSeries.applyOptions({ priceFormat: priceFmt });
    state.lastBars = candlesData.bars;
    state.barByTime = new Map(candlesData.bars.map((b) => [b.time, b]));
    candleSeries.setData(candlesData.bars);
    state.formingBar = null;
    updateFormingBar(currentBar && !currentBar.provisional && currentBar.time >= (candlesData.forming_bar?.time || 0) && (currentBar.observed_ms || 0) >= (candlesData.forming_bar?.observed_ms || 0) && currentBar.time > state.lastBars.at(-1)?.time
      ? { forming_bar: currentBar } : candlesData);
    state.lastIndicators = indData;
    state.loadedLayers = reqSet;
    // A preset can change while the initial candles are still in flight.
    for (const key of enabledLayersList()) {
      if (!reqSet.has(key)) fetchMissingLayer(key).catch(console.error);
    }
    // Persist selection ONLY after successful commit!
    persistState();
    applyOverlays();
    updateChartHeader();

    if (preserveRange) {
      if (prevRange) chart.timeScale().setVisibleLogicalRange(prevRange);
      return;
    }
    const missing = state.historicalPlanId && focusTimeSec && !state.barByTime.has(focusTimeSec);
    document.getElementById("history-missing").hidden = !missing;
    if (focusTimeSec && !missing) centerOnTime(focusTimeSec);
    else resetAutoScale(150);
    if (state.historicalPlanId) state.planTimelineId = null;
    syncPlanOverlay();
    fitPlanTimeline();
    syncLiveWs();
    if (market === "futures") {
      fetch("/api/focus", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ symbol: sym, tf }),
      }).catch(() => {});
    }
  }

  const decisionRetryDelays = [2000, 5000, 10000];

  async function loadDecisionTrace(sym, tf, { market = state.marketMode, planId = null, barTs = null, retry = 0 } = {}) {
    clearTimeout(state.decisionRetryTimer);
    if (state.decisionAbort) state.decisionAbort.abort();
    if (market === "spot" && state.instBySymbol.get(sym)?.has_spot_1d === false) return;
    const ac = new AbortController();
    state.decisionAbort = ac;
    state.decisionSeq += 1;
    const seq = state.decisionSeq;
    if (!retry) setDecisionLoading();
    const qs = planId
      ? `plan_id=${encodeURIComponent(planId)}`
      : `symbol=${encodeURIComponent(sym)}&market=${market}&tf=${tf}` + (barTs ? `&bar_ts=${barTs}` : "");
    try {
      const trace = await apiJson(`/api/decision-trace?${qs}&max_distance_atr=${state.filters.maxDistanceAtr}`, { signal: ac.signal });
      if (seq !== state.decisionSeq || ac.signal.aborted || trace.market !== market || trace.symbol !== sym || trace.tf !== tf) return;
      renderDecisionTrace(trace);
      if (trace.verdict === "NO_DATA" && !planId && !barTs && retry < decisionRetryDelays.length) {
        state.decisionRetryTimer = setTimeout(() => {
          if (seq === state.decisionSeq) loadDecisionTrace(sym, tf, { market, retry: retry + 1 });
        }, decisionRetryDelays[retry]);
      }
    } catch (err) {
      if (err && err.name === "AbortError") return;
      if (seq !== state.decisionSeq) return;
      setDecisionError(err ? err.message : "network", () => loadDecisionTrace(sym, tf, { market, planId, barTs }));
    }
  }

  function mergeCourseSamples(samplesByField) {
    const course = state.lastIndicators.course ??= {};
    for (const [field, samples] of Object.entries(samplesByField)) {
      if (samples) course[field] = samples;
    }
  }

  async function fetchMissingLayer(layerKey) {
    if (!state.lastIndicators) return;
    const sym = state.symbol;
    const tf = state.tf;
    const mkt = state.marketMode;
    const seq = state.chartSeq;
    const data = await apiJson(`/api/indicators?symbol=${encodeURIComponent(sym)}&market=${mkt}&tf=${tf}&limit=500&layers=${layerKey}&max_distance_atr=${state.filters.maxDistanceAtr}`);
    if (seq !== state.chartSeq || !state.lastIndicators || data.market !== mkt ||
        data.symbol !== sym || data.tf !== tf || data.bar_open_ts !== state.lastIndicators.bar_open_ts) return;
    if (data.course) mergeCourseSamples(data.course);
    if (layerKey === "liquidity") state.lastIndicators.liquidity_zones = data.liquidity_zones;
    if (layerKey === "htf_1d") state.lastIndicators.htf_liquidity_zones = data.htf_liquidity_zones;
    if (layerKey === "heatmap") state.lastIndicators.heatmap_bands = data.heatmap_bands;
    if (layerKey === "divergences") state.lastIndicators.divergences = data.divergences;
    if (layerKey === "neon") state.lastIndicators.neon_channel = data.neon_channel;
    if (layerKey === "disbalance") state.lastIndicators.disbalance = data.disbalance;
    if (layerKey === "peak_dump") state.lastIndicators.peak_dump = data.peak_dump;
    if (layerKey === "reversal") state.lastIndicators.reversal = data.reversal;
    state.loadedLayers.add(layerKey);
    applyOverlays();
  }

  // Generic sorting helper
  function sortItems(arr, tabKey) {
    const { col, dir } = state.sort[tabKey];
    return arr.slice().sort((a, b) => {
      const va = a[col];
      const vb = b[col];
      if (typeof va === "string" || typeof vb === "string") {
        return String(va || "").localeCompare(String(vb || "")) * dir;
      }
      return ((Number(va) || 0) - (Number(vb) || 0)) * dir;
    });
  }

  function updateSortHeaders(tabKey) {
    const { col, dir } = state.sort[tabKey];
    const pane = document.getElementById(`tab-${tabKey}`);
    if (!pane) return;
    pane.querySelectorAll("th[data-sort]").forEach((th) => {
      th.classList.remove("sort-asc", "sort-desc");
      if (th.dataset.sort === col) {
        th.classList.add(dir > 0 ? "sort-asc" : "sort-desc");
      }
    });
  }

  // Tab Renderers (Desktop table + Mobile cards)
  function openPublishedSignal(s) {
    bottomPanelEl.classList.remove("stats-expanded");
    selectView({
      symbol: s.symbol, tf: s.tf, market: "futures", planId: s.plan_id,
      enableLayer: "liquidity",
      focusTimeSec: Math.floor((s.strategy_bar_ts || s.created_at_ms) / 1000),
    });
  }

  const loadStats = window.PTSignalStats.mount({
    apiJson, openSignal: openPublishedSignal, trEnum, shortTicker, fmtTs, signalPrice,
  });

  function tierMatches(row, tier) {
    return !tier || tier === "ALL" || row.outcome_status === "ACTIVE" || row.operational_tier === tier;
  }

  function tierHtml(row) {
    const labels = { WORKABLE: "Рабочие", ALERT_YELLOW: "Алерт", MAP_ONLY: "Карта" };
    const tier = row.operational_tier;
    if (!Object.hasOwn(labels, tier)) return "";
    const details = [];
    if (Number.isFinite(row.distance_atr)) details.push(row.distance_atr.toFixed(2) + " ATR");
    if (Number.isFinite(row.age_hours)) details.push(+row.age_hours.toFixed(1) + " ч");
    const reasons = new Set(row.tier_reasons || []);
    const profile = row.profile_diag;
    if (profile) {
      details.push("рядов: " + profile.bins_count);
      if (profile.is_bimodal) reasons.add("Два пика");
      if (Math.abs(profile.kde_shift_bins) >= 5) {
        reasons.delete("Сдвиг KDE");
        reasons.add("Сдвиг KDE " + profile.kde_shift_bins);
      }
    }
    const chips = [...reasons].map(reason => `<span class="tier-reason">${escapeHtml(reason)}</span>`);
    return `<div class="tier-info"><strong class="tier-${escapeHtml(tier)}">${escapeHtml(labels[tier])}</strong>
      ${escapeHtml(details.join(" · "))} ${chips.join("")}</div>`;
  }

  function renderSignalsTab() {
    const tbody = document.getElementById("signals-tbody");
    const cards = document.getElementById("signals-cards");
    const f = state.filters;
    let rows = (state.tabData.signals || []).filter((s) => {
      if (!tierMatches(s, f.tier)) return false;
      if (f.activeOnly && !s.is_active && s.outcome_status !== "ACTIVE") return false;
      if (f.side !== "ALL" && s.direction !== f.side) return false;
      if (f.bingxOnly && !isBingxSymbol(s.symbol)) return false;
      return true;
    });
    rows = document.getElementById("flt-near").checked
      ? rows.sort((a,b) => (a.distance_pct ?? Infinity) - (b.distance_pct ?? Infinity))
      : sortItems(rows, "signals");
    // Keep managed plans on the first mobile page, even when sorting by distance.
    rows.sort((a,b) => Number(b.outcome_status === "ACTIVE") - Number(a.outcome_status === "ACTIVE"));
    document.getElementById("cnt-signals").textContent = String(rows.length);
    updateSortHeaders("signals");

    tbody.innerHTML = "";
    cards.innerHTML = "";
    if (rows.length === 0) {
      tbody.innerHTML = '<tr><td colspan="11" class="empty-muted">Нет сигналов по фильтру</td></tr>';
      cards.innerHTML = '<div class="empty-muted">Нет сигналов по фильтру</div>';
      return;
    }

    const mobLim = Math.max(state.mobileLimit.signals || MOBILE_PAGE_SIZE,
      rows.filter(s => s.outcome_status === "ACTIVE").length);
    rows.forEach((s, idx) => {
      const cls = s.direction === "LONG" ? "tag-bull" : "tag-bear";
      const outcome = s.outcome_status
        ? window.PTSignalStats.badge(s.outcome_status, s.outcome_r, s.outcome_tp1_hit, Boolean(s.same_bar_conflict))
        : planBadge(s);
      const rr = Number.isFinite(s.meta?.net_rr) ? s.meta.net_rr.toFixed(2) : "—";
      const evTimeSec = Math.floor((s.strategy_bar_ts || s.created_at_ms) / 1000);
      const stratLbl = "Лимит";
      const niceReason = trEnum(signalSetup(s));
      const prices = planPrices(s);
      const openSignal = () => openPublishedSignal(s);

      const tr = document.createElement("tr");
      tr.className = "clickable";
      tr.innerHTML = `
        <td>${tickerHtml(s.symbol)}</td>
        <td>${escapeHtml(s.tf)}</td>
        <td>${Number.isFinite(s.distance_pct) ? fmtNum(s.distance_pct,2) + "%" : "—"}${tierHtml(s)}</td>
        <td class="${cls}">${escapeHtml(trEnum(s.direction))}</td>
        <td>${prices.entry}</td>
        <td>${prices.sl} (${prices.stopPct}%)</td>
        <td>${signalPrice(s.symbol, s.tp_price)}</td>
        <td>${outcome}</td>
        <td class="signal-rr">${rr}</td>
        <td class="signal-reason"></td>
        <td>${fmtTs(evTimeSec)}</td>
      `;
      const reasonCell = tr.querySelector(".signal-reason");
      reasonCell.textContent = niceReason;
      reasonCell.title = formatPlanDescription(s);
      tr.addEventListener("click", openSignal);
      tbody.appendChild(tr);

      if (idx < mobLim) {
        const card = document.createElement("div");
        card.className = "m-card";
        card.innerHTML = `
          <div class="m-card-top">
            <div class="m-card-title">${tickerHtml(s.symbol)} <span>${escapeHtml(s.tf)}</span> <span class="${cls}">${escapeHtml(trEnum(s.direction))}</span></div>
            <div>${outcome}</div>
          </div>
          <div class="m-card-grid">
            <div class="m-card-kv"><span>Entry</span>${prices.entry}</div>
            <div class="m-card-kv"><span>SL (${prices.stopPct}%)</span>${prices.sl}</div>
            <div class="m-card-kv"><span>TP</span>${signalPrice(s.symbol, s.tp_price)}</div>
          </div>
          ${tierHtml(s)}
          <div class="m-card-foot"><span class="m-reason"></span><span>${fmtTs(evTimeSec)}</span></div>
        `;
        card.querySelector(".m-reason").textContent = `${stratLbl} · ${distanceText(s)} · R:R ${rr} · ${niceReason}`;
        card.addEventListener("click", openSignal);
        cards.appendChild(card);
      }
    });
    appendLoadMoreButton(cards, "signals", rows.length, renderSignalsTab, mobLim);
  }

  function appendLoadMoreButton(container, tabKey, totalCount, rerenderFn, curLim = state.mobileLimit[tabKey] || MOBILE_PAGE_SIZE) {
    if (totalCount <= curLim) return;
    const rem = totalCount - curLim;
    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = "load-more-btn";
    btn.textContent = `Показать ещё (${Math.min(rem, MOBILE_PAGE_SIZE)} из ${rem})`;
    btn.addEventListener("click", () => {
      state.mobileLimit[tabKey] = curLim + MOBILE_PAGE_SIZE;
      rerenderFn();
    });
    container.appendChild(btn);
  }

  function renderScannerMeta() {
    const el = document.getElementById("scanner-meta");
    if (!el) return;
    const m = state.tabMeta[state.activeTab];
    if (!m) {
      el.textContent = "";
      return;
    }
    const cov = m.total_symbols ? `${m.scanned_symbols}/${m.total_symbols} пар` : `${m.scanned_symbols} пар`;
    const barTxt = m.closed_bar_ts ? ` · срез ${fmtTs(Math.floor(m.closed_bar_ts / 1000))} UTC` : "";
    el.textContent = `${cov}${barTxt}`;
  }

  function renderDivergencesTab() {
    const tbody = document.getElementById("div-tbody");
    const cards = document.getElementById("div-cards");
    const f = state.filters;
    let rows = (state.tabData.divergences || []).filter((d) => {
      const isBull = d.kind.includes("BULL");
      if (f.side === "LONG" && !isBull) return false;
      if (f.side === "SHORT" && isBull) return false;
      if (f.bingxOnly && !isBingxSymbol(d.symbol)) return false;
      return true;
    });
    rows = sortItems(rows, "divergences");
    document.getElementById("cnt-divergences").textContent = String(rows.length);
    updateSortHeaders("divergences");

    tbody.innerHTML = "";
    cards.innerHTML = "";
    if (rows.length === 0) {
      tbody.innerHTML = '<tr><td colspan="7" class="empty-muted">Нет дивергенций</td></tr>';
      cards.innerHTML = '<div class="empty-muted">Нет дивергенций</div>';
      return;
    }

    const mobLim = state.mobileLimit.divergences || MOBILE_PAGE_SIZE;
    rows.forEach((d, idx) => {
      const cls = d.kind.includes("BULL") ? "tag-bull" : "tag-bear";
      const tr = document.createElement("tr");
      tr.className = "clickable";
      tr.innerHTML = `
        <td>${tickerHtml(d.symbol)}</td>
        <td>${escapeHtml(d.tf)}</td>
        <td class="${cls}">${escapeHtml(trEnum(d.kind))}</td>
        <td>${escapeHtml(d.metric)}</td>
        <td>${signalPrice(d.symbol, d.price1)} → ${signalPrice(d.symbol, d.price2)}</td>
        <td>${safeFixed(d.strength, 1)}</td>
        <td>${fmtTs(d.confirmed_time)}</td>
      `;
      tr.addEventListener("click", () => selectView({
        symbol: d.symbol,
        tf: d.tf,
        market: "futures",
        focusTimeSec: d.confirmed_time,
        barTs: d.confirmed_time * 1000,
        enableLayer: "divergences",
      }));
      tbody.appendChild(tr);

      if (idx < mobLim) {
        const card = document.createElement("div");
        card.className = "m-card";
        card.innerHTML = `
          <div class="m-card-top">
            <div class="m-card-title">${tickerHtml(d.symbol)} <span>${escapeHtml(d.tf)}</span> <span class="${cls}">${escapeHtml(trEnum(d.kind))}</span></div>
            <span>${escapeHtml(d.metric)} · ${safeFixed(d.strength, 1)}</span>
          </div>
          <div class="m-card-foot"><span>${signalPrice(d.symbol, d.price1)} → ${signalPrice(d.symbol, d.price2)}</span><span>${fmtTs(d.confirmed_time)}</span></div>
        `;
        card.addEventListener("click", () => selectView({
          symbol: d.symbol,
          tf: d.tf,
          market: "futures",
          focusTimeSec: d.confirmed_time,
          barTs: d.confirmed_time * 1000,
          enableLayer: "divergences",
        }));
        cards.appendChild(card);
      }
    });
    appendLoadMoreButton(cards, "divergences", rows.length, renderDivergencesTab);
    renderScannerMeta();
  }

  function renderPeakDumpTab() {
    const tbody = document.getElementById("pd-tbody");
    const cards = document.getElementById("pd-cards");
    const f = state.filters;
    let rows = (state.tabData.peakdump || []).filter((item) => {
      if (f.side === "LONG" && item.side !== "DUMP") return false;
      if (f.side === "SHORT" && item.side !== "PEAK") return false;
      if (f.grade !== "ALL" && item.grade !== f.grade) return false;
      if (f.bingxOnly && !isBingxSymbol(item.symbol)) return false;
      return true;
    });
    rows = sortItems(rows, "peakdump");
    document.getElementById("cnt-peakdump").textContent = String(rows.length);
    updateSortHeaders("peakdump");

    tbody.innerHTML = "";
    cards.innerHTML = "";
    if (rows.length === 0) {
      tbody.innerHTML = '<tr><td colspan="8" class="empty-muted">Нет событий Peak &amp; Dump</td></tr>';
      cards.innerHTML = '<div class="empty-muted">Нет событий Peak &amp; Dump</div>';
      return;
    }

    const mobLim = state.mobileLimit.peakdump || MOBILE_PAGE_SIZE;
    rows.forEach((item, idx) => {
      const cls = item.side === "DUMP" ? "tag-bull" : "tag-bear";
      const tr = document.createElement("tr");
      tr.className = "clickable";
      tr.innerHTML = `
        <td>${tickerHtml(item.symbol)}</td>
        <td>${escapeHtml(item.tf)}</td>
        <td class="${cls}">${escapeHtml(trEnum(item.side))}</td>
        <td><strong>${escapeHtml(trEnum(item.grade))}</strong></td>
        <td>${safeFixed(item.z_dev, 2)}</td>
        <td>${safeFixed(item.rsi7, 1)}</td>
        <td>${Number.isFinite(item.v_spike) ? item.v_spike.toFixed(2) + "x" : "—"}</td>
        <td>${fmtTs(item.time)}</td>
      `;
      tr.addEventListener("click", () => selectView({
        symbol: item.symbol,
        tf: item.tf,
        market: "futures",
        focusTimeSec: item.time,
        barTs: item.time * 1000,
        enableLayer: "peak_dump",
      }));
      tbody.appendChild(tr);

      if (idx < mobLim) {
        const card = document.createElement("div");
        card.className = "m-card";
        card.innerHTML = `
          <div class="m-card-top">
            <div class="m-card-title">${tickerHtml(item.symbol)} <span>${escapeHtml(item.tf)}</span> <span class="${cls}">${escapeHtml(trEnum(item.side))}</span></div>
            <strong>${escapeHtml(trEnum(item.grade))}</strong>
          </div>
          <div class="m-card-grid">
            <div class="m-card-kv"><span>Z-dev</span>${safeFixed(item.z_dev, 2)}</div>
            <div class="m-card-kv"><span>RSI(7)</span>${safeFixed(item.rsi7, 1)}</div>
            <div class="m-card-kv"><span>V-spike</span>${Number.isFinite(item.v_spike) ? item.v_spike.toFixed(2) + "x" : "—"}</div>
          </div>
          <div class="m-card-foot"><span>${signalPrice(item.symbol, item.price)}</span><span>${fmtTs(item.time)}</span></div>
        `;
        card.addEventListener("click", () => selectView({
          symbol: item.symbol,
          tf: item.tf,
          market: "futures",
          focusTimeSec: item.time,
          barTs: item.time * 1000,
          enableLayer: "peak_dump",
        }));
        cards.appendChild(card);
      }
    });
    appendLoadMoreButton(cards, "peakdump", rows.length, renderPeakDumpTab);
    renderScannerMeta();
  }

  function renderSpotPlansPanel() {
    const panel = document.getElementById("spot-plans-panel");
    if (!panel) return;
    const data = state.tabData.spotPlans;
    if (!data) {
      panel.textContent = "Загрузка спот-пулов…";
      return;
    }
    if (!Array.isArray(data.items)) {
      panel.innerHTML = '<div class="spot-plans-empty">Ошибка загрузки спот-пулов</div>';
      return;
    }
    const items = data.items;
    if (!items.length) {
      panel.innerHTML = '<div class="spot-plans-empty">Нет реальных нетестированных 1D/1W уровней</div>';
      return;
    }
    const statusLabel = (st) => {
      if (st === "NO_DEEPER_STRUCTURAL_LEVELS") return "Недостаточно глубоких уровней";
      if (st === "READY") return "Готов";
      return String(st ?? "—");
    };
    const cards = items.slice(0, 12).map((it) => {
      const sym = it.futures_symbol || it.symbol;
      const pools = (it.pools || []).map((p) =>
        `<span>П${escapeHtml(p.pool)}: <strong>${escapeHtml(fmtNum(p.target_price))}</strong> <small>(${escapeHtml(p.level_source || "1D")} · ${escapeHtml((Number(p.weight || 0) * 100).toFixed(0))}%)</small></span>`
      ).join(" · ");
      const reservePct = Number.isFinite(it.cash_reserve_pct) ? `${it.cash_reserve_pct.toFixed(0)}%` : "—";
      const x2 = Number.isFinite(it.target_x2_price) && it.target_x2_price > 0 ? fmtNum(it.target_x2_price) : "—";
      const stCls = it.status === "NO_DEEPER_STRUCTURAL_LEVELS" ? "tag-warn" : "tag-bull";
      return `<div class="spot-plan-card" data-spot-sym="${escapeHtml(sym)}">
        <div class="spot-plan-head">${tickerHtml(sym)} <span class="${stCls}">${escapeHtml(statusLabel(it.status))}</span></div>
        <div class="spot-plan-pools">${pools || "—"}</div>
        <div class="spot-plan-meta">X2 (1-й вход): <strong>${escapeHtml(x2)}</strong> · Кэш-резерв: <strong>${escapeHtml(reservePct)}</strong></div>
      </div>`;
    }).join("");
    panel.innerHTML = `<div class="spot-plans-head">Спот-пулы (1D / 1W уровни · шаг ≥ 20%)</div><div class="spot-plans-grid">${cards}</div>`;
    panel.querySelectorAll("[data-spot-sym]").forEach((el) => {
      el.addEventListener("click", () => selectView({ symbol: el.dataset.spotSym, tf: "1d", market: "spot", enableLayer: "reversal" }));
    });
  }

  function renderReversalTab() {
    renderSpotPlansPanel();
    const tbody = document.getElementById("rev-tbody");
    const cards = document.getElementById("rev-cards");
    const f = state.filters;
    let rows = (state.tabData.reversal || []).filter((item) => !f.bingxOnly || isBingxSymbol(item.futures_symbol));
    rows = sortItems(rows, "reversal");
    document.getElementById("cnt-reversal").textContent = String(rows.length);
    updateSortHeaders("reversal");

    tbody.innerHTML = "";
    cards.innerHTML = "";
    if (rows.length === 0) {
      tbody.innerHTML = '<tr><td colspan="6" class="empty-muted">Нет монет в зоне разворота 1D</td></tr>';
      cards.innerHTML = '<div class="empty-muted">Нет монет в зоне разворота 1D</div>';
      return;
    }

    const mobLim = state.mobileLimit.reversal || MOBILE_PAGE_SIZE;
    rows.forEach((item, idx) => {
      const cls = item.accumulation ? "tag-bull" : "";
      const targetSym = item.futures_symbol || item.symbol;
      const barTs = state.tabMeta.reversal.bar_open_ms;
      const openSpot = () => selectView({
        symbol: targetSym, tf: "1d", market: "spot", enableLayer: "reversal",
        barTs, focusTimeSec: barTs / 1000,
      });
      const tr = document.createElement("tr");
      tr.className = "clickable";
      tr.innerHTML = `
        <td>${tickerHtml(targetSym)} <span class="ms-sub">Spot</span></td>
        <td>${fmtNum(item.close)}</td>
        <td>${fmtNum(item.macro_floor)}</td>
        <td>${Number.isFinite(item.drawdown_pct) ? "-" + item.drawdown_pct.toFixed(1) + "%" : "—"}</td>
        <td>${safeFixed(item.capitulation, 1)}</td>
        <td class="${cls}">${escapeHtml(item.status)}</td>
      `;
      tr.addEventListener("click", openSpot);
      tbody.appendChild(tr);

      if (idx < mobLim) {
        const card = document.createElement("div");
        card.className = "m-card";
        card.innerHTML = `
          <div class="m-card-top">
            <div class="m-card-title">${tickerHtml(targetSym)} <span>Spot 1D</span></div>
            <span class="${cls}">${escapeHtml(item.status)}</span>
          </div>
          <div class="m-card-grid">
            <div class="m-card-kv"><span>Цена</span>${fmtNum(item.close)}</div>
            <div class="m-card-kv"><span>Floor</span>${fmtNum(item.macro_floor)}</div>
            <div class="m-card-kv"><span>Капит.</span>${safeFixed(item.capitulation, 1)} (${Number.isFinite(item.drawdown_pct) ? "-" + item.drawdown_pct.toFixed(0) + "%" : "—"})</div>
          </div>
        `;
        card.addEventListener("click", openSpot);
        cards.appendChild(card);
      }
    });
    appendLoadMoreButton(cards, "reversal", rows.length, renderReversalTab);
    renderScannerMeta();
  }

  function openZone(zone) {
    selectView({
      tf: zone.tf, focusTimeSec: zone.confirmed_time,
      barTs: zone.confirmed_time * 1000, enableLayer: "liquidity",
    });
  }

  function renderZonesTab() {
    const tbody = document.getElementById("zones-tbody");
    const cards = document.getElementById("zones-cards");
    const f = state.filters;
    const showEarlyPp = Boolean(state.layers.early_pp);
    let rows = (state.tabData.zones || []).filter((z) => {
      if (z.structure === "PP_EARLY" && !showEarlyPp) return false;
      if (!tierMatches(z, f.tier)) return false;
      if (f.activeOnly && !["ACTIVE", "TRAP", "DOUBLE_TRAP"].includes(z.state)) return false;
      if (f.side === "LONG" && z.direction !== "BULL") return false;
      if (f.side === "SHORT" && z.direction !== "BEAR") return false;
      return true;
    });
    rows = sortItems(rows, "zones");
    document.getElementById("cnt-zones").textContent = String(rows.length);
    updateSortHeaders("zones");

    tbody.innerHTML = "";
    cards.innerHTML = "";
    if (rows.length === 0) {
      tbody.innerHTML = '<tr><td colspan="8" class="empty-muted">Нет зон ликвидности</td></tr>';
      cards.innerHTML = '<div class="empty-muted">Нет зон ликвидности</div>';
      return;
    }

    const mobLim = state.mobileLimit.zones || MOBILE_PAGE_SIZE;
    rows.forEach((z, idx) => {
      const cls = z.direction === "BULL" ? "tag-bull" : "tag-bear";
      const isEarlyPp = z.kind === "PP" && z.structure === "PP_EARLY";
      const kindText = trEnum(z.kind);
      const dirText = trEnum(z.direction);
      const structText = isEarlyPp ? "Ранний ПП (инфо)" : trEnum(z.structure);
      const stateText = isEarlyPp ? "Инфо" : trEnum(z.state);
      const tr = document.createElement("tr");
      tr.className = "clickable";
      tr.innerHTML = `
        <td>${escapeHtml(kindText)}</td>
        <td>${escapeHtml(structText)}</td>
        <td class="${cls}">${escapeHtml(dirText)}</td>
        <td>${escapeHtml(stateText)}${tierHtml(z)}</td>
        <td>${signalPrice(state.symbol, z.bottom)} – ${signalPrice(state.symbol, z.top)}</td>
        <td>${candleSeries.priceFormatter().format(z.poc)}</td>
        <td>${escapeHtml(z.touches)}</td>
        <td>${fmtTs(z.confirmed_time)}</td>
      `;
      tr.addEventListener("click", () => openZone(z));
      tbody.appendChild(tr);

      if (idx < mobLim) {
        const card = document.createElement("div");
        card.className = "m-card";
        card.innerHTML = `
          <div class="m-card-top">
            <div class="m-card-title"><strong>${escapeHtml(kindText)}</strong> <span class="${cls}">${escapeHtml(dirText)}</span></div>
            <span>${escapeHtml(stateText)}</span>
          </div>
          <div class="m-card-grid">
            <div class="m-card-kv"><span>Границы</span>${signalPrice(state.symbol, z.bottom)}–${signalPrice(state.symbol, z.top)}</div>
            <div class="m-card-kv"><span>POC</span>${candleSeries.priceFormatter().format(z.poc)}</div>
            <div class="m-card-kv"><span>Касаний</span>${escapeHtml(z.touches)}</div>
          </div>
          ${tierHtml(z)}
          <div class="m-card-foot"><span>${escapeHtml(structText)}</span><span>${fmtTs(z.confirmed_time)}</span></div>
        `;
        card.addEventListener("click", () => openZone(z));
        cards.appendChild(card);
      }
    });
    appendLoadMoreButton(cards, "zones", rows.length, renderZonesTab);
  }

  function renderTradesTab() {
    const tr = state.tabData.trades;
    if (!tr) return;
    const kpiEl = document.getElementById("trades-kpis");
    const summaryEl = document.getElementById("trades-summary");
    const tbody = document.getElementById("trades-tbody");
    const cards = document.getElementById("trades-cards");

    const pnlCls = Number.isFinite(tr.net_pnl_usdt) && tr.net_pnl_usdt >= 0 ? "tag-bull" : "tag-bear";
    const pfTxt = Number.isFinite(tr.profit_factor) ? tr.profit_factor.toFixed(2) : "—";
    const wrTxt = tr.total_trades > 0 && Number.isFinite(tr.winrate_pct) ? `${tr.winrate_pct.toFixed(2)}%` : "—";

    kpiEl.innerHTML = `
      <div class="kpi-card"><div class="kpi-label">Закрытых сделок</div><div class="kpi-value">${escapeHtml(tr.total_trades)}</div></div>
      <div class="kpi-card"><div class="kpi-label">Winrate</div><div class="kpi-value">${wrTxt}</div></div>
      <div class="kpi-card"><div class="kpi-label">Profit Factor</div><div class="kpi-value">${pfTxt}</div></div>
      <div class="kpi-card"><div class="kpi-label">Max Drawdown</div><div class="kpi-value tag-bear">${safeFixed(tr.max_drawdown_usdt, 2)}</div></div>
      <div class="kpi-card"><div class="kpi-label">Net PnL</div><div class="kpi-value ${pnlCls}">${Number.isFinite(tr.net_pnl_usdt) ? (tr.net_pnl_usdt >= 0 ? "+" : "") + tr.net_pnl_usdt.toFixed(2) : "—"}</div></div>
    `;
    const recTxt = tr.last_reconcile_ms ? fmtTs(Math.floor(tr.last_reconcile_ms / 1000)) + " UTC" : "нет";
    const schemaTxt = tr.schema_version > 0 ? `схема v${tr.schema_version}` : "нет БД";
    const dbTxt = !tr.execution_available
      ? "execution.db отсутствует"
      : (tr.schema_version > 0 && tr.schema_version < 3)
        ? `Схема v${tr.schema_version}, исполнитель выключен`
        : `execution.db (${schemaTxt})`;
    const exCls = tr.executor_status === "ONLINE" ? "tag-bull" : "tag-bear";
    summaryEl.innerHTML = `${escapeHtml(dbTxt)} · pt-executor: <span class="${exCls}">${escapeHtml(tr.executor_status)}</span> (${escapeHtml(tr.executor_mode)}) · Сверка: ${recTxt}`;

    const f = state.filters;
    let rows = (tr.trades || []).filter((item) => {
      const isLong = item.side === "LONG" || item.side === "BUY";
      if (f.side === "LONG" && !isLong) return false;
      if (f.side === "SHORT" && isLong) return false;
      return true;
    });
    rows = sortItems(rows, "trades");
    document.getElementById("cnt-trades").textContent = String(rows.length);
    updateSortHeaders("trades");

    tbody.innerHTML = "";
    cards.innerHTML = "";
    if (rows.length === 0) {
      tbody.innerHTML = '<tr><td colspan="10" class="empty-muted">Нет закрытых сделок</td></tr>';
      cards.innerHTML = '<div class="empty-muted">Нет закрытых сделок</div>';
      return;
    }

    for (const item of rows) {
      const sideCls = item.side === "LONG" || item.side === "BUY" ? "tag-bull" : "tag-bear";
      const netCls = item.net_pnl >= 0 ? "tag-bull" : "tag-bear";
      const closedSec = Math.floor(item.closed_at_ms / 1000);
      const setup = [item.tf, item.setup_type, item.entry_origin, item.target_source].filter(Boolean).map(trEnum).join(" · ") || "—";
      const excursion = item.excursion_samples && Number.isFinite(item.mfe_pct) && Number.isFinite(item.mae_pct)
        ? item.mfe_pct.toFixed(2) + "% / " + item.mae_pct.toFixed(2) + "% (" + item.excursion_samples + ")" : "—";
      const row = document.createElement("tr");
      row.className = "clickable";
      row.innerHTML = `
        <td>${escapeHtml(item.trade_id.slice(0, 10))}</td>
        <td>${tickerHtml(item.symbol)}</td>
        <td class="${sideCls}">${escapeHtml(trEnum(item.side))}</td>
        <td>${fmtNum(item.entry_price)}</td>
        <td>${fmtNum(item.exit_price)}</td>
        <td>${fmtNum(item.amount, 4)}</td>
        <td class="${netCls}">${Number.isFinite(item.net_pnl) ? (item.net_pnl >= 0 ? "+" : "") + item.net_pnl.toFixed(2) : "—"}</td>
        <td>${escapeHtml(setup)}</td>
        <td>${escapeHtml(excursion)}</td>
        <td>${fmtTs(closedSec)}</td>
      `;
      row.addEventListener("click", () => selectView({ symbol: item.symbol, tf: item.tf || state.tf, market: "futures", focusTimeSec: closedSec }));
      tbody.appendChild(row);

      const card = document.createElement("div");
      card.className = "m-card";
      card.innerHTML = `
        <div class="m-card-top">
          <div class="m-card-title">${tickerHtml(item.symbol)} <span class="${sideCls}">${escapeHtml(trEnum(item.side))}</span></div>
          <strong class="${netCls}">${Number.isFinite(item.net_pnl) ? (item.net_pnl >= 0 ? "+" : "") + item.net_pnl.toFixed(2) + " USDT" : "—"}</strong>
        </div>
        <div class="m-card-grid">
          <div class="m-card-kv"><span>Вход</span>${fmtNum(item.entry_price)}</div>
          <div class="m-card-kv"><span>Выход</span>${fmtNum(item.exit_price)}</div>
          <div class="m-card-kv"><span>Объём</span>${fmtNum(item.amount, 4)}</div>
        </div>
        <div>${escapeHtml(setup)}</div><div>MFE / MAE · ${escapeHtml(excursion)}</div>
        <div class="m-card-foot"><span>${escapeHtml(item.trade_id.slice(0, 10))}</span><span>${fmtTs(closedSec)}</span></div>
      `;
      card.addEventListener("click", () => selectView({ symbol: item.symbol, tf: item.tf || state.tf, market: "futures", focusTimeSec: closedSec }));
      cards.appendChild(card);
    }
  }

  // Independent Tab Loaders (each with its own requestSeq + AbortController)
  function signalsUrl() {
    return "/api/signals?limit=300" + (state.filters.activeOnly ? "&active_only=true" : "") +
      (document.getElementById("flt-near").checked ? "&nearest=true" : "") +
      (state.filters.maxDistanceAtr ? "&max_distance_atr=" + state.filters.maxDistanceAtr : "");
  }

  async function loadSignalsTab() {
    if (state.tabAbort.signals) state.tabAbort.signals.abort();
    const ac = new AbortController();
    state.tabAbort.signals = ac;
    state.tabSeq.signals += 1;
    const seq = state.tabSeq.signals;
    try {
      const data = await apiJson(signalsUrl(), { signal: ac.signal });
      if (seq !== state.tabSeq.signals) return;
      state.tabData.signals = data.items || [];
      renderSignalsTab();
    } catch (e) { if (!e || e.name !== "AbortError") console.error(e); }
  }

  async function loadDivergencesTab(tf) {
    if (state.tabAbort.divergences) state.tabAbort.divergences.abort();
    const ac = new AbortController();
    state.tabAbort.divergences = ac;
    state.tabSeq.divergences += 1;
    const seq = state.tabSeq.divergences;
    try {
      const data = await apiJson(`/api/divergences?tf=${tf}&limit=120&bingx_only=${state.filters.bingxOnly}`, { signal: ac.signal });
      if (seq !== state.tabSeq.divergences || tf !== state.tf) return;
      state.tabData.divergences = data.items || [];
      state.tabMeta.divergences = {
        scanned_symbols: data.scanned_symbols || 0,
        total_symbols: data.total_symbols || 0,
        closed_bar_ts: data.closed_bar_ts || 0,
      };
      renderDivergencesTab();
    } catch (e) { if (!e || e.name !== "AbortError") console.error(e); }
  }

  async function loadPeakDumpTab(tf) {
    if (state.tabAbort.peakdump) state.tabAbort.peakdump.abort();
    const ac = new AbortController();
    state.tabAbort.peakdump = ac;
    state.tabSeq.peakdump += 1;
    const seq = state.tabSeq.peakdump;
    try {
      const query = new URLSearchParams({ tf, limit: 120, bingx_only: state.filters.bingxOnly });
      if (state.filters.grade !== "ALL") query.set("grade", state.filters.grade);
      if (state.filters.side !== "ALL") query.set("side", state.filters.side === "LONG" ? "DUMP" : "PEAK");
      const data = await apiJson(`/api/scanners/peak-dump?${query}`, { signal: ac.signal });
      if (seq !== state.tabSeq.peakdump || tf !== state.tf) return;
      state.tabData.peakdump = data.items || [];
      state.tabMeta.peakdump = {
        scanned_symbols: data.scanned_symbols || 0,
        total_symbols: data.total_symbols || 0,
        closed_bar_ts: data.closed_bar_ts || 0,
      };
      renderPeakDumpTab();
    } catch (e) { if (!e || e.name !== "AbortError") console.error(e); }
  }

  async function loadReversalTab() {
    if (state.tabAbort.reversal) state.tabAbort.reversal.abort();
    const ac = new AbortController();
    state.tabAbort.reversal = ac;
    state.tabSeq.reversal += 1;
    const seq = state.tabSeq.reversal;
    try {
      const [scanner, plans] = await Promise.allSettled([
        apiJson("/api/scanners/reversal?limit=120", { signal: ac.signal }),
        apiJson(`/api/spot-plans?bingx_only=${state.filters.bingxOnly}`, { signal: ac.signal }),
      ]);
      if (seq !== state.tabSeq.reversal || ac.signal.aborted) return;
      if (plans.status === "rejected") console.error(plans.reason);
      state.tabData.spotPlans = plans.status === "fulfilled" && plans.value ? plans.value : {error:true};
      if (scanner.status === "rejected") {
        renderSpotPlansPanel();
        throw scanner.reason;
      }
      const data = scanner.value;
      state.tabData.reversal = data.items || [];
      state.tabMeta.reversal = {
        bar_open_ms: data.bar_open_ms,
        scanned_symbols: data.scanned_symbols || 0,
        total_symbols: data.total_symbols || 0,
        closed_bar_ts: data.closed_bar_ts || 0,
      };
      renderReversalTab();
    } catch (e) { if (!e || e.name !== "AbortError") console.error(e); }
  }

  async function loadTradesAndHealth() {
    if (state.tabAbort.trades) state.tabAbort.trades.abort();
    const ac = new AbortController();
    state.tabAbort.trades = ac;
    state.tabSeq.trades += 1;
    const seq = state.tabSeq.trades;
    try {
      const [h, tr, ext] = await Promise.all([
        apiJson("/api/health", { signal: ac.signal }),
        apiJson("/api/trades", { signal: ac.signal }),
        apiJson("/api/external-feeds", { signal: ac.signal }).catch(() => ({})),
      ]);
      if (seq !== state.tabSeq.trades) return;
      state.lastHealth = h;
      state.lastHealthTsMs = Date.now();
      state.lastExternalFeeds = ext || {};
      state.tabData.trades = tr;
      renderStatusPills();
      renderTradesTab();
      if (state.lastDecisionTrace && state.lastDecisionTrace.market_context) {
        renderMarketState(state.lastDecisionTrace.market_context);
      }
    } catch (e) { if (!e || e.name !== "AbortError") console.error(e); }
  }

  function renderStatusPills() {
    const h = state.lastHealth;
    if (!h) return;
    const compatBanner = document.getElementById("api-compat-banner");
    if (compatBanner) {
      if (h.api_build && h.api_build !== EXPECTED_API_BUILD) {
        compatBanner.style.display = "block";
        compatBanner.textContent = `Внимание: версия API (${h.api_build}) отличается от версии интерфейса (${EXPECTED_API_BUILD}). Обновите страницу.`;
      } else {
        compatBanner.style.display = "none";
      }
    }
    const extraAge = Math.max(0, Date.now() - state.lastHealthTsMs);
    const barAge = (h.last_bar_age_ms || 0) + extraAge;
    const colFresh = barAge < 10 * 60 * 1000 && !(h.collector && h.collector.degraded);
    const colDot = colFresh ? "dot-live" : "dot-warn";
    collectorPill.innerHTML = `<span class="dot ${colDot}"></span> <strong class="tnum">${escapeHtml(h.market_symbols)}</strong> пар · бар <span class="tnum">${fmtAge(barAge)}</span>`;

    const ex = h.executor || { status: "OFFLINE", mode: "UNKNOWN", schema_version: 0 };
    const exOnline = ex.status === "ONLINE";
    const exDot = exOnline ? "dot-live" : "dot-off";
    const modeLbl = ex.mode && ex.mode !== "UNKNOWN" ? ex.mode : (ex.schema_version > 0 && ex.schema_version < 3 ? `v${ex.schema_version}` : "OMS");
    executorPill.innerHTML = `<span class="dot ${exDot}"></span> Схема v${escapeHtml(ex.schema_version)} · ${escapeHtml(ex.status === "OFFLINE" ? "Исполнитель выключен" : modeLbl + " " + ex.status)}`;
    if (macroPill) {
      const capEntry = state.lastExternalFeeds?.CRYPTOCAP || null;
      const cap = capEntry?.payload || null;
      const cme = state.lastExternalFeeds?.CME_BTC?.payload || null;
      const fetchedMs = Number(capEntry?.fetched_at_ms || 0);
      const ageMs = fetchedMs > 0 ? Math.max(0, Date.now() - fetchedMs) : null;
      const isStale = ageMs !== null && ageMs > 15 * 60 * 1000;
      const parts = [];
      if (cap && Number.isFinite(cap.btc_dominance_pct)) {
        parts.push(`BTC.D ${cap.btc_dominance_pct.toFixed(1)}%`);
      }
      if (cap && Number.isFinite(cap.stable_dominance_pct)) {
        parts.push(`STABLE.D ${cap.stable_dominance_pct.toFixed(1)}%`);
      }
      if (cap && Number.isFinite(cap.stable_mcap_delta_pct)) {
        parts.push(`Δ кап. USDT+USDC+DAI ${cap.stable_mcap_delta_pct.toFixed(2)}%`);
      }
      if (cme && cme.session_mode) {
        const cmeState = cme.is_closed ? "закр." : "откр.";
        parts.push(`CME ${String(cme.session_mode)} (${cmeState})`);
      }
      if (ageMs !== null) {
        parts.push(isStale ? `устар. ${fmtAge(ageMs)}` : fmtAge(ageMs));
      }
      macroPill.classList.toggle("chip-stale", isStale);
      macroPill.textContent = parts.length ? parts.join(" · ") : "Макро: ожидание фида";
    }
  }

  function clearLivePriceState() {
    state.lastPrice = null;
    state.lastPricePct24h = null;
    state.lastPriceTsMs = 0;
    chartLiveBadge.classList.remove("stale", "warn");
    chartLiveBadge.textContent = "…";
    chartAgeEl.textContent = "";
    if (state.livePriceLine) {
      try { candleSeries.removePriceLine(state.livePriceLine); } catch (_e) { /* ignore */ }
      state.livePriceLine = null;
    }
    candleSeries.applyOptions({ priceLineVisible: true, lastValueVisible: true });
    chartAgeEl.textContent = "—";
    updateReservedLabelPrices();
  }

  function syncPresetHighlight() {
    const keys = Object.keys(PRESETS.structure);
    document.getElementById("layer-reversal").closest("label").hidden = state.marketMode !== "spot";
    document.getElementById("layer-heatmap").closest("label").hidden = state.marketMode === "spot";
    document.getElementById("market-state-body").closest("details").hidden = state.marketMode === "spot";
    let matched = null;
    for (const [name, mask] of Object.entries(PRESETS)) {
      if (keys.every((k) => Boolean(state.layers[k]) === Boolean(mask[k]))) {
        matched = name;
        break;
      }
    }
    document.querySelectorAll(".preset-btn").forEach((b) => {
      b.classList.toggle("active", matched !== null && b.dataset.preset === matched);
    });
    const htfWrap = document.getElementById("layer-htf-1d-wrap");
    if (htfWrap) {
      htfWrap.style.display = (state.marketMode === "futures" && (state.tf === "1h" || state.tf === "4h")) ? "" : "none";
    }
  }

  function syncMobileNav(section) {
    document.querySelectorAll(".mnav-btn").forEach((b) => {
      b.classList.toggle("active", b.dataset.mnav === section);
    });
  }

  // Unified view selector (intent -> generation -> fetch -> validate -> commit)
  function selectView({
    symbol = state.symbol,
    tf = state.tf,
    market = state.marketMode,
    focusTimeSec = null,
    planId = null,
    barTs = null,
    enableLayer = null,
    forceScanners = false,
  } = {}) {
    const normMarket = market === "spot" || market === "spot1d" ? "spot" : "futures";
    const effTf = normMarket === "spot" ? "1d" : tf;
    const tfChanged = effTf !== state.tf;
    const symChanged = symbol !== state.symbol;
    const marketChanged = normMarket !== state.marketMode;

    if (marketChanged) {
      state.layersByMarket[state.marketMode] = { ...state.layers };
      state.layers = { ...state.layersByMarket[normMarket] };
      syncLayerCheckboxes();
    }
    if (enableLayer && Object.hasOwn(state.layers, enableLayer) && !state.layers[enableLayer]) {
      state.layers[enableLayer] = true;
      state.layersByMarket[normMarket] = { ...state.layers };
      syncLayerCheckboxes();
    }

    state.symbol = symbol;
    state.tf = effTf;
    state.marketMode = normMarket;
    if (normMarket === "futures") {
      state.prevFuturesTf = effTf;
    }
    document.getElementById("history-missing").hidden = true;
    if (state.historicalPlanId !== planId || state.historicalBarTs !== barTs) {
      state.lastDecisionTrace = null;
      clearPlanLines();
    }
    state.historicalPlanId = planId;
    state.historicalBarTs = barTs;
    state.planTimelineId = null;

    if (symChanged || marketChanged || tfChanged) {
      clearChartScene();
    }

    state.chartSeq += 1;
    const seq = state.chartSeq;

    searchInput.value = shortTicker(symbol);
    document.querySelectorAll(".tf-btn").forEach((b) => b.classList.toggle("active", b.dataset.tf === effTf));
    const segKey = normMarket === "spot" ? "spot1d" : "futures";
    document.querySelectorAll(".seg-btn").forEach((b) => b.classList.toggle("active", b.dataset.market === segKey));
    syncPresetHighlight();

    // On mobile, jumping to any symbol/card opens the chart and highlights "График"
    if (window.innerWidth <= 640) {
      syncMobileNav("chart");
      window.scrollTo({ top: 0, behavior: "smooth" });
    }

    loadChart(seq, symbol, effTf, focusTimeSec, { market: normMarket }).catch(console.error);
    loadDecisionTrace(symbol, effTf, { market: normMarket, planId, barTs }).catch(console.error);

    if ((tfChanged || forceScanners) && normMarket === "futures") {
      loadDivergencesTab(effTf);
      loadPeakDumpTab(effTf);
    }
  }

  function volumePoint(bar) {
    return {
      time: bar.time,
      value: bar.volume,
      color: bar.close >= bar.open ? "rgba(13, 131, 116, 0.45)" : "rgba(209, 59, 76, 0.45)",
    };
  }

  function finalizeClosedBar(bar) {
    const last = state.lastBars.at(-1);
    if (!last || bar.time <= last.time) return;
    const durationMs = bar.close_ts_ms + 1 - bar.time * 1000;
    const gap = (bar.time - last.time) * 1000 !== durationMs;
    state.lastBars.push(bar);
    state.barByTime.set(bar.time, bar);
    if (state.formingBar && state.formingBar.time !== bar.time) {
      // The collector can catch up after the next opening tick has already arrived.
      if (state.formingBar.time < bar.time) state.formingBar = null;
      const bars = state.formingBar ? [...state.lastBars, state.formingBar] : state.lastBars;
      const volBars = state.formingBar && !state.formingBar.provisional ? bars : state.lastBars;
      candleSeries.setData(bars);
      volSeries?.setData(volBars.map(volumePoint));
    } else {
      state.formingBar = null;
      candleSeries.update(bar);
      volSeries?.update(volumePoint(bar));
    }
    refreshHud();
    syncPlanOverlay();
    loadChart(state.chartSeq, state.symbol, state.tf, null, {
      preserveRange: true, resync: gap,
    }).catch(console.error);
    if (!state.historicalPlanId && !state.historicalBarTs) {
      loadDecisionTrace(state.symbol, state.tf).catch(console.error);
    }
  }

  function updateFormingBar(snapshot) {
    if (Number.isFinite(snapshot.server_now_ms)) state.serverOffsetMs = snapshot.server_now_ms - Date.now();
    let bar = snapshot.forming_bar;
    const last = state.lastBars.at(-1);
    // A close can reach SQLite before the next REST refresh. The placeholder is
    // display-only and is replaced wholesale by the first exchange kline.
    if (!bar && last && !state.formingBar && snapshot.closed_bar?.time === last.time) {
      const start = snapshot.closed_bar.close_ts_ms + 1;
      const duration = start - last.time * 1000;
      const now = Date.now() + state.serverOffsetMs;
      if (start <= now && now < start + duration) {
        const price = state.marketMode === "futures" && snapshot.price_ts_ms >= start
          ? snapshot.last_price || last.close : last.close;
        bar = { time: start / 1000, open_ts_ms: start, close_ts_ms: start + duration - 1,
          open: last.close, high: Math.max(price, last.close), low: Math.min(price, last.close),
          close: price, volume: 0, provisional: true };
      }
    }
    // Keep the expiring point until the collector confirms its OHLCV.
    if (bar && bar.time > state.lastBars.at(-1)?.time &&
        (!state.formingBar || bar.time === state.formingBar.time)) {
      state.formingBar = bar;
      if (state.marketMode === "futures" && bar.observed_ms > state.lastPriceTsMs) {
        state.lastPriceTsMs = bar.observed_ms;
        state.lastPrice = bar.close;
      }
      candleSeries.update(bar);
      if (!bar.provisional) volSeries?.update(volumePoint(bar));
      if (!state.barByTime.has(state.hoverTime)) refreshHud();
      syncPlanOverlay();
    }
    updateLivePriceLine();
  }

  function countdownText() {
    const last = state.lastBars.at(-1);
    if (!last) return "";
    const offset = Number.isFinite(state.serverOffsetMs) ? state.serverOffsetMs : 0;
    const now = Date.now() + offset;
    const step = ({ "1m": 1, "5m": 5, "15m": 15, "30m": 30, "1h": 60, "4h": 240, "1d": 1440 })[state.tf] * 60000;
    if (!Number.isFinite(step) || step <= 0) return "";
    const closeMs = Number(state.formingBar?.close_ts_ms);
    const target = Number.isFinite(closeMs) && closeMs > 0 ? closeMs + 1 : (Math.floor(now / step) + 1) * step;
    const remaining = target - now;
    if (!Number.isFinite(remaining)) return "";
    if (remaining <= 0) return "00:00 · закрытие…";
    const seconds = Math.ceil(remaining / 1000);
    const hours = state.tf === "4h" || state.tf === "1d";
    const pad = value => String(value).padStart(2, "0");
    const mm = Math.floor(seconds / 60);
    return (hours ? pad(Math.floor(mm / 60)) + ":" : "") +
      pad(hours ? mm % 60 : mm) + ":" + pad(seconds % 60);
  }

  function updateLivePriceLine() {
    const timer = countdownText();
    const label = timer ? "⏱ " + timer : "";
    if (chartCountdown.textContent !== label) chartCountdown.textContent = label;
    const spot = state.marketMode === "spot";
    const lastPrice = spot ? state.formingBar?.close : state.lastPrice || state.formingBar?.close;
    if (!lastPrice) {
      if (state.livePriceLine) {
        candleSeries.removePriceLine(state.livePriceLine);
        state.livePriceLine = null;
        candleSeries.applyOptions({ priceLineVisible: true, lastValueVisible: true });
      }
      return;
    }
    updateReservedLabelPrices();
    const title = spot ? timer : timer ? `Last · ${timer}` : "Last";
    if (state.livePriceLine) {
      state.livePriceLine.applyOptions({ price: lastPrice, title });
      return;
    }
    candleSeries.applyOptions({ priceLineVisible: false, lastValueVisible: false });
    state.livePriceLine = candleSeries.createPriceLine({
      price: lastPrice,
      color: "#14b8a6",
      lineWidth: 1,
      lineStyle: LightweightCharts.LineStyle.Dotted,
      axisLabelVisible: true,
      title,
    });
  }

  document.addEventListener("visibilitychange", () => {
    if (document.hidden || !state.committed) return;
    if (state.ws) {
      state.ws.onclose = state.ws.onmessage = state.ws.onopen = null;
      state.ws.close();
      state.ws = null;
    }
    clearLivePriceState();
    syncLiveWs();
    loadChart(++state.chartSeq, state.symbol, state.tf, null, {market: state.marketMode, preserveRange: true, resync: true}).catch(console.error);
  });

  const VALID_WS_TFS = new Set(["5m", "15m", "30m", "1h", "4h", "1d", "1w"]);

  function recordBarClosedRefresh(closeMap, tf, barCloseTs) {
    if (typeof tf !== "string" || !VALID_WS_TFS.has(tf)) return false;
    const closeKey = `${tf}:${barCloseTs}`;
    if (closeMap.get(tf) === closeKey) return false;
    closeMap.set(tf, closeKey);
    return true;
  }

  function syncLiveWs() {
    const subPayload = JSON.stringify({ symbol: state.symbol, tf: state.tf, market: state.marketMode });
    if (!state.committed) return;
    if (state.ws && state.ws.readyState === WebSocket.OPEN) {
      if (state.ws.subscription === subPayload) return;
      state.ws.subscription = subPayload;
      state.ws.send(subPayload);
      return;
    }
    if (state.ws && state.ws.readyState === WebSocket.CONNECTING) return;
    const proto = location.protocol === "https:" ? "wss:" : "ws:";
    const url = `${proto}//${location.host}/ws/live?symbol=${encodeURIComponent(state.symbol)}&tf=${state.tf}&market=${state.marketMode}`;
    try {
      const ws = new WebSocket(url);
      state.ws = ws;
      ws.subscription = subPayload;
      ws.onopen = () => {
        syncLiveWs();
      };
      ws.onmessage = (ev) => {
        const msg = JSON.parse(ev.data);
        if (msg.event === "plan_created") {
          clearTimeout(state.signalsRefreshTimer);
          state.signalsRefreshTimer = setTimeout(loadSignalsTab, 300);
          return;
        }
        // Handle explicit collector bar_closed broadcast (deduped by TF + close key!)
        if (msg.event === "bar_closed") {
          if (!recordBarClosedRefresh(state.lastRefreshedCloseKey, msg.tf, msg.bar_close_ts)) return;
          clearTimeout(state.signalsRefreshTimer);
          loadSignalsTab();
          if (msg.tf === state.tf && !state.historicalPlanId && !state.historicalBarTs) {
            loadDecisionTrace(state.symbol, state.tf).catch(console.error);
          }
          if (msg.tf === state.tf && state.marketMode === "futures") {
            loadDivergencesTab(state.tf);
            loadPeakDumpTab(state.tf);
          }
          if (msg.tf === "1d") {
            loadReversalTab();
          }
          return;
        }
        // Strictly validate market + symbol + tf
        if (!state.committed) return;
        const msgMarket = msg.market;
        if (msgMarket !== state.marketMode || msg.symbol !== state.symbol || msg.tf !== state.tf) return;
        if (msg.last_price > 0 && msg.price_ts_ms && msg.price_ts_ms >= state.lastPriceTsMs) {
          state.lastPrice = msg.last_price;
          state.lastPricePct24h = msg.price_change_pct_24h ?? null;
          const mc = state.lastDecisionTrace?.market_context;
          if (mc && msg.context) {
            Object.assign(mc, msg.context);
            renderMarketState(mc);
          }
          state.lastPriceTsMs = msg.price_ts_ms;
          updateReservedLabelPrices();
          const inst = state.instBySymbol.get(msg.symbol);
          if (inst) {
            inst.last_price = msg.last_price;
            if (state.lastPricePct24h !== null) inst.price_change_pct_24h = state.lastPricePct24h;
          }
        }
        if (msg.closed_bar) finalizeClosedBar(msg.closed_bar);
        updateFormingBar(msg);
        renderNearestZones();
        updateChartHeader();
      };
      ws.onclose = () => {
        state.ws = null;
        if (state.wsRetryTimer) clearTimeout(state.wsRetryTimer);
        state.wsRetryTimer = setTimeout(() => syncLiveWs(), 4000);
      };
    } catch (e) { console.error("WS init error:", e); }
  }

  // Presets helper (derived strictly from mask via syncPresetHighlight)
  function applyPreset(name) {
    const preset = PRESETS[name];
    if (!preset) return;
    const targetMarket = name === "bottom1d" ? "spot" : "futures";
    if (state.marketMode !== targetMarket) {
      state.layersByMarket[targetMarket] = { ...preset };
      selectView({ tf: targetMarket === "spot" ? "1d" : state.prevFuturesTf, market: targetMarket });
      return;
    }
    const missing = [];
    for (const [k, v] of Object.entries(preset)) {
      state.layers[k] = v;
      const el = document.getElementById(`layer-${k}`);
      if (el) el.checked = v;
      if (k !== "vrvp" && k !== "early_pp" && v && !state.loadedLayers.has(k)) missing.push(k);
    }
    state.layersByMarket[state.marketMode] = { ...state.layers };
    syncPresetHighlight();
    persistState();

    if (missing.length > 0) {
      Promise.all(missing.map((k) => fetchMissingLayer(k))).catch(console.error);
    } else {
      applyOverlays();
    }
  }

  // Filter visibility per active tab
  function syncFilterVisibility() {
    document.querySelectorAll("#scanner-filters [data-for]").forEach((el) => {
      const tabs = el.dataset.for.split(",");
      el.style.display = tabs.includes(state.activeTab) ? "" : "none";
    });
  }

  function rerenderActiveTab() {
    if (state.activeTab === "signals") renderSignalsTab();
    else if (state.activeTab === "divergences") renderDivergencesTab();
    else if (state.activeTab === "peakdump") renderPeakDumpTab();
    else if (state.activeTab === "reversal") renderReversalTab();
    else if (state.activeTab === "zones") renderZonesTab();
    else if (state.activeTab === "trades") renderTradesTab();
    else if (state.activeTab === "stats") loadStats();
  }

  // Sidebar resize & collapse (persisted in localStorage)
  const sidebarEl = document.getElementById("right-sidebar");
  const resizerEl = document.getElementById("sidebar-resizer");

  const savedW = Number(localStorage.getItem(LS.sidebarWidth));
  if (savedW >= 230 && savedW <= 440) sidebarEl.style.width = `${savedW}px`;
  if (localStorage.getItem(LS.sidebarCollapsed) === "1") {
    sidebarEl.classList.add("collapsed");
    resizerEl.classList.add("collapsed");
  }

  document.getElementById("sidebar-toggle").addEventListener("click", () => {
    const col = sidebarEl.classList.toggle("collapsed");
    resizerEl.classList.toggle("collapsed", col);
    localStorage.setItem(LS.sidebarCollapsed, col ? "1" : "0");
  });

  let isDragging = false;
  resizerEl.addEventListener("mousedown", (e) => {
    e.preventDefault();
    isDragging = true;
    resizerEl.classList.add("dragging");
  });
  window.addEventListener("mousemove", (e) => {
    if (!isDragging) return;
    const newW = Math.min(440, Math.max(230, window.innerWidth - e.clientX));
    sidebarEl.style.width = `${newW}px`;
  });
  window.addEventListener("mouseup", () => {
    if (!isDragging) return;
    isDragging = false;
    resizerEl.classList.remove("dragging");
    localStorage.setItem(LS.sidebarWidth, String(parseInt(sidebarEl.style.width, 10) || 290));
  });

  // Event bindings
  searchInput.addEventListener("focus", () => {
    state.kbIdx = 0;
    renderDropdown("");
    dropdown.classList.add("open");
  });
  searchInput.addEventListener("input", () => {
    state.kbIdx = 0;
    renderDropdown(searchInput.value);
    dropdown.classList.add("open");
  });
  searchInput.addEventListener("keydown", (e) => {
    const filtered = getFilteredInstruments(searchInput.value);
    if (e.key === "ArrowDown") {
      e.preventDefault();
      if (!dropdown.classList.contains("open")) {
        renderDropdown(searchInput.value);
        dropdown.classList.add("open");
      }
      state.kbIdx = filtered.length ? (state.kbIdx + 1) % filtered.length : -1;
      updateKbHighlight();
    } else if (e.key === "ArrowUp") {
      e.preventDefault();
      state.kbIdx = filtered.length ? (state.kbIdx - 1 + filtered.length) % filtered.length : -1;
      updateKbHighlight();
    } else if (e.key === "Escape") {
      dropdown.classList.remove("open");
      searchInput.blur();
    } else if (e.key === "Enter") {
      e.preventDefault();
      const pick = filtered[Math.max(0, state.kbIdx)] || filtered[0];
      if (pick) {
        dropdown.classList.remove("open");
        searchInput.blur();
        selectView({ symbol: pick.symbol });
      }
    }
  });

  document.addEventListener("click", (e) => {
    if (!e.target.closest(".search-wrap")) dropdown.classList.remove("open");
    if (!e.target.closest(".settings-wrap")) document.getElementById("settings-popover").classList.remove("open");
  });
  bingxFilter.addEventListener("change", () => { state.kbIdx = 0; renderDropdown(searchInput.value); });

  document.querySelectorAll(".seg-btn").forEach((btn) => {
    btn.addEventListener("click", () => {
      const m = btn.dataset.market;
      if (m === "spot1d") {
        selectView({ tf: "1d", market: "spot" });
      } else {
        selectView({ tf: state.prevFuturesTf || "1h", market: "futures" });
      }
    });
  });

  document.querySelectorAll(".tf-btn").forEach((btn) => {
    btn.addEventListener("click", () => selectView({ tf: btn.dataset.tf, market: "futures" }));
  });

  Object.keys(PRESETS.structure).forEach((key) => {
    const el = document.getElementById(`layer-${key}`);
    if (!el) return;
    el.addEventListener("change", () => {
      state.layers[key] = el.checked;
      state.layersByMarket[state.marketMode] = { ...state.layers };
      persistState();
      syncPresetHighlight();
      if (key !== "vrvp" && key !== "early_pp" && el.checked && !state.loadedLayers.has(key)) {
        fetchMissingLayer(key).catch(console.error);
      } else {
        applyOverlays();
      }
    });
  });

  document.querySelectorAll(".preset-btn").forEach((btn) => {
    btn.addEventListener("click", () => applyPreset(btn.dataset.preset));
  });

  document.getElementById("osc-toggle-btn").addEventListener("click", (e) => {
    state.oscHidden = !state.oscHidden;
    e.currentTarget.classList.toggle("active", state.oscHidden);
    applyOverlays();
  });

  const resizeChartToContainer = () => {
    const rect = chartEl.getBoundingClientRect?.();
    const w = Math.floor(rect?.width || chartEl.clientWidth || 0);
    const h = Math.floor(rect?.height || chartEl.clientHeight || 0);
    if (w > 0 && h > 0) chart.resize(w, h);
  };
  if (typeof ResizeObserver === "function") {
    new ResizeObserver(() => resizeChartToContainer()).observe(chartEl);
  }

  document.getElementById("fullscreen-btn").addEventListener("click", (e) => {
    state.fullscreen = !state.fullscreen;
    document.querySelector(".app-shell").classList.toggle("chart-fullscreen", state.fullscreen);
    e.currentTarget.classList.toggle("active", state.fullscreen);
    if (typeof requestAnimationFrame === "function") {
      requestAnimationFrame(() => resizeChartToContainer());
    } else {
      resizeChartToContainer();
    }
  });

  document.getElementById("autoscale-btn").addEventListener("click", () => resetAutoScale(150));
  document.getElementById("refresh-btn").addEventListener("click", () => {
    selectView({
      planId: state.historicalPlanId,
      focusTimeSec: state.historicalPlanId ? state.lastDecisionTrace?.bar_time : state.historicalBarTs / 1000,
      barTs: state.historicalBarTs,
    });
    loadSignalsTab();
    loadDivergencesTab(state.tf);
    loadPeakDumpTab(state.tf);
    loadReversalTab();
    loadTradesAndHealth();
    if (state.activeTab === "stats") loadStats(true);
  });

  chartEl.addEventListener("dblclick", () => resetAutoScale(150));
  document.addEventListener("keydown", (e) => {
    const tag = document.activeElement ? document.activeElement.tagName : "";
    if (tag === "INPUT" || tag === "SELECT" || tag === "TEXTAREA") return;
    if (e.key === "/") { e.preventDefault(); searchInput.focus(); searchInput.select(); }
    if (e.key === "a" || e.key === "A" || e.key === "ф" || e.key === "Ф") resetAutoScale(150);
    if (e.key === "f" || e.key === "F" || e.key === "а" || e.key === "А") {
      document.getElementById("fullscreen-btn").click();
    }
  });

  // Theme toggle (Dark Navy <-> Light)
  themeBtn.addEventListener("click", () => {
    state.theme = state.theme === "dark" ? "light" : "dark";
    localStorage.setItem(LS.theme, state.theme);
    document.documentElement.dataset.theme = state.theme;
    themeBtn.textContent = state.theme === "dark" ? "☾" : "☀";
    const t = THEMES[state.theme];
    chart.applyOptions({
      layout: t.layout,
      grid: t.grid,
      rightPriceScale: { borderColor: t.borderColor },
      timeScale: { borderColor: t.borderColor },
    });
    candleSeries.applyOptions({
      upColor: t.upColor,
      downColor: t.downColor,
      wickUpColor: t.wickUpColor,
      wickDownColor: t.wickDownColor,
      borderUpColor: t.borderUpColor,
      borderDownColor: t.borderDownColor,
    });
  });

  // Settings popover
  document.getElementById("settings-btn").addEventListener("click", (e) => {
    e.stopPropagation();
    document.getElementById("settings-popover").classList.toggle("open");
  });

  const optVol = document.getElementById("opt-volume-pane");
  optVol.checked = state.showVolumePane;
  optVol.addEventListener("change", () => {
    state.showVolumePane = optVol.checked;
    localStorage.setItem(LS.volumePane, optVol.checked ? "1" : "0");
    applyOverlays();
  });

  const optDec = document.getElementById("opt-decision-bar");
  const decBarEl = document.getElementById("decision-bar");
  optDec.checked = state.showDecisionBar;
  decBarEl.classList.toggle("hidden", !state.showDecisionBar);
  optDec.addEventListener("change", () => {
    state.showDecisionBar = optDec.checked;
    localStorage.setItem(LS.decisionBar, optDec.checked ? "1" : "0");
    decBarEl.classList.toggle("hidden", !optDec.checked);
  });

  document.getElementById("reset-layout-btn").addEventListener("click", () => {
    sidebarEl.style.width = "290px";
    sidebarEl.classList.remove("collapsed");
    resizerEl.classList.remove("collapsed");
    localStorage.removeItem(LS.sidebarWidth);
    localStorage.removeItem(LS.sidebarCollapsed);
  });

  document.getElementById("decision-mobile-toggle").addEventListener("click", () => {
    decExpandBtn.click();
  });

  const decExpandBtn = document.getElementById("decision-expand-btn");
  function syncDecisionCompact() {
    decBarEl.classList.toggle("mobile-open", state.decisionExpanded);
    decBarEl.classList.toggle("compact", !state.decisionExpanded);
    if (decExpandBtn) {
      decExpandBtn.textContent = state.decisionExpanded ? "Свернуть ▲" : "Подробнее ▼";
    }
  }
  syncDecisionCompact();
  if (decExpandBtn) {
    decExpandBtn.addEventListener("click", () => {
      state.decisionExpanded = !state.decisionExpanded;
      syncDecisionCompact();
      persistState();
    });
  }
  const backLatestBtn = document.getElementById("decision-back-latest");
  if (backLatestBtn) {
    backLatestBtn.addEventListener("click", () => {
      state.historicalPlanId = null;
      state.historicalBarTs = null;
      loadDecisionTrace(state.symbol, state.tf, { market: state.marketMode }).catch(console.error);
      resetAutoScale(150);
    });
  }

  // Bottom panel height resizer (persisted in localStorage)
  const bottomPanelEl = document.getElementById("bottom-panel");
  const bottomResizerEl = document.getElementById("bottom-resizer");
  const savedBottomH = Number(localStorage.getItem(LS.bottomHeight));
  if (savedBottomH >= 120 && savedBottomH <= 460) {
    bottomPanelEl.style.flexBasis = `${savedBottomH}px`;
  }
  let isBottomDragging = false;
  if (bottomResizerEl) {
    bottomResizerEl.addEventListener("mousedown", (e) => {
      e.preventDefault();
      bottomPanelEl.classList.remove("stats-expanded");
      isBottomDragging = true;
      bottomResizerEl.classList.add("dragging");
    });
    window.addEventListener("mousemove", (e) => {
      if (!isBottomDragging) return;
      const newH = Math.min(460, Math.max(120, window.innerHeight - e.clientY));
      bottomPanelEl.style.flexBasis = `${newH}px`;
    });
    window.addEventListener("mouseup", () => {
      if (!isBottomDragging) return;
      isBottomDragging = false;
      bottomResizerEl.classList.remove("dragging");
      localStorage.setItem(LS.bottomHeight, String(parseInt(bottomPanelEl.style.flexBasis, 10) || 200));
    });
  }

  // Bottom panel collapse & tabs
  document.getElementById("panel-toggle").addEventListener("click", (e) => {
    const collapsed = bottomPanelEl.classList.toggle("collapsed");
    e.currentTarget.textContent = collapsed ? "▲" : "▼";
  });

  function activateTab(tabKey, { syncMnav = true } = {}) {
    state.activeTab = tabKey;
    bottomPanelEl.classList.toggle("stats-expanded", tabKey === "stats");
    bottomPanelEl.classList.toggle("journal-tabs", ["stats", "trades"].includes(tabKey));
    bottomPanelEl.querySelector(".tab-body").scrollTo(0, 0);
    document.getElementById("scanner-filters").style.display = tabKey === "stats" ? "none" : "";
    document.querySelectorAll(".tab-btn").forEach((b) => b.classList.toggle("active", b.dataset.tab === tabKey));
    document.querySelectorAll(".tab-pane").forEach((p) => {
      p.style.display = p.id === `tab-${tabKey}` ? "block" : "none";
    });
    syncFilterVisibility();
    rerenderActiveTab();
    renderScannerMeta();
    const tab = document.querySelector(`.tab-btn[data-tab="${tabKey}"]`);
    if (tab) {
      const strip = tab.parentElement;
      if (tab.offsetLeft + tab.offsetWidth > strip.scrollLeft + strip.clientWidth || tab.offsetLeft < strip.scrollLeft) {
        strip.scrollLeft = tab.offsetLeft - 4;
      }
    }
    if (syncMnav && window.innerWidth <= 640) {
      if (tabKey === "signals") syncMobileNav("signals");
      else if (tabKey === "trades" || tabKey === "stats") syncMobileNav("trades");
      else syncMobileNav("scanners");
    }
    persistState();
  }

  document.querySelectorAll(".tab-btn").forEach((btn) => {
    btn.addEventListener("click", () => activateTab(btn.dataset.tab));
  });

  // Sticky mobile bottom navigation
  document.querySelectorAll(".mnav-btn").forEach((btn) => {
    btn.addEventListener("click", () => {
      syncMobileNav(btn.dataset.mnav);
      const target = btn.dataset.mnav;
      if (target !== "chart" && bottomPanelEl.classList.contains("collapsed")) {
        document.getElementById("panel-toggle").click();
      }
      if (target === "chart") {
        window.scrollTo({ top: 0, behavior: "smooth" });
      } else if (target === "signals") {
        activateTab("signals");
        bottomPanelEl.scrollIntoView({ behavior: "smooth" });
      } else if (target === "scanners") {
        activateTab(state.activeTab === "peakdump" || state.activeTab === "reversal" ? state.activeTab : "divergences");
        bottomPanelEl.scrollIntoView({ behavior: "smooth" });
      } else if (target === "trades") {
        activateTab(state.activeTab === "trades" ? "trades" : "stats");
        bottomPanelEl.scrollIntoView({ behavior: "smooth" });
      }
    });
  });

  // Sorting header clicks
  document.querySelectorAll(".tab-pane").forEach((pane) => {
    const tabKey = pane.id.replace("tab-", "");
    pane.querySelectorAll("th[data-sort]").forEach((th) => {
      th.addEventListener("click", () => {
        const col = th.dataset.sort;
        if (state.sort[tabKey].col === col) {
          state.sort[tabKey].dir *= -1;
        } else {
          state.sort[tabKey] = { col, dir: -1 };
        }
        rerenderActiveTab();
      });
    });
  });

  // Scanner filter inputs (persisted)
  const tierFilter = document.getElementById("flt-tier");
  const maxAtrFilter = document.getElementById("flt-distance");
  tierFilter.value = state.filters.tier;
  maxAtrFilter.value = state.filters.maxDistanceAtr;
  tierFilter.addEventListener("change", () => {
    state.filters.tier = tierFilter.value;
    persistState();
    rerenderActiveTab();
  });
  maxAtrFilter.addEventListener("change", () => {
    const threshold = maxAtrFilter.valueAsNumber;
    if (!(threshold > 0 && threshold <= 100)) {
      maxAtrFilter.value = state.filters.maxDistanceAtr;
      return;
    }
    state.filters.maxDistanceAtr = threshold;
    persistState();
    loadSignalsTab().catch(console.error);
    loadChart(state.chartSeq, state.symbol, state.tf, null, {preserveRange: state.committed}).catch(console.error);
    loadDecisionTrace(state.symbol, state.tf, {
      planId: state.historicalPlanId, barTs: state.historicalBarTs,
    }).catch(console.error);
  });
  const fltActiveEl = document.getElementById("flt-active");
  const fltSideEl = document.getElementById("flt-side");
  const fltGradeEl = document.getElementById("flt-grade");
  const fltBingxEl = document.getElementById("flt-bingx");
  document.getElementById("flt-near").addEventListener("change", loadSignalsTab);
  fltActiveEl.checked = Boolean(state.filters.activeOnly);
  fltSideEl.value = state.filters.side || "ALL";
  fltGradeEl.value = state.filters.grade || "ALL";
  fltBingxEl.checked = Boolean(state.filters.bingxOnly);

  fltActiveEl.addEventListener("change", (e) => {
    state.filters.activeOnly = e.target.checked;
    if (state.activeTab === "zones") renderZonesTab();
    persistState();
    loadSignalsTab();
  });
  fltSideEl.addEventListener("change", (e) => {
    state.filters.side = e.target.value;
    loadPeakDumpTab(state.tf);
    persistState();
    rerenderActiveTab();
  });
  fltGradeEl.addEventListener("change", (e) => {
    state.filters.grade = e.target.value;
    loadPeakDumpTab(state.tf);
    persistState();
    rerenderActiveTab();
  });
  fltBingxEl.addEventListener("change", (e) => {
    state.filters.bingxOnly = e.target.checked;
    state.tabData.spotPlans = null;
    void loadReversalTab();
    loadPeakDumpTab(state.tf);
    loadDivergencesTab(state.tf);
    persistState();
    rerenderActiveTab();
  });

  // 1-second live tick: snapshot age + collector age
  setInterval(() => {
    updateLivePriceLine();
    if (state.lastPriceTsMs > 0 && state.marketMode === "futures") {
      const ageMs = Math.max(0, Date.now() + state.serverOffsetMs - state.lastPriceTsMs);
      applyLiveFreshness(ageMs);
    }
    if (state.lastDecisionTrace) renderBarTime(state.lastDecisionTrace);
    if (state.lastDecisionTrace?.market_context) renderMarketState(state.lastDecisionTrace.market_context);
    if (state.lastHealth) renderStatusPills();
  }, 1000);

  // Periodic background refresh
  function refreshBackground() {
    loadTradesAndHealth().catch(console.error);
    loadSignalsTab().catch(console.error);
    if (!state.historicalBarTs && state.lastDecisionTrace?.active_plan) {
      loadDecisionTrace(state.symbol, state.tf, {
        planId: state.historicalPlanId, retry: 1,
      }).catch(console.error);
    }
    if (state.activeTab === "stats") loadStats(true).catch(console.error);
  }
  setInterval(refreshBackground, 20_000);

  // Bootstrap
  async function init() {
    syncLayerCheckboxes();
    syncPresetHighlight();
    activateTab(state.activeTab, { syncMnav: false });
    if (window.innerWidth <= 640) syncMobileNav("chart");
    document.querySelectorAll(".tf-btn").forEach((b) => b.classList.toggle("active", b.dataset.tf === state.tf));
    const segKey = state.marketMode === "spot" ? "spot1d" : "futures";
    document.querySelectorAll(".seg-btn").forEach((b) => b.classList.toggle("active", b.dataset.market === segKey));

    state.instruments = await apiJson("/api/instruments?limit=800");
    state.instBySymbol = new Map(state.instruments.map((i) => [i.symbol, i]));
    if (state.instruments.length > 0 && !state.instBySymbol.has(state.symbol)) {
      state.symbol = state.instruments[0].symbol;
      persistState();
    }
    searchInput.value = shortTicker(state.symbol);
    state.chartSeq += 1;
    await Promise.all([
      loadChart(state.chartSeq, state.symbol, state.tf, null, { market: state.marketMode }),
      loadDecisionTrace(state.symbol, state.tf, { market: state.marketMode }),
      loadSignalsTab(),
      loadDivergencesTab(state.tf),
      loadPeakDumpTab(state.tf),
      loadReversalTab(),
      loadTradesAndHealth(),
    ]);
  }

  init().catch((err) => {
    crosshairHud.textContent = `Ошибка загрузки: ${err.message}`;
    console.error(err);
  });
})();
