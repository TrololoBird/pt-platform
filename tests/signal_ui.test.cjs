const test = require("node:test");
const assert = require("node:assert/strict");
global.window = {};
require("../pt_platform/delivery/static/primitives.js");

test("RANGE_MIDDLE draws a dashed frame under candles and only labels above", () => {
  const p = new window.PTPrimitives.LiquidityDetectorPrimitive();
  const calls = [];
  const context = new Proxy({ measureText: () => ({ width: 42 }) }, {
    get: (obj, key) => obj[key] || ((...args) => calls.push([key, ...args])),
  });
  const target = { useBitmapCoordinateSpace: fn => fn({
    context, horizontalPixelRatio: 1, verticalPixelRatio: 1,
    mediaSize: { width: 400 }, bitmapSize: { width: 400, height: 150 },
  }) };
  p.attached({
    series: { priceToCoordinate: v => 150 - v, priceFormatter: () => ({format: String}) },
    chart: { timeScale: () => ({ timeToCoordinate: sec => sec }) },
  });
  p.setData([{ kind: "RANGE", state: "ACTIVE", top: 60, bottom: 50, poc: 55,
    start_time: -10, end_time: -1 }], true);
  p.setRange({ range_top: 90, range_bottom: 70, range_start_ts: 12000 });
  const layers = p.paneViews();
  assert.deepEqual(layers.map(v => v.zOrder()), ["bottom", "top"]);
  layers[0].renderer().draw(target);
  assert.ok(calls.some(([method, dash]) => method === "setLineDash" && dash.length));
  assert.ok(calls.some(([method, x, y, w, h]) => method === "strokeRect" && x === 12 && y === 60 && w === 388 && h === 20));
  assert.ok(!calls.some(([method]) => method === "fillText"));
  calls.length = 0;
  layers[1].renderer().draw(target);
  assert.ok(calls.some(([method, text, x]) => method === "fillText" && text === "База · POC 55" && x >= 6));
  assert.ok(!calls.some(([method]) => method === "strokeRect" || method === "fillRect"));
  p.setRange(null);
  calls.length = 0;
  layers[0].renderer().draw(target);
  assert.ok(!calls.some(([method]) => method === "strokeRect"));
});

test("outcomes distinguish unknown, zero, TP1 and conflicts", () => {
  require("../pt_platform/delivery/static/signal-stats.js");
  const { badge } = window.PTSignalStats;
  assert.match(badge("PENDING", null), /Ожидает/);
  assert.doesNotMatch(badge("EXPIRED_NO_FILL", null), /0\.0R/);
  assert.match(badge("ACTIVE", 0), /0\.0R/);
  assert.match(badge("ACTIVE", 0.8, true), /В работе \+0\.8R.*TP1 ✓/);
  assert.match(badge("HIT_SL", -1, false, true), /SL ✗ -1\.0R.*спорная свеча/);
  assert.match(badge("HIT_TP", 3.4), /TP ✓ \+3\.4R/);
  assert.match(badge("INCOMPLETE", null), /Неполные данные/);
});

test("Spot zone distance follows the forming close, ignoring the open and Futures ticker", () => {
  const { zoneDistancePct } = window.PTPrimitives;
  const chart = {
    marketMode: "spot", lastPrice: 105,
    lastBars: [{ close: 98 }], formingBar: { open: 98, close: 100 },
  };
  assert.equal(zoneDistancePct(chart, 95), -5);
  chart.formingBar.close = 125;
  assert.equal(zoneDistancePct(chart, 95), -24);
  chart.formingBar = null;
  assert.equal(zoneDistancePct(chart, 98), 0);
  chart.marketMode = "futures";
  assert.equal(zoneDistancePct(chart, 105), 0);
});

test("clustered divergences stay within two label heights of their pivots", () => {
  const primitive = new window.PTPrimitives.DivergenceRayPrimitive();
  const labels = [];
  const context = new Proxy({
    measureText: () => ({width: 35}),
    fillText: (text, x, y) => labels.push({x, y}),
  }, {get: (obj, key) => obj[key] || (() => {})});
  primitive.attached({series: {priceToCoordinate: v => v},
    chart: {timeScale: () => ({timeToCoordinate: v => v})}});
  primitive.setData(Array.from({length: 6}, (_, i) => ({
    kind: "HIDDEN_BULL", metric: "RSI", pivot1_time: 2, pivot2_time: 10 + 70*i,
    price1: 80, price2: 90,
  })), true);
  primitive.paneViews()[0].renderer().draw({useBitmapCoordinateSpace: fn => fn({
    context, horizontalPixelRatio: 1, verticalPixelRatio: 1,
    mediaSize: {width: 440}, bitmapSize: {width: 440, height: 200},
  })});
  assert.equal(labels.length, 6);
  assert.ok(labels.every(({x, y}) => x >= 6 && Math.abs(y - 90) <= 28));
});

function terminalFunctions(names, context = {}) {
  const src = require("node:fs").readFileSync(require.resolve("../pt_platform/delivery/static/app.js"), "utf8");
  const functions = names.map(name =>
    src.match(new RegExp("  function " + name + "\\([\\s\\S]*?\\n  }"))[0]);
  return require("node:vm").runInNewContext(functions.join("\n") + "\n({" + names.join(",") + "})", context);
}

test("FOGO prices use six catalog decimals in the chart and the signals table", () => {
  const symbol = "FOGO/USDT:USDT";
  const hud = {};
  const api = terminalFunctions(["signalPrice", "fmtNum", "compactVolume", "fmtCompactUsd", "renderCrosshairHud"], {
    state: {symbol, instBySymbol: new Map([[symbol,{price_precision: 6}]])}, crosshairHud: hud,
  });
  assert.equal(api.signalPrice(symbol, 0.001134), "0.001134");
  assert.equal(api.signalPrice(symbol, 0.001121), "0.001121");
  api.renderCrosshairHud({open: .001134, high: .001202, low: .001121, close: .001189, volume: 7436718602});
  assert.match(hud.textContent, /V 7.44B/);
  assert.match(hud.textContent, /O 0.001134.*H 0.001202.*L 0.001121.*C 0.001189/);
});

test("historical signal uses the same close boundary and setup as its outcome", () => {
  const api = terminalFunctions(["fmtTimeRangeUtc", "signalSetup"]);
  assert.equal(api.fmtTimeRangeUtc(1797776100,1797776999), "2026-12-20 14:15–14:30 UTC");
  assert.equal(api.signalSetup({meta: {structure: "PURE_BASE", structure_type: "TRAP"}}), "TRAP");
});

test("expanded trace explains candidate and MACD without empty trendline", () => {
  const labels = [];
  const api = terminalFunctions(["renderTraceFactors", "candidateRows", "fmtNum"], {
    document: {createElement: () => ({})}, trEnum: s => s,
  });
  api.renderTraceFactors({appendChild: el => labels.push(el.textContent)}, {
    higher_timeframes: {frames: [{tf: "1d", rsi: {rsi_value: 59.53, touches: 0}}]},
    macd: .001, macd_signal: .002, macd_div: ["REGULAR_BEAR"],
  });
  assert.ok(labels.includes("1D RSI 59.53 · без трендовой"));
  assert.match(labels.join(" "), /MACD.*гистограмма.*дивергенция/);
  const rows = api.candidateRows({direction:"SHORT", observed:{
    bottom:.3182237, top:.4332663, poc:.368891, entry:.368, structure:"TRAP",
    distance_pct:1.1, distance_atr:1.4,
  }}, 4);
  assert.match(rows.join(" "), /SHORT.*TRAP.*0.3182.*0.4333.*POC 0.3689.*1.10%.*1.40 ATR/);
});

test("published stop percentages can be reproduced from displayed prices", () => {
  const api = terminalFunctions(["planPrices","fmtNum"], {state:{instBySymbol:new Map()}});
  for (const [entry,sl,precision] of [[.0011337890625,.00112125,6],[.00939326171875,.0093265,5],
    [.01409601171875,.0138545,5],[.054873125,.053766,5]]) {
    const stop_pct = +(100*Math.abs(entry.toFixed(precision)-sl.toFixed(precision))/entry.toFixed(precision)).toFixed(2);
    const p = api.planPrices({entry_price:+entry.toFixed(precision),sl_price:+sl.toFixed(precision),price_precision:precision,stop_pct});
    assert.equal(p.stopPct, stop_pct.toFixed(2));
    assert.equal((100*Math.abs(p.entry-p.sl)/p.entry).toFixed(2), stop_pct.toFixed(2));
  }
});

test("Three Peak labels clear Last even on a compressed scale", () => {
  const p = new window.PTPrimitives.PeakDumpPrimitive();
  const labels = [];
  const context = new Proxy({measureText: () => ({width: 100}),
    fillText: (text,x,y) => labels.push({text,y:y-3.2})},
    {get:(obj,key)=>obj[key] || (()=>{})});
  p.attached({series:{priceToCoordinate:v=>110-v}, chart:{}});
  p.setReservedPrices([55]);
  p.setData({threshold_star_high:58,overheat_zone:56,interest_zone:54},true);
  p.paneViews()[0].renderer().draw({useBitmapCoordinateSpace:fn=>fn({
    context,horizontalPixelRatio:1,verticalPixelRatio:1,mediaSize:{width:400},
    bitmapSize:{height:240,width:400},
  })});
  assert.ok(labels[0].y < labels[1].y && labels[1].y < labels[2].y);
  assert.deepEqual(labels.map(l => l.text), ["Порог ★", "Зона перегрева", "Зона интереса"]);
  assert.ok(labels.every(l=>Math.abs(l.y-55)>=18 && l.y >= 8 && l.y <= 232));
});

test("heatmap ends swept pools at the sweep and extends only active pools", () => {
  const p = new window.PTPrimitives.HeatmapPrimitive();
  const rects = [];
  const band = { start_time: 12, price_low: 10, price_high: 12, price: 11, tier: "HIGH" };
  p.attached({
    series: { priceToCoordinate: v => v },
    chart: { timeScale: () => ({ timeToCoordinate: t => t }) },
  });
  p.setData([
    {...band, state: "SWEPT", end_time: 47, side: "LONG_LIQ"},
    {...band, state: "ACTIVE", side: "SHORT_LIQ"},
    {...band, state: "SWEPT", end_time: null},
  ], true);
  p.paneViews()[0].renderer().draw({useBitmapCoordinateSpace: draw => draw({
    horizontalPixelRatio: 2, verticalPixelRatio: 2,
    mediaSize: {width: 200}, bitmapSize: {width: 400},
    context: { save() {}, restore() {}, fillRect(x, y, w) { rects.push([x, x+w, this.fillStyle]); } },
  })});
  assert.deepEqual(rects.map(r => r.slice(0, 2)), [[24, 400], [24, 94]]);
  assert.match(rects[0][2], /16, 185, 129/);
  assert.match(rects[1][2], /239, 68, 68/);
});

test("peak badges preserve price order across reserved lines", () => {
  const {spreadLabels} = window.PTPrimitives;
  const items = [20,21,23].map(rawY => ({rawY}));
  const placed = spreadLabels(items,21,13,200,[40,65]);
  assert.deepEqual(placed.map(v=>v.rawY),[20,21,23]);
  assert.ok(placed.slice(1).every((v,i)=>v.y-placed[i].y>=21));
});

test("closed outcomes and HTF map have no timer or cooldown", () => {
  const app = require("node:fs").readFileSync("pt_platform/delivery/static/app.js","utf8");
  assert.doesNotMatch(app,/TTL|data-ttl-exp|COOLDOWN|Кулдаун по паре|expires_at_ms/);
  const trace = {metrics:{peak_level:76,higher_timeframes:{map:{below:{tf:"1d",structure:"PP_TRUE",price:52,distance_pct:20}}}},
    verdict_label:"Перегрев пампа · ждать проторговку или слом"};
  const render=()=>window.PTPrimitives.mapText(trace,String,String);
  assert.match(render(),/Peak & Dump 76 · Карта СТФ .*нет СТФ-уровней выше.*1d PP_TRUE 52/);
  trace.active_plan={outcome_status:"HIT_SL"};
  assert.doesNotMatch(render(),/Peak & Dump/);
});

test("signal stats summary separates incomplete_count, expired_no_fill_count, and oms_covered_count", () => {
  require("../pt_platform/delivery/static/signal-stats.js");
  const html = window.PTSignalStats.summary({
    total_signals: 10, filled_count: 5, fill_rate_pct: 50, active_count: 1,
    winrate_pct: 60, total_net_r: 2.5, oms_total_net_r: 1.8, avg_net_r: 0.5, oms_avg_net_r: 0.45,
    tp1_hit_count: 2, tp1_rate_pct: 40, oms_be_saved_count: 1, avg_mfe_r: 1.5, avg_mae_r: 0.6,
    pending_count: 2, cancelled_before_fill_count: 1, expired_no_fill_count: 1,
    incomplete_count: 1, closed_count: 4, tp_count: 2, sl_count: 2,
    oms_covered_count: 3, five_minute_count: 3, native_count: 1, excursion_count: 4,
    same_bar_conflict_count: 0, profit_factor_r: 2.0, oms_profit_factor_r: 1.8,
  });
  assert.match(html, /Не забраны 1/);
  assert.match(html, /Неполные данные 1/);
  assert.match(html, /Охват OMS 3/);
});

test("index splits layers into Prizrak core and auxiliary analysis with spot plans container", () => {
  const html = require("node:fs").readFileSync("pt_platform/delivery/static/index.html", "utf8");
  assert.match(html, /Основа Prizrak_Trade/);
  assert.match(html, /Вспомогательный анализ терминала/);
  assert.match(html, /id="spot-plans-panel"/);
  const app = require("node:fs").readFileSync("pt_platform/delivery/static/app.js", "utf8");
  assert.match(app, /\/api\/spot-plans/);
  assert.match(app, /chip-stale/);
});

test("renderSpotPlansPanel formats cash_reserve_pct as percentage points without double x100", () => {
  let rendered = "";
  const panel = {
    set innerHTML(v) { rendered = v; },
    get innerHTML() { return rendered; },
    querySelectorAll() { return []; },
  };
  const api = terminalFunctions(["renderSpotPlansPanel"], {
    state: {
      filters: { bingxOnly: false },
      tabData: {
        spotPlans: {
          items: [{
            symbol: "ETH/USDT", futures_symbol: "ETH/USDT:USDT", status: "NO_DEEPER_STRUCTURAL_LEVELS",
            pools: [{ pool: 1, target_price: 2000, level_source: "1D", weight: 0.3 }],
            target_x2_price: 4000, cash_reserve_pct: 70.0,
          }],
        },
      },
    },
    document: { getElementById: (id) => (id === "spot-plans-panel" ? panel : null) },
    isBingxSymbol: () => true,
    tickerHtml: (s) => s,
    fmtNum: String,
    escapeHtml: String,
    selectView() {},
  });
  api.renderSpotPlansPanel();
  assert.match(rendered, /30%/);
  assert.match(rendered, /Кэш-резерв: <strong>70%<\/strong>/);
  assert.doesNotMatch(rendered, /7000%/);
});

test("spot pool error and empty result are distinct", () => {
  const panel = {}, state = {tabData:{spotPlans:{error:true}}};
  const {renderSpotPlansPanel} = terminalFunctions(["renderSpotPlansPanel"], {
    state, document:{getElementById:()=>panel},
  });
  renderSpotPlansPanel();
  assert.match(panel.innerHTML, /Ошибка загрузки спот-пулов/);
  state.tabData.spotPlans = {items:[]};
  renderSpotPlansPanel();
  assert.match(panel.innerHTML, /Нет реальных нетестированных/);
});

test("only historical traces carry the archive label", () => {
  const el = {};
  const {renderBarTime} = terminalFunctions(["renderBarTime"], {
    document: {getElementById: () => el}, fmtTimeRangeUtc: () => "2026-12-21 11:00",
  });
  for (const tf of ["15m", "1d"]) {
    renderBarTime({mode:"historical", tf, bar_time:1});
    assert.match(el.textContent, /^Архив · /);
    renderBarTime({mode:"latest", tf, bar_time:1});
    assert.doesNotMatch(el.textContent, /Архив/);
  }
});

test("active filter reloads signals and immediately refreshes visible zones", () => {
  const state = {activeTab:"zones", filters:{activeOnly:false}};
  const near = {checked:false};
  const {signalsUrl} = terminalFunctions(["signalsUrl"], {
    state, document:{getElementById: () => near},
  });
  const app = require("node:fs").readFileSync(require.resolve("../pt_platform/delivery/static/app.js"), "utf8");
  const listener = app.match(/fltActiveEl\.addEventListener\("change",[\s\S]*?\n  }\);/)[0];
  const urls = [];
  const zones = [];
  let change;
  require("node:vm").runInNewContext(listener, {
    state, persistState() {},
    fltActiveEl:{addEventListener: (_, fn) => { change = fn; }},
    loadSignalsTab: () => urls.push(signalsUrl()),
    renderZonesTab: () => zones.push(state.filters.activeOnly),
  });
  change({target:{checked:true}});
  assert.deepEqual(zones, [true]);
  state.activeTab = "signals";
  near.checked = true;
  change({target:{checked:false}});
  change({target:{checked:true}});
  assert.deepEqual(zones, [true]);
  assert.deepEqual(urls, [
    "/api/signals?limit=300&active_only=true",
    "/api/signals?limit=300&nearest=true",
    "/api/signals?limit=300&active_only=true&nearest=true",
  ]);
});

test("stats handle unknown liquidity, unsigned MAE and seven PF columns", async () => {
  require("../pt_platform/delivery/static/signal-stats.js");
  const root = { addEventListener() {}, elements: { period: {}, tf: {}, bingx_only: {} } };
  global.document = { getElementById: () => root };
  try {
    const load = window.PTSignalStats.mount({
      apiJson: async () => ({
        summary: { avg_mae_r: 1.25 }, items: [], by_liquidity: [{ key: "—" }],
        by_tf: [], by_stop: [], by_structure: [], by_direction: [], top_losers: [], top_winners: [],
      }),
    });
    await load();
    assert.match(root.innerHTML, /<td>—<\/td>/);
    assert.match(root.innerHTML, /<th>PF<\/th>/);
    assert.match(root.innerHTML, /colspan="8" class="empty-muted">Нет входов/);
    assert.match(root.innerHTML, / \/ 1\.25R/);
  } finally {
    delete global.document;
  }
});

test("terminal escapes dynamic HTML and counts down one-minute bars", () => {
  const source = require("node:fs").readFileSync(require.resolve("../pt_platform/delivery/static/app.js"), "utf8");
  const read = name => source.match(new RegExp("  function " + name + "\\([^]*?\\n  }"))[0];
  const state = { tf: "1m", lastBars: [{}], serverOffsetMs: 0 };
  const { escapeHtml, countdownText } = Function("state",
    read("escapeHtml") + read("countdownText") + ";return {escapeHtml,countdownText}")(state);
  assert.equal(escapeHtml('"<img onerror=alert(1)>&\''), "&quot;&lt;img onerror=alert(1)&gt;&amp;&#39;");
  assert.match(countdownText(), /^\d\d:\d\d$/);
  state.tf = "invalid";
  assert.equal(countdownText(), "");
});

test("statistics render invalid API counts as missing and escape formatter output", async () => {
  require("../pt_platform/delivery/static/signal-stats.js");
  const root = { addEventListener() {}, elements: { period: {}, tf: {}, bingx_only: {} } };
  const malicious = '<img src=x onerror=alert(1)>';
  global.document = { getElementById: () => root };
  try {
    const load = window.PTSignalStats.mount({
      apiJson: async () => ({
        summary: { total_signals: malicious, pending_count: malicious, profit_factor_r: Infinity },
        items: [{ symbol: "BTC", tf: "1h", direction: "LONG", created_at_ms: 1 }],
        by_tf: [{ key: "1h", filled: malicious, closed: NaN }],
        by_liquidity: [], by_stop: [], by_direction: [], by_structure: [],
        top_losers: [], top_winners: [],
      }),
      shortTicker: () => malicious, fmtTs: () => malicious,
      trEnum: v => v, signalPrice: () => malicious,
    });
    await load();
    assert.equal(typeof root.innerHTML, "string");
    assert.doesNotMatch(root.innerHTML, /<img|undefined|NaN|Infinity/);
    assert.match(root.innerHTML, /&lt;img/);
  } finally {
    delete global.document;
  }
});

test("terminal date and age formatters reject malformed or nonfinite input", () => {
  const source = require("node:fs").readFileSync(require.resolve("../pt_platform/delivery/static/app.js"), "utf8");
  const read = name => source.match(new RegExp("  function " + name + "\\([^]*?\\n  }"))[0];
  const { fmtTs, fmtAge } = Function(read("fmtTs") + read("fmtAge") + ";return {fmtTs,fmtAge}")();
  for (const input of [Infinity, -Infinity, NaN, "bad", null, undefined]) {
    assert.equal(fmtTs(input), "\u2014");
    assert.equal(fmtAge(input), "\u2014");
  }
  assert.match(fmtTs(1797982200), /2026-12-22/);
  assert.equal(fmtAge(-1000), "0s");
});

test("plan autoscale retains Entry and SL while deferring a distant TP", () => {
  const {planAutoscale} = window.PTPrimitives;
  const info = {priceRange:{minValue:98,maxValue:102}, margins:{above:2,below:2}};
  const plan = {entry_price:100,sl_price:96,tp_price:180,meta:{tp1_price:120}};
  assert.deepEqual(planAutoscale(info, plan).priceRange, {minValue:96,maxValue:102});
  assert.deepEqual(planAutoscale(info, plan, true).priceRange, {minValue:96,maxValue:180});
  assert.deepEqual(planAutoscale(info, {...plan,tp_price:105,meta:{}}).priceRange,{minValue:96,maxValue:105});
});

test("plan marker timestamps use containing candle and reject missing history", () => {
  const {planEvents} = window.PTPrimitives;
  const bars = [1000,1900,2800].map(time=>({time,close_ts_ms:(time+900)*1000-1}));
  const plan={entry_price:100,sl_price:96,tp_price:110,filled_bar_ts:1050000,
    filled_at_ms:1099999,tp1_hit_at_ms:1999999,resolved_at_ms:2899999,resolved_price:96,
    outcome_status:"HIT_SL",outcome_r:-1,meta:{tp1_price:105}};
  const events=planEvents(plan,bars,900);
  assert.deepEqual(events.map(e=>[e.time,e.label,e.price]),[[1000,"IN",100],[1900,"TP1",105],[2800,"SL ✗ -1.0R",96]]);
  assert.deepEqual(planEvents({...plan,filled_bar_ts:1000,filled_at_ms:1999},bars,900).map(e=>e.label),["TP1","SL ✗ -1.0R"]);
});

test("offscreen TP badge gives direction and honest price distance", () => {
  const {offscreenPlanBadges}=window.PTPrimitives;
  const plan={entry_price:100,tp_price:180};
  assert.deepEqual(offscreenPlanBadges(plan,{tpY:-120},300,String,100),{top:"TP 180 · 80.00%"});
  assert.deepEqual(offscreenPlanBadges({...plan,tp_price:40},{tpY:370},300,String,100),{bottom:"TP 40 · 60.00%"});
  assert.deepEqual(offscreenPlanBadges(plan,{tpY:120},300),{});
});

test("source zone label and range are drawn from persisted geometry",()=>{
  const p=new window.PTPrimitives.PlanOverlayPrimitive();
  const calls=[];
  const context=new Proxy({measureText:()=>({width:90})},{get:(o,k)=>o[k]||((...args)=>calls.push([k,...args]))});
  p.attached({series:{priceToCoordinate:v=>150-v,priceFormatter:()=>({format:String})},chart:{timeScale:()=>({timeToCoordinate:v=>v})}});
  p.setData({entry_price:90,tp_price:100,created_at_ms:3700000,
    meta:{zone_bottom:89,zone_top:91,zone_poc:90}},[{time:390,price:89,label:"SL ✗ -1.0R"}],{tf:"1h",source:"HTF_POC",bottom:95,top:105,poc:100,start_time:60,confirmed_time:100});
  for (const view of p.paneViews()) view.renderer().draw({useBitmapCoordinateSpace:fn=>fn({context,horizontalPixelRatio:1,verticalPixelRatio:1,mediaSize:{width:400,height:200},bitmapSize:{width:400,height:200}})});
  assert.ok(calls.some(([fn,x,y,w,h])=>fn==="strokeRect"&&x===60&&y===45&&w===340&&h===10));
  assert.ok(calls.some(([fn,label])=>fn==="fillText"&&label.includes("Исходная зона плана")));
  assert.ok(calls.some(([fn,label,x])=>fn==="fillText"&&label.startsWith("SL")&&x+90<240));
  assert.ok(calls.some(([fn,label])=>fn==="fillText"&&label.includes("Цель · 1h POC")));
});

test("historical view fits signal, actual fill and exit beyond old publication window",()=>{
  const bars=Array.from({length:140},(_,i)=>({time:900*(i+1),close_ts_ms:900*(i+2)*1000-1}));
  const plan={plan_id:"p",strategy_bar_ts:900000,entry_price:100,sl_price:96,tp_price:180,
    filled_at_ms:bars[45].close_ts_ms, filled_bar_ts:bars[45].time*1000,
    resolved_at_ms:bars[110].close_ts_ms,resolved_price:96,outcome_status:"HIT_SL"};
  const state={tf:"15m",committed:true,historicalPlanId:"p",planTimelineId:null,
    lastDecisionTrace:{active_plan:plan},lastBars:bars,barByTime:new Map(bars.map(b=>[b.time,b]))};
  const ranges=[], missing={};
  const {fitPlanTimeline}=terminalFunctions(["fitPlanTimeline"],{state,window,
    chart:{timeScale:()=>({setVisibleRange:r=>ranges.push(r)}),priceScale:()=>({setAutoScale(){}})},
    document:{getElementById:()=>missing}});
  fitPlanTimeline();
  assert.equal(ranges.length,1);
  assert.ok(ranges[0].from<=bars[0].time && ranges[0].to>=bars[110].time);
  assert.equal(missing.hidden,true);
  fitPlanTimeline();
  assert.equal(ranges.length,1);
  state.planTimelineId=null;
  plan.resolved_at_ms=bars.at(-1).close_ts_ms+900000;
  fitPlanTimeline();
  assert.equal(missing.hidden,false);
});

test("chart overlay paints actual IN, TP1 and stop marker text at event candles",()=>{
  const labels=[];
  const context=new Proxy({measureText:()=>({width:54}),fillText:(t,x,y)=>labels.push([t,x,y])},
    {get:(o,k)=>o[k]||(()=>{})});
  const p=new window.PTPrimitives.PlanOverlayPrimitive();
  p.attached({series:{priceToCoordinate:v=>140-v,priceFormatter:()=>({format:String})},
    chart:{timeScale:()=>({timeToCoordinate:v=>v})}});
  p.setData({entry_price:100,tp_price:120},
    [{time:30,price:100,label:"IN",color:"blue"},
     {time:110,price:110,label:"TP1",color:"teal"},
     {time:190,price:96,label:"SL ✗ -1.0R",color:"red"}],null);
  p.paneViews()[1].renderer().draw({useBitmapCoordinateSpace:fn=>fn({context,
    horizontalPixelRatio:1,verticalPixelRatio:1,mediaSize:{width:400,height:200},
    bitmapSize:{width:400,height:200}})});
  assert.deepEqual(labels.map(([t])=>t),["IN · 100","TP1 · 110","SL ✗ -1.0R · 96"]);
});

test("stats disclose excluded fee-based excursions and unknown units", async () => {
  require("../pt_platform/delivery/static/signal-stats.js");
  const root = { addEventListener() {}, elements: { period: {}, tf: {}, bingx_only: {} } };
  global.document = { getElementById: () => root };
  try {
    const item = { symbol: "BTC", tf: "15m", direction: "LONG", created_at_ms: 1,
      mfe_r: 5, mae_r: 0.96, status: "HIT_SL" };
    const base = { summary: { closed_count: 2, excursion_count: 1, fee_denom_excursion_count: 1 },
      items: [{ ...item, excursion_formula: "fee_denom" },
        { ...item, excursion_formula: "price_risk", mfe_r: 2, mae_r: 1 }],
      by_liquidity: [], by_tf: [], by_stop: [], by_structure: [], by_direction: [],
      top_losers: [], top_winners: [] };
    let payload = base;
    const load = window.PTSignalStats.mount({
      apiJson: async () => payload, shortTicker: v => v, fmtTs: v => v,
      trEnum: v => v, signalPrice: (_, v) => v,
    });
    await load();
    assert.match(root.innerHTML, /1 неподтверждённых исключено из среднего/);
    assert.match(root.innerHTML, /Старые единицы/);
    assert.doesNotMatch(root.innerHTML, /0\.96R/);
    assert.match(root.innerHTML, /\+2\.00R \/ 1\.00R/);
    payload = { ...base, summary: { closed_count: 1 }, items: [item] };
    await load();
    assert.match(root.innerHTML, /Старый API: единицы MFE\/MAE могут быть смешаны/);
    assert.match(root.innerHTML, /Формула не подтверждена/);
    assert.doesNotMatch(root.innerHTML, /0\.96R/);
  } finally {
    delete global.document;
  }
});

test("toX interpolates interior gaps, target badge stays bottom for SHORT, countdown and stats guard bad values", () => {
  const { toX } = window.PTPrimitives;
  const chart = { timeScale: () => ({ timeToCoordinate: t => ({ 100: 10, 200: 50 }[t] ?? null) }) };
  const series = { data: () => [{ time: 100 }, { time: 200 }] };
  assert.equal(toX(chart, series, 150, 400), 30);

  const btn = { style: {}, hidden: true };
  const state = { expandPlanTarget: false, planLines: { planId: "p1" } };
  const {setTargetEdgeBadge} = terminalFunctions(["setTargetEdgeBadge"], { state, edgeButtons:{bottom:btn} });
  setTargetEdgeBadge({ bottom: "TP" }, 200);
  assert.equal(btn.style.top, "196px");
  assert.equal(btn.style.transform, "translateY(-100%)");
  state.expandPlanTarget = true;
  state.expandedFrom = "bottom";
  setTargetEdgeBadge(null, 200);
  assert.equal(btn.hidden, false);
  assert.equal(btn.textContent,"По свечам");

  const api = terminalFunctions(["countdownText", "fmtTimeRangeUtc", "trEnum"], {
    state: { lastBars: [{ time: 100 }], tf: "1h", serverOffsetMs: NaN, formingBar: { close_ts_ms: NaN } },
    ENUM_RU: { LONG: "Лонг" },
  });
  assert.doesNotMatch(api.countdownText(), /NaN/);
  assert.equal(api.fmtTimeRangeUtc(Infinity, 10), "—");
  assert.equal(api.trEnum("toString"), "toString");
});

test("index cache keys match current bytes of all first-party frontend assets", () => {
  const fs = require("node:fs");
  const path = require("node:path");
  const crypto = require("node:crypto");
  const dir = path.join(__dirname, "../pt_platform/delivery/static");
  const index = fs.readFileSync(path.join(dir, "index.html"), "utf8");
  for (const asset of ["styles.css", "primitives.js", "signal-stats.js", "app.js"]) {
    const hash = crypto.createHash("sha256").update(fs.readFileSync(path.join(dir, asset))).digest("hex").slice(0, 12);
    assert.ok(index.includes("/static/" + asset + "?v=" + hash + '"'), "stale cache key: " + asset);
  }
});

test("app.js translates RANGE as Боковик and signal-stats renders 5 new diagnostic tables escaped", async () => {
  const appSrc = require("node:fs").readFileSync(require.resolve("../pt_platform/delivery/static/app.js"), "utf8");
  const enumDecl = appSrc.match(/  const ENUM_RU = \{[\s\S]*?\n  \};/)[0];
  const ENUM_RU = require("node:vm").runInNewContext(enumDecl + "\nENUM_RU");
  assert.equal(ENUM_RU.RANGE, "Боковик");
  assert.equal(ENUM_RU.SETUP2_RANGE, "Сетап 2 (граница)");
  assert.equal(ENUM_RU.PURE_BASE, "Чистая база");

  require("../pt_platform/delivery/static/signal-stats.js");
  const root = { addEventListener() {}, elements: { period: {}, tf: {}, bingx_only: {} } };
  global.document = { getElementById: () => root };
  try {
    const load = window.PTSignalStats.mount({
      apiJson: async () => ({
        summary: { closed_count: 1, excursion_count: 1, total_net_r: 1.0, oms_total_net_r: 1.5, oms_avg_net_r: 1.5, oms_be_saved_count: 1, oms_profit_factor_r: 2.5 },
        items: [],
        by_tf: [],
        by_direction: [],
        by_stop: [],
        by_liquidity: [],
        by_structure: [],
        top_losers: [],
        top_winners: [],
        by_tf_structure: [{ key: "15m|<b>PURE_BASE</b>", filled: 2, closed: 1, winrate_pct: 50, total_net_r: 1.0, oms_total_net_r: 1.4, profit_factor_r: 2.0, avg_mfe_r: 1.5 }],
        by_target_source: [{ key: "HTF_POC", filled: 2, closed: 1 }],
        by_exchange: [{ key: "BINGX", filled: 1, closed: 1 }, { key: "BINANCE_ONLY", filled: 1, closed: 0 }],
        by_bb_squeeze: [{ key: "SQUEEZE", filled: 1, closed: 1 }],
        by_htf_1d_bb_squeeze: [{ key: "NO_SQUEEZE", filled: 1, closed: 1 }],
      }),
      trEnum: v => v,
      shortTicker: v => v,
    });
    await load();
    for (const heading of ["ТФ × Структура", "Источник цели", "Биржа", "Сжатие BB (ТФ)", "Сжатие BB (1D)"]) {
      assert.ok(root.innerHTML.includes(`<th>${heading}</th>`), "missing heading: " + heading);
    }
    assert.ok(root.innerHTML.includes("15m · &lt;b&gt;PURE_BASE&lt;/b&gt;"));
    assert.ok(root.innerHTML.includes("POC старшего ТФ"));
    assert.ok(root.innerHTML.includes("BingX LIVE"));
    assert.ok(root.innerHTML.includes("Модели: Static Full и OMS (50% TP1 + БУ)"));
    assert.ok(root.innerHTML.includes("Итого R (OMS 50% TP1 + БУ)"));
    assert.ok(root.innerHTML.includes("+1.40R"));
    assert.ok(root.innerHTML.includes("Только Binance"));
    assert.ok(root.innerHTML.includes("Сжатие BB"));
    assert.ok(root.innerHTML.includes("Без сжатия"));
  } finally {
    delete global.document;
  }
});

test("renderReversalTab BingX filter checks futures_symbol rather than spot symbol", () => {
  const mkEl = () => ({
    innerHTML: "",
    textContent: "",
    children: [],
    addEventListener(event, fn) { this[event] = fn; },
    appendChild(c) { this.children.push(c); },
  });
  const els = {
    "rev-tbody": mkEl(),
    "rev-cards": mkEl(),
    "cnt-reversal": mkEl(),
  };
  const reversalRows = [
    { symbol: "BTC/USDT", futures_symbol: "BTC/USDT:USDT", close: 95000, macro_floor: 90000, drawdown_pct: 12, capitulation: 40, status: "ACCUM" },
    { symbol: "ALT/USDT", futures_symbol: "ALT/USDT:USDT", close: 10, macro_floor: 8, drawdown_pct: 20, capitulation: 60, status: "CAPIT" },
    { symbol: "SPOTONLY/USDT", futures_symbol: null, close: 5, macro_floor: 4, drawdown_pct: 30, capitulation: 70, status: "CAPIT" },
  ];
  let selection;
  const state = {
    tabMeta: {reversal: {bar_open_ms: 1797984000000}},
    filters: { bingxOnly: true },
    tabData: { reversal: reversalRows },
    mobileLimit: {},
    instBySymbol: new Map([
      ["BTC/USDT:USDT", { tradable_on_bingx: true }],
      ["ALT/USDT:USDT", { tradable_on_bingx: false }],
    ]),
  };
  const api = terminalFunctions(["isBingxSymbol", "renderSpotPlansPanel", "renderReversalTab"], {
    state,
    MOBILE_PAGE_SIZE: 50,
    document: { getElementById: (id) => els[id] || mkEl(), createElement: () => mkEl() },
    sortItems: (rows) => rows,
    updateSortHeaders() {},
    appendLoadMoreButton() {},
    renderScannerMeta() {},
    tickerHtml: (s) => s,
    fmtNum: String,
    safeFixed: (v, d) => Number(v).toFixed(d),
    escapeHtml: String,
    selectView(opts) { selection = opts; },
  });
  api.renderReversalTab();
  assert.equal(els["cnt-reversal"].textContent, "1");
  assert.equal(els["rev-tbody"].children.length, 1);
  for (const id of ["rev-tbody", "rev-cards"]) {
    els[id].children[0].click();
    assert.equal(selection.enableLayer, "reversal");
    assert.equal(selection.barTs, 1797984000000);
  }
  assert.match(els["rev-tbody"].children[0].innerHTML, /BTC\/USDT:USDT/);
});

test("PP_EARLY is hidden by default and rendered as informational when enabled", () => {
  const p = new window.PTPrimitives.LiquidityDetectorPrimitive();
  const labels = [];
  const fills = [];
  const context = new Proxy({
    measureText: () => ({ width: 50 }),
    fillText: (text) => labels.push(text),
    fillRect: function (...args) { fills.push([this.fillStyle, ...args]); },
  }, { get: (obj, key) => obj[key] || (() => {}) });
  const target = {
    useBitmapCoordinateSpace: (fn) => fn({
      context, horizontalPixelRatio: 1, verticalPixelRatio: 1,
      mediaSize: { width: 400 }, bitmapSize: { width: 400, height: 150 },
    }),
  };
  p.attached({
    series: { priceToCoordinate: (v) => 150 - v, priceFormatter: () => ({ format: String }) },
    chart: { timeScale: () => ({ timeToCoordinate: (sec) => sec }) },
  });
  const zones = [
    { kind: "PP", structure: "PP_EARLY", direction: "BULL", state: "ACTIVE", top: 60, bottom: 50, poc: 55, start_time: 10, end_time: 20 },
    { kind: "PP", structure: "PP_TRUE", direction: "BEAR", state: "ACTIVE", top: 90, bottom: 80, poc: 85, start_time: 30, end_time: 40 },
  ];
  p.setData(zones, true);
  p.paneViews().forEach((v) => v.renderer().draw(target));
  assert.equal(labels.includes("Ранний ПП (инфо)"), false);
  assert.equal(labels.includes("ПП"), true);

  labels.length = 0;
  fills.length = 0;
  p.setData(zones, true, [], false, true);
  p.paneViews().forEach((v) => v.renderer().draw(target));
  assert.equal(labels.includes("Ранний ПП (инфо)"), true);
  assert.ok(fills.some(([style]) => String(style).includes("148, 163, 184")));
});

test("renderZonesTab unifies Russian labels on desktop/mobile and filters PP_EARLY by layer toggle", () => {
  const mkEl = () => ({
    innerHTML: "", textContent: "", children: [],
    addEventListener() {}, appendChild(c) { this.children.push(c); },
  });
  const els = { "zones-tbody": mkEl(), "zones-cards": mkEl(), "cnt-zones": mkEl() };
  const appSrc = require("node:fs").readFileSync(require.resolve("../pt_platform/delivery/static/app.js"), "utf8");
  const enumDecl = appSrc.match(/  const ENUM_RU = \{[\s\S]*?\n  \};/)[0];
  const ENUM_RU = require("node:vm").runInNewContext(enumDecl + "\nENUM_RU");
  const state = {
    symbol: "BTC/USDT:USDT",
    filters: { activeOnly: false, side: "ALL" },
    layers: { early_pp: false },
    tabData: {
      zones: [
        { kind: "PP", structure: "PP_EARLY", direction: "BULL", state: "ACTIVE", bottom: 10, top: 12, poc: 11, touches: 1, confirmed_time: 100 },
        { kind: "PP", structure: "PP_TRUE", direction: "BULL", state: "ACTIVE", bottom: 20, top: 22, poc: 21, touches: 1, confirmed_time: 200 },
        { kind: "BASE", structure: "PURE_BASE", direction: "BEAR", state: "TRAP", bottom: 30, top: 32, poc: 31, touches: 4, confirmed_time: 300 },
      ],
    },
    mobileLimit: {},
  };
  const api = terminalFunctions(["trEnum", "renderZonesTab", "tierMatches", "tierHtml"], {
    state, ENUM_RU, MOBILE_PAGE_SIZE: 50,
    document: { getElementById: (id) => els[id] || mkEl(), createElement: () => mkEl() },
    sortItems: (rows) => rows,
    updateSortHeaders() {},
    appendLoadMoreButton() {},
    signalPrice: (_, v) => String(v),
    candleSeries: { priceFormatter: () => ({ format: String }) },
    fmtTs: String,
    escapeHtml: (v) => String(v ?? "—").replaceAll("<", "&lt;").replaceAll(">", "&gt;"),
    centerOnTime() {},
  });

  api.renderZonesTab();
  assert.equal(els["cnt-zones"].textContent, "2");
  const mobHtml = els["zones-cards"].children.map((c) => c.innerHTML).join(" ");
  assert.match(mobHtml, /ПереПриор/);
  assert.match(mobHtml, /Активна/);
  assert.match(mobHtml, /Ловушка/);
  assert.match(mobHtml, /Чистая база/);
  assert.doesNotMatch(mobHtml, /\b(PP_TRUE|PURE_BASE|PP_EARLY)\b/);

  state.layers.early_pp = true;
  api.renderZonesTab();
  assert.equal(els["cnt-zones"].textContent, "3");
  const mobWithEarly = els["zones-cards"].children.map((c) => c.innerHTML).join(" ");
  assert.match(mobWithEarly, /Ранний ПП \(инфо\)/);
  assert.match(mobWithEarly, /Инфо/);
});

test("renderSignalsTab and planBadge propagate same_bar_conflict to desktop rows and mobile cards", () => {
  require("../pt_platform/delivery/static/signal-stats.js");
  const mkEl = () => {
    const q = { textContent: "", title: "" };
    return {
      innerHTML: "", textContent: "", children: [], checked: false,
      addEventListener() {}, appendChild(c) { this.children.push(c); },
      querySelector() { return q; },
    };
  };
  const els = { "signals-tbody": mkEl(), "signals-cards": mkEl(), "cnt-signals": mkEl(), "flt-near": mkEl() };
  const state = {
    filters: { activeOnly: false, side: "ALL", bingxOnly: false },
    tabData: {
      signals: [{
        plan_id: "p_conflict", symbol: "BTC/USDT:USDT", tf: "15m", direction: "SHORT",
        entry_mode: "POST_ONLY", entry_price: 100, sl_price: 101, tp_price: 95,
        created_at_ms: 1000, outcome_status: "HIT_SL", outcome_r: -1,
        outcome_tp1_hit: false, same_bar_conflict: true,
        meta: { net_rr: 4.5, policy_version: "profile-2026" },
      }],
    },
    mobileLimit: {},
  };
  const api = terminalFunctions(["planBadge", "renderSignalsTab", "tierMatches", "tierHtml"], {
    state, window, MOBILE_PAGE_SIZE: 50,
    document: { getElementById: (id) => els[id] || mkEl(), createElement: () => mkEl() },
    sortItems: (rows) => rows,
    updateSortHeaders() {},
    appendLoadMoreButton() {},
    tickerHtml: (s) => s,
    signalPrice: (_, v) => String(v),
    planPrices: (s) => ({ entry: String(s.entry_price), sl: String(s.sl_price), stopPct: "1.00" }),
    distanceText: () => "1.00%",
    trEnum: (s) => s,
    signalSetup: () => "PURE_BASE",
    formatPlanDescription: () => "",
    fmtTs: String,
    escapeHtml: String,
    openPublishedSignal() {},
  });

  api.renderSignalsTab();
  assert.match(els["signals-tbody"].children[0].innerHTML, /спорная свеча/);
  assert.match(els["signals-cards"].children[0].innerHTML, /спорная свеча/);
  assert.match(api.planBadge(state.tabData.signals[0]), /спорная свеча/);
  const archived = state.tabData.signals[0];
  archived.operational_tier = "WORKABLE";
  state.filters.tier = "WORKABLE";
  state.mobileLimit.signals = 1;
  state.tabData.signals.push(...["AAA", "BBB"].map(symbol => ({
    ...archived, symbol, outcome_status: "ACTIVE", operational_tier:"MAP_ONLY",
  })));
  els["signals-cards"].children = [];
  api.renderSignalsTab();
  assert.equal(els["signals-cards"].children.length, 2);
  assert.match(els["signals-cards"].children[0].innerHTML, /AAA.*Карта/s);
  assert.match(els["signals-cards"].children[1].innerHTML, /BBB.*Карта/s);
});

test("ENUM_RU omits dead FALLBACK and renderTraceFactors renders numeric RSI(14) without duplicating facts", () => {
  const appSrc = require("node:fs").readFileSync(require.resolve("../pt_platform/delivery/static/app.js"), "utf8");
  const enumDecl = appSrc.match(/  const ENUM_RU = \{[\s\S]*?\n  \};/)[0];
  const ENUM_RU = require("node:vm").runInNewContext(enumDecl + "\nENUM_RU");
  assert.equal(Object.hasOwn(ENUM_RU, "FALLBACK"), false);

  const labels = [];
  const api = terminalFunctions(["renderTraceFactors", "fmtNum"], {
    document: { createElement: () => ({}) },
  });
  api.renderTraceFactors({ appendChild: el => labels.push(el.textContent) }, { rsi: 54.32 });
  assert.deepEqual(labels, ["RSI(14) 54.32 · без трендовой"]);

  labels.length = 0;
  api.renderTraceFactors(
    { appendChild: el => labels.push(el.textContent) },
    { rsi: 54.32 },
    [{ module: "RSI(14)", label: "54.32", detail: "без трендовой" }],
  );
  assert.deepEqual(labels, []);
});

test("recordBarClosedRefresh enforces TF allowlist and Map storage against prototype injection", () => {
  const api = terminalFunctions(["recordBarClosedRefresh"], {
    VALID_WS_TFS: new Set(["5m", "15m", "30m", "1h", "4h", "1d", "1w"]),
  });
  const closeMap = new Map();
  for (const bad of ["__proto__", "constructor", "prototype", "toString", "2h", "", null, 123]) {
    assert.equal(api.recordBarClosedRefresh(closeMap, bad, 1000), false);
  }
  assert.equal(closeMap.size, 0);
  assert.equal(({}).polluted, undefined);

  assert.equal(api.recordBarClosedRefresh(closeMap, "1h", 1700000000000), true);
  assert.equal(api.recordBarClosedRefresh(closeMap, "1h", 1700000000000), false);
  assert.equal(api.recordBarClosedRefresh(closeMap, "1h", 1700003600000), true);
  assert.equal(closeMap.get("1h"), "1h:1700003600000");
});

test("D2-17/P1-UI1 autoscale excludes distant indicators & off-range plans and shows plan badge", () => {
  const { planAutoscale, offscreenPlanBadges } = window.PTPrimitives;
  const info = { priceRange: { minValue: 98, maxValue: 102 }, margins: { above: 2, below: 2 } };
  // Distant Neon/Peak extras never compress visible candles
  assert.deepEqual(planAutoscale(info, null, false, [200, 40]).priceRange, { minValue: 98, maxValue: 102 });
  // Distant Entry/SL or out-of-range plan waits for expand=true
  const farPlan = { entry_price: 55, sl_price: 45, tp_price: 180 };
  assert.deepEqual(planAutoscale(info, farPlan, false, []).priceRange, { minValue: 98, maxValue: 102 });
  assert.deepEqual(planAutoscale(info, farPlan, true, []).priceRange, { minValue: 45, maxValue: 180 });
  const nearPlan = { entry_price: 100, sl_price: 96, tp_price: 180 };
  assert.deepEqual(planAutoscale(info, nearPlan, false, [], { planInRange: false }).priceRange, { minValue: 98, maxValue: 102 });

  const archived = {...farPlan, atr_price: 5, meta: {zone_bottom: 43, zone_top: 58, zone_poc: 55, tp1_price: 130}};
  assert.deepEqual(planAutoscale(info, archived, false, [], {historical:true}).priceRange, info.priceRange);
  assert.deepEqual(planAutoscale(info, archived, true).priceRange, {minValue:43,maxValue:180});
  const badges = offscreenPlanBadges(archived, {entryY:380, slY:420, tpY:-120, tp1Y:-10}, 300, String, 100);
  assert.match(badges.bottom, /Entry.*55.*9.0 ATR.*SL.*45.*11.0 ATR/);
  assert.match(badges.top, /TP1.*130.*6.0 ATR.*TP.*180.*16.0 ATR/);
  assert.deepEqual(offscreenPlanBadges(null, {}, 300), {});
  assert.deepEqual(offscreenPlanBadges(farPlan, {entryY:100, slY:200, tpY:240},300), {});
  const state = { expandPlanTarget: false, planLines: { planId: "p1" } };
  const buttons = {top:{style:{}},bottom:{style:{}}};
  const {setTargetEdgeBadge} = terminalFunctions(["setTargetEdgeBadge"], { state, edgeButtons:buttons });
  setTargetEdgeBadge(badges, 300);
  assert.equal(buttons.bottom.hidden, false);
  assert.match(buttons.top.textContent, /Вписать план целиком/);
  state.expandPlanTarget = true;
  setTargetEdgeBadge({},300);
  assert.match(buttons.top.textContent,/По свечам/);
  assert.equal(buttons.bottom.hidden,true);
});

test("D2-18/D2-20 active zone band starts at confirmed_time and heatmap pools match sidebar order", () => {
  const { LiquidityDetectorPrimitive, HeatmapPrimitive, selectActiveHeatmapPools } = window.PTPrimitives;
  const p = new LiquidityDetectorPrimitive();
  const rects = [];
  p.attached({
    series: { priceToCoordinate: v => 200 - v, priceFormatter: () => ({ format: String }) },
    chart: { timeScale: () => ({ timeToCoordinate: t => ({ 10: 10, 20: 25, 35: 60 }[t] ?? null) }) },
  });
  p.setData([{
    kind: "BASE", structure: "PURE_BASE", direction: "BULL", state: "ACTIVE",
    start_time: 10, end_time: 20, confirmed_time: 35, top: 105, bottom: 95, poc: 100, val: 98, vah: 102,
  }], true, [], false, false);
  const ctx = new Proxy({ measureText: () => ({ width: 40 }) }, {
    get: (o, k) => o[k] || ((...args) => { if (k === "fillRect") rects.push(args); }),
  });
  p.paneViews()[0].renderer().draw({ useBitmapCoordinateSpace: fn => fn({
    context: ctx, horizontalPixelRatio: 1, verticalPixelRatio: 1,
    mediaSize: { width: 300, height: 200 }, bitmapSize: { width: 300, height: 200 },
  }) });
  assert.ok(rects.some(([x, , w]) => x === 60 && w === 240));

  const bands = Array.from({ length: 14 }, (_, i) => ({
    state: "ACTIVE", price: 100 + i * 10, price_low: 99 + i * 10, price_high: 101 + i * 10,
    start_time: 100, tier: "MED", leverage: 25, intensity: i === 13 ? 999 : 10,
  }));
  const picked = selectActiveHeatmapPools(bands, 105, 12);
  assert.equal(picked.length, 12);
  assert.equal(picked[0].price, 100);
  const hm = new HeatmapPrimitive();
  hm.setData(bands, true, 105);
  assert.deepEqual(hm._bands.map(b => b.price), picked.map(b => b.price));
});

test("P1-UI2/P2-UI3/D2-19/P2-UI4/P1-D4 scanner trace enableLayer, translations, fullscreen height, provisional volume", () => {
  const fs = require("node:fs");
  const appSrc = fs.readFileSync(require.resolve("../pt_platform/delivery/static/app.js"), "utf8");
  const cssSrc = fs.readFileSync(require.resolve("../pt_platform/delivery/static/styles.css"), "utf8");
  const enumDecl = appSrc.match(/  const ENUM_RU = \{[\s\S]*?\n  \};/)[0];
  const ENUM_RU = require("node:vm").runInNewContext(enumDecl + "\nENUM_RU");
  assert.equal(ENUM_RU.BULL, "Лонг");
  assert.equal(ENUM_RU.BEAR, "Шорт");
  assert.doesNotMatch(fs.readFileSync("pt_platform/delivery/static/index.html","utf8"), /\b(?:BULL|BEAR)\b/);

  const calls = [];
  const state = {
    symbol: "BTC/USDT:USDT", tf: "1h", marketMode: "futures", prevFuturesTf: "1h",
    layers: { divergences: false, peak_dump: false, liquidity: true },
    layersByMarket: { futures: { divergences: false, peak_dump: false, liquidity: true }, spot: {} },
    historicalPlanId: null, historicalBarTs: null, planTimelineId: null, chartSeq: 0,
    tabData: {
      divergences: [{ symbol: "ETH/USDT:USDT", tf: "1h", kind: "BULL", metric: "RSI", price1: 100, price2: 95, strength: 1.5, confirmed_time: 1700 }],
      peakdump: [{ symbol: "SOL/USDT:USDT", tf: "15m", side: "PEAK", grade: "DIAMOND", z_dev: 3.1, rsi7: 82, v_spike: 2.5, price: 20, time: 1800 }],
      zones: [{ kind: "BASE", structure: "PURE_BASE", direction: "BULL", state: "ACTIVE", bottom: 90, top: 100, poc: 95, touches: 0, confirmed_time: 1700 }],
    },
    filters: { side: "ALL", grade: "ALL", search: "", activeOnly: false, minTier: "ALL", kind: "ALL" },
    mobileLimit: { divergences: 20, peakdump: 20, zones: 20 },
  };
  const mkNode = () => ({ children: [], className: "", innerHTML: "", hidden: false, textContent: "", value: "",
    appendChild(c) { this.children.push(c); },
    addEventListener(ev, fn) { if (ev === "click") this.onClick = fn; },
  });
  const nodes = {
    "div-tbody": mkNode(), "div-cards": mkNode(), "pd-tbody": mkNode(), "pd-cards": mkNode(),
    "zones-tbody": mkNode(), "zones-cards": mkNode(), "history-missing": mkNode(),
  };
  const selectViewDecl = appSrc.match(/  function selectView\(\{[\s\S]*?\n  \}\r?\n/)[0];
  const api = terminalFunctions(["renderDivergencesTab", "renderPeakDumpTab", "renderZonesTab", "trEnum", "tierMatches", "tierHtml"], {
    state, ENUM_RU, document: {
      getElementById: id => nodes[id] || mkNode(),
      createElement: () => mkNode(),
      querySelectorAll: () => [],
    },
    window: { innerWidth: 1024 },
    searchInput: mkNode(),
    candleSeries: { priceFormatter: () => ({ format: String }) },
    escapeHtml: String,
    safeFixed: v => String(v),
    tickerHtml: s => s,
    signalPrice: (_, v) => String(v),
    fmtTs: String,
    appendLoadMoreButton() {},
    renderScannerMeta() {},
    sortItems: rows => rows,
    updateSortHeaders() {},
    isBingxSymbol: () => true,
    MOBILE_PAGE_SIZE: 20,
    persistState() { calls.push(["persistState"]); },
    syncLayerCheckboxes() { calls.push(["syncLayers"]); },
    syncPresetHighlight() {},
    clearPlanLines() {},
    clearChartScene() {},
    loadChart: (...a) => { calls.push(["loadChart", a]); return Promise.resolve(); },
    loadDecisionTrace: (s, tf, opts) => { calls.push(["trace", s, tf, opts]); return Promise.resolve(); },
    loadDivergencesTab() {},
    loadPeakDumpTab() {},
    centerOnTime() {},
    selectView: require("node:vm").runInNewContext(selectViewDecl + "\nselectView", {
      state,
      document: { getElementById: id => nodes[id] || mkNode(), querySelectorAll: () => [] },
      window: { innerWidth: 1024 },
      searchInput: mkNode(),
      shortTicker: s => s,
      persistState() { calls.push(["persistState"]); },
      syncLayerCheckboxes() { calls.push(["syncLayers"]); },
      syncPresetHighlight() {},
      clearPlanLines() {},
      clearChartScene() {},
      loadChart: (...a) => { calls.push(["loadChart", a]); return Promise.resolve(); },
      loadDecisionTrace: (s, tf, opts) => { calls.push(["trace", s, tf, opts]); return Promise.resolve(); },
      loadDivergencesTab() {},
      loadPeakDumpTab() {},
    }),
  });

  api.renderDivergencesTab();
  nodes["div-cards"].children[0].onClick();
  assert.equal(state.layers.divergences, true);
  assert.equal(state.layers.liquidity, true);
  assert.equal(calls.find(c => c[0] === "trace")[3].barTs, 1700000);

  calls.length = 0;
  api.renderPeakDumpTab();
  nodes["pd-tbody"].children[0].onClick();
  assert.equal(state.layers.peak_dump, true);
  assert.equal(state.layers.liquidity, true);
  assert.equal(calls.find(c => c[0] === "trace")[3].barTs, 1800000);

  api.renderZonesTab();
  assert.match(nodes["zones-cards"].children[0].innerHTML, /Лонг/);
  assert.doesNotMatch(nodes["zones-cards"].children[0].innerHTML, />BULL</);
  assert.match(cssSrc, /\.app-shell\.chart-fullscreen #chart-container\s*\{[^}]*height:\s*100% !important/);
  assert.match(appSrc, /new ResizeObserver\(/);
  assert.match(appSrc, /!bar\.provisional\) volSeries\?\.update/);
  assert.match(appSrc, /bar\.provisional \? "V —"/);
});

test("operational tiers preserve active plans, escape reasons and expose profile ambiguity", () => {
  const {tierMatches,tierHtml,signalsUrl} = terminalFunctions(["tierMatches","tierHtml","escapeHtml","signalsUrl"], {
    state:{filters:{maxDistanceAtr:7}}, document:{getElementById:()=>({checked:false})},
  });
  const row = {operational_tier:"MAP_ONLY", age_hours:12, distance_atr:6.75, tier_reasons:["Выходные","<img>"],
    profile_diag:{bins_count:7, is_bimodal:true, kde_shift_bins:6}};
  assert.match(signalsUrl(), /max_distance_atr=7/);
  for (const tier of ["WORKABLE","ALERT_YELLOW","MAP_ONLY","ALL"]) {
    assert.equal(tierMatches(row,tier), tier==="MAP_ONLY" || tier==="ALL");
    assert.ok(tierMatches({...row,outcome_status:"ACTIVE"},tier));
  }
  const html = tierHtml(row);
  for (const value of ["Карта", "6.75 ATR","12 ч","Выходные","&lt;img&gt;", "рядов: 7","Два пика", "Сдвиг KDE"]) assert.ok(html.includes(value), value);
  assert.doesNotMatch(html, /<img>/);
  assert.match(tierHtml({operational_tier:"WORKABLE"}), /Рабочие/);
  assert.match(tierHtml({operational_tier:"ALERT_YELLOW"}), /Алерт/);
});

test("zone navigation uses confirmation time and the archived trace remains pinned", async () => {
  const src = require("node:fs").readFileSync("pt_platform/delivery/static/app.js", "utf8");
  let selection;
  const {openZone} = terminalFunctions(["openZone"], {selectView: opts => {selection = opts;}});
  openZone({confirmed_time:1800, tf:"15m", poc:1});
  assert.equal(selection.barTs,1800000);
  assert.equal(selection.enableLayer,"liquidity");
  const state = {filters:{maxDistanceAtr:7},marketMode:"futures",decisionSeq:0};
  let url;
  const fn = src.match(/  async function loadDecisionTrace\([\s\S]*?\n  }/)[0];
  const load = require("node:vm").runInNewContext(fn+"\nloadDecisionTrace", {
    state, clearTimeout, AbortController, setDecisionLoading(){}, apiJson: async path => {url=path;return {};},
  });
  await load("BTC","15m",selection);
  assert.match(url, /&bar_ts=1800000(&|$)/);
  assert.match(url, /max_distance_atr=7/);
  assert.doesNotMatch(src,/savePrefs\(/);
  assert.match(src,/!state.historicalBarTs && state.lastDecisionTrace\?\.active_plan/);
  const css = require("node:fs").readFileSync("pt_platform/delivery/static/styles.css","utf8");
  assert.match(css, /@media \(max-width: 420px\)[\s\S]*?\.crosshair-hud\s*\{[^}]*white-space:\s*nowrap/);
});

test("ZEC 1d wide visible window keeps a distant plan off the price scale", () => {
  const info = {priceRange: {minValue: 470, maxValue: 1750}};
  const plan = {atr_price: 85, entry_price: 41.17, sl_price: 37.86, tp_price: 1118.8,
    meta: {zone_bottom: 39, zone_top: 42, zone_poc: 41.03}};
  const {planAutoscale} = window.PTPrimitives;
  assert.deepEqual(planAutoscale(info, plan).priceRange, info.priceRange);
  assert.equal(planAutoscale(info, plan, true).priceRange.minValue, 37.86);
});

test("periodic refresh handles each rejection and preserves historical traces", async () => {
  const state = {activeTab: "stats", lastDecisionTrace: {active_plan: {}}};
  const errors = [];
  const {refreshBackground} = terminalFunctions(["refreshBackground"], {
    state, console: {error: err => errors.push(err.message)},
    loadTradesAndHealth: async () => { throw new Error("health"); },
    loadSignalsTab: async () => { throw new Error("signals"); },
    loadDecisionTrace: async () => { throw new Error("trace"); },
    loadStats: async () => { throw new Error("stats"); },
  });
  refreshBackground();
  await new Promise(resolve => setImmediate(resolve));
  assert.deepEqual(errors, ["health", "signals", "trace", "stats"]);
  errors.length = 0;
  state.historicalBarTs = 1800000;
  state.activeTab = "signals";
  refreshBackground();
  await new Promise(resolve => setImmediate(resolve));
  assert.deepEqual(errors, ["health", "signals"]);
});
