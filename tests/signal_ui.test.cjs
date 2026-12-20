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
