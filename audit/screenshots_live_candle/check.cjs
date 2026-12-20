const { chromium } = require("playwright-core");
const assert = require("node:assert/strict");
const base = process.env.BASE || "http://127.0.0.1:8765";
const widths = [[1920,1080],[1366,768],[390,844]];
const views = ["5m","15m","30m","1h","4h","1d","spot1d"];

function observe() {
  localStorage.pt_ui_v3_symbol = "BTC/USDT:USDT";
  localStorage.pt_ui_v3_tf = "5m";
  const audit = window.audit = { titles: [], frames: [] };
  // Observe public chart APIs and actual canvas draws, without replacing any market data.
  Object.defineProperty(window, "LightweightCharts", {
    configurable: true,
    set(lib) {
      const createChart = (...args) => {
        const chart = lib.createChart(...args);
        const add = chart.addSeries.bind(chart);
        chart.addSeries = (type, ...rest) => {
          const series = add(type, ...rest);
          if (type === lib.CandlestickSeries) audit.price = series;
          if (type === lib.HistogramSeries && rest[0]?.priceFormat?.type === "volume") audit.volume = series;
          return series;
        };
        return chart;
      };
      Object.defineProperty(window, "LightweightCharts", { value: { ...lib, createChart } });
    }
  });
  const draw = CanvasRenderingContext2D.prototype.fillText;
  CanvasRenderingContext2D.prototype.fillText = function(text, ...args) {
    if (/^(Last · )?\d\d:\d\d(:\d\d)?$/.test(text)) audit.titles.push(text);
    return draw.call(this, text, ...args);
  };
  window.WebSocket = class extends WebSocket {
    constructor(...args) {
      super(...args);
      this.addEventListener("message", ev => {
        const msg = JSON.parse(ev.data);
        if (msg.forming_bar) audit.frames.push(msg);
      });
    }
  };
  audit.timer = () => document.querySelector("#chart-countdown").textContent.replace(/^⏱ /, "");
  audit.snapshot = (market, tf) => {
    const frame = audit.frames.findLast(m => m.market === market && m.tf === tf && m.symbol === "BTC/USDT:USDT");
    const bar = frame?.forming_bar;
    const series = audit.price?.data();
    const last = series?.at(-1);
    const volume = audit.volume?.data()?.at(-1);
    const timer = audit.timer();
    const line = (market === "spot" ? "" : "Last · ") + timer;
    return bar && last && timer && audit.titles.includes(line) &&
      ["time","open","high","low","close"].every(k => last[k] === bar[k]) &&
      series.at(-2)?.time === frame.closed_bar.time && volume?.time === bar.time &&
      volume.value === bar.volume && { timer, line, bar, server: frame.server_now_ms };
  };
}

async function verify(page, width, height, view) {
  const spot = view === "spot1d";
  const tf = spot ? "1d" : view;
  const market = spot ? "spot" : "futures";
  const response = page.waitForResponse(r => r.url().includes("/api/candles?") &&
    new URL(r.url()).searchParams.get("tf") === tf && new URL(r.url()).searchParams.get("market") === market);
  if (view === "5m") await page.goto(base);
  else {
    await page.evaluate(() => { audit.frames = []; audit.titles = []; });
    await page.click(spot ? '[data-market="spot1d"]' : `[data-tf="${tf}"]`);
  }
  const initial = await (await response).json();
  assert.equal(initial.symbol, "BTC/USDT:USDT");
  assert.ok(initial.forming_bar, "missing opening REST bar");
  assert.ok(initial.server_now_ms > 0);
  if (initial.forming_bar) assert.ok(initial.forming_bar.time > initial.bars.at(-1).time);
  await page.evaluate(() => scrollTo(0,0));
  const first = await (await page.waitForFunction(([m,t]) => audit.snapshot(m,t), [market,tf])).jsonValue();
  const pattern = ["4h","1d"].includes(tf) ? /^\d\d:\d\d:\d\d$/ : /^\d\d:\d\d$/;
  assert.match(first.timer, pattern);
  await page.waitForTimeout(2050);
  const tick = await page.evaluate(() => audit.timer());
  assert.notEqual(tick, first.timer);
  const after = await (await page.waitForFunction(([m,t,f]) => {
    const s = audit.snapshot(m,t);
    return s && s.timer !== f.timer && (s.bar.close !== f.bar.close || s.bar.volume !== f.bar.volume) && s;
  }, [market, tf, first], {timeout: 45000})).jsonValue();
  const sec = timer => timer.split(":").reduce((n,p) => n*60 + Number(p),0);
  assert.ok(sec(after.timer) < sec(first.timer) || after.bar.time > first.bar.time);
  assert.ok(Math.abs(sec(after.timer) - (after.bar.close_ts_ms + 1 - after.server) / 1000) < 3);
  assert.match(await page.textContent("#crosshair-hud"), /Формируется.*O .*H .*L .*C .*V /);
  assert.match(await page.textContent("#decision-bar-ts"), /Закрытая свеча \d\d:\d\d–\d\d:\d\d UTC/);
  const bounds = await page.evaluate(() => [
    document.documentElement.scrollWidth, document.body.scrollWidth,
    ...["#chart-container table", "#chart-countdown", "#chart-live-price", "#crosshair-hud"]
      .map(sel => document.querySelector(sel).getBoundingClientRect().right)
  ]);
  assert.ok(bounds.every(n => n > 0 && n <= width), JSON.stringify(bounds));
  await page.screenshot({path: __dirname + "/" + width + "x" + height + "-BTCUSDT-" + view + ".png"});
  console.log(width, view, first.line, "→", after.line, "C", first.bar.close, after.bar.close,
    "V", first.bar.volume, after.bar.volume, "bounds", bounds.join(","));
}

(async () => {
  const browser = await chromium.launch({
    executablePath: process.env.CHROME || "/root/.cache/ms-playwright/chromium-1255/chrome-linux64/chrome",
    args: ["--no-sandbox"]
  });
  try {
    for (const [width,height] of widths) {
      const page = await browser.newPage({viewport:{width,height},isMobile:width===390,hasTouch:width===390});
      const errors = [];
      page.on("pageerror", e => errors.push(e.message));
      page.on("console", msg => { if (msg.type() === "error") errors.push(msg.text()); });
      await page.addInitScript(observe);
      for (const view of views) {
        try {
          await verify(page, width, height, view);
          assert.deepEqual(errors, []);
        } catch (err) {
          console.error(width, view, errors, await page.evaluate(() => ({
            timer: audit.timer(), titles: audit.titles.slice(-10), frame: audit.frames.at(-1),
            price: audit.price?.data()?.at(-1), volume: audit.volume?.data()?.at(-1),
            hud: document.querySelector("#crosshair-hud").textContent
          })));
          throw err;
        }
      }
      await page.close();
    }
  } finally {
    await browser.close();
  }
})().catch(err => { console.error(err); process.exitCode = 1; });
