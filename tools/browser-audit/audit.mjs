import { existsSync, mkdirSync } from "node:fs";
import path from "node:path";
import process from "node:process";
import { DatabaseSync } from "node:sqlite";
import { chromium } from "playwright-core";

function parseArgs(argv) {
  const opts = {
    url: "http://127.0.0.1:8765",
    tf: "4h",
    out: "",
    timeoutMs: 15000,
    readonly: true,
    skipDb: false,
    marketDb: "/opt/pt-platform/data/market.db",
    deliveryDb: "/opt/pt-platform/data/delivery.db",
  };
  for (const arg of argv) {
    if (arg.startsWith("--url=")) opts.url = arg.slice(6);
    else if (arg.startsWith("--tf=")) opts.tf = arg.slice(5);
    else if (arg.startsWith("--out=")) opts.out = arg.slice(6);
    else if (arg === "--allow-writes") opts.readonly = false;
    else if (arg === "--skip-db") opts.skipDb = true;
    else if (arg.startsWith("--market-db=")) opts.marketDb = arg.slice(12);
    else if (arg.startsWith("--delivery-db=")) opts.deliveryDb = arg.slice(14);
    else if (arg.startsWith("--timeout-ms=")) {
      const parsed = Number.parseInt(arg.slice(13), 10);
      if (Number.isFinite(parsed) && parsed > 0) opts.timeoutMs = parsed;
    }
  }
  return opts;
}

function assertCondition(cond, message) {
  if (!cond) throw new Error(message);
}

function approxEqual(a, b, absTol = 1e-12) {
  if (typeof a !== "number" || typeof b !== "number") return false;
  if (!Number.isFinite(a) || !Number.isFinite(b)) return false;
  return Math.abs(a - b) <= absTol * Math.max(1, Math.abs(a), Math.abs(b));
}

async function fetchJson(url, timeoutMs) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    const res = await fetch(url, { signal: controller.signal });
    assertCondition(res.ok, `HTTP ${res.status} for ${url}`);
    return await res.json();
  } finally {
    clearTimeout(timer);
  }
}

function openReadOnlyDb(dbPath) {
  assertCondition(existsSync(dbPath), `SQLite DB not found: ${dbPath}`);
  const db = new DatabaseSync(dbPath, { readOnly: true });
  db.exec("PRAGMA query_only = ON;");
  return db;
}

function verifyApiMatchesSqlite(opts, health, symbol, candlesPayload, signalsPayload) {
  const marketDb = openReadOnlyDb(opts.marketDb);
  const deliveryDb = openReadOnlyDb(opts.deliveryDb);
  try {
    const symRow = marketDb.prepare("SELECT COUNT(*) AS cnt FROM instruments WHERE is_active = 1").get();
    const canRow = marketDb.prepare("SELECT COUNT(*) AS cnt FROM candles").get();
    assertCondition(
      Number(health.market_symbols) === Number(symRow.cnt),
      `API market_symbols (${health.market_symbols}) != SQLite instruments (${symRow.cnt})`,
    );
    assertCondition(
      Number(health.market_candles) <= Number(canRow.cnt) && Number(health.market_candles) > 0,
      `API market_candles (${health.market_candles}) inconsistent with SQLite candles (${canRow.cnt})`,
    );

    const focusRow = deliveryDb
      .prepare("SELECT symbol, tf, updated_at_ms FROM ui_focus WHERE slot = 'primary'")
      .get();
    if (focusRow) {
      assertCondition(
        health.ui_focus?.symbol === focusRow.symbol &&
          health.ui_focus?.tf === focusRow.tf &&
          Number(health.ui_focus?.updated_at_ms) === Number(focusRow.updated_at_ms),
        `API ui_focus (${JSON.stringify(health.ui_focus)}) != delivery.db (${JSON.stringify(focusRow)})`,
      );
    }

    const bars = Array.isArray(candlesPayload?.bars) ? candlesPayload.bars : [];
    assertCondition(bars.length >= 10, `Expected >=10 bars for ${symbol}, got ${bars.length}`);
    for (let i = 0; i < bars.length; i += 1) {
      const b = bars[i];
      assertCondition(
        Number.isFinite(b.time) &&
          Number.isFinite(b.open) &&
          Number.isFinite(b.high) &&
          Number.isFinite(b.low) &&
          Number.isFinite(b.close) &&
          b.high >= Math.max(b.open, b.close) &&
          b.low <= Math.min(b.open, b.close),
        `Invalid OHLC bar at index ${i}: ${JSON.stringify(b)}`,
      );
      if (i > 0) {
        assertCondition(
          bars[i].time > bars[i - 1].time,
          `Non-ascending candle timestamps at ${i}: ${bars[i - 1].time} -> ${bars[i].time}`,
        );
      }
    }

    const barStmt = marketDb.prepare(
      "SELECT open, high, low, close, volume FROM candles WHERE symbol = ? AND tf = ? AND open_ts = ?",
    );
    let matchedBars = 0;
    for (let idx = 0; idx < bars.length; idx += 1) {
      const b = bars[idx];
      const dbBar = barStmt.get(symbol, "1h", Math.round(b.time * 1000));
      assertCondition(Boolean(dbBar), `Bar open_ts=${b.time * 1000} missing in market.db`);
      assertCondition(
        approxEqual(b.open, dbBar.open) &&
          approxEqual(b.high, dbBar.high) &&
          approxEqual(b.low, dbBar.low) &&
          approxEqual(b.close, dbBar.close) &&
          approxEqual(b.volume, dbBar.volume),
        `Bar mismatch vs SQLite at ${b.time}: API=${JSON.stringify(b)} DB=${JSON.stringify(dbBar)}`,
      );
      matchedBars += 1;
    }

    const signals = Array.isArray(signalsPayload?.items)
      ? signalsPayload.items
      : Array.isArray(signalsPayload)
        ? signalsPayload
        : [];
    assertCondition(signals.length > 0, "Expected >0 signals from /api/signals");
    const planStmt = marketDb.prepare(
      "SELECT symbol, tf, direction, entry_price, sl_price, tp_price, created_at_ms FROM trade_plans WHERE plan_id = ?",
    );
    const outcomeStmt = marketDb.prepare(
      "SELECT status, entry_price, sl_price, tp_price FROM signal_outcomes WHERE plan_id = ?",
    );
    let matchedSignals = 0;
    for (const sig of signals) {
      const dbPlan = planStmt.get(sig.plan_id);
      assertCondition(Boolean(dbPlan), `Signal plan_id=${sig.plan_id} missing in trade_plans`);
      assertCondition(
        sig.symbol === dbPlan.symbol &&
          sig.tf === dbPlan.tf &&
          sig.direction === dbPlan.direction &&
          approxEqual(sig.entry_price, dbPlan.entry_price) &&
          approxEqual(sig.sl_price, dbPlan.sl_price) &&
          approxEqual(sig.tp_price, dbPlan.tp_price) &&
          Number(sig.created_at_ms) === Number(dbPlan.created_at_ms),
        `Signal mismatch vs SQLite for ${sig.plan_id}`,
      );
      if (sig.direction === "LONG") {
        assertCondition(
          sig.sl_price < sig.entry_price && sig.entry_price < sig.tp_price,
          `Invalid LONG ordering for ${sig.plan_id}: ${sig.sl_price}/${sig.entry_price}/${sig.tp_price}`,
        );
      } else if (sig.direction === "SHORT") {
        assertCondition(
          sig.sl_price > sig.entry_price && sig.entry_price > sig.tp_price,
          `Invalid SHORT ordering for ${sig.plan_id}: ${sig.sl_price}/${sig.entry_price}/${sig.tp_price}`,
        );
      }
      if (sig.outcome_status) {
        const dbOutcome = outcomeStmt.get(sig.plan_id);
        assertCondition(Boolean(dbOutcome), `Outcome plan_id=${sig.plan_id} missing in signal_outcomes`);
        assertCondition(
          sig.outcome_status === dbOutcome.status &&
            approxEqual(sig.entry_price, dbOutcome.entry_price) &&
            approxEqual(sig.sl_price, dbOutcome.sl_price) &&
            approxEqual(sig.tp_price, dbOutcome.tp_price),
          `Signal outcome mismatch vs SQLite for ${sig.plan_id}`,
        );
      }
      matchedSignals += 1;
    }
    assertCondition(matchedSignals > 0, "Expected >=1 matched signal against SQLite");

    return {
      dbInstruments: Number(symRow.cnt),
      dbCandles: Number(canRow.cnt),
      matchedBars,
      matchedSignals,
      uiFocusBefore: focusRow || null,
    };
  } finally {
    marketDb.close();
    deliveryDb.close();
  }
}

async function sampleChartCanvasPixels(page) {
  return page.evaluate(() => {
    const canvases = [...document.querySelectorAll("#chart-container canvas")];
    let totalSamples = 0;
    const distinctColors = new Set();
    for (const canvas of canvases) {
      if (canvas.width < 20 || canvas.height < 20) continue;
      const ctx = canvas.getContext("2d");
      if (!ctx) continue;
      const stepX = Math.max(4, Math.floor(canvas.width / 24));
      const stepY = Math.max(4, Math.floor(canvas.height / 16));
      for (let x = 0; x < canvas.width; x += stepX) {
        for (let y = 0; y < canvas.height; y += stepY) {
          const d = ctx.getImageData(x, y, 1, 1).data;
          if (d[3] > 0) {
            distinctColors.add(`${d[0]},${d[1]},${d[2]}`);
          }
          totalSamples += 1;
        }
      }
    }
    return { canvasCount: canvases.length, totalSamples, distinctColors: distinctColors.size };
  });
}

function verifyPlanPricesOrder(plan) {
  const entry = Number(plan.entry_price);
  const sl = Number(plan.sl_price);
  const tp = Number(plan.tp_price);
  assertCondition(
    Number.isFinite(entry) && Number.isFinite(sl) && Number.isFinite(tp),
    `Non-finite Entry/SL/TP in plan ${plan.plan_id}`,
  );
  if (plan.direction === "LONG") {
    assertCondition(sl < entry && entry < tp, `Invalid LONG order SL=${sl} Entry=${entry} TP=${tp}`);
  } else if (plan.direction === "SHORT") {
    assertCondition(tp < entry && entry < sl, `Invalid SHORT order TP=${tp} Entry=${entry} SL=${sl}`);
  } else {
    throw new Error(`Unexpected direction: ${plan.direction}`);
  }
}

async function installReadOnlyGuard(page, baseOrigin, blockedMutating) {
  await page.route("**/*", async (route) => {
    const req = route.request();
    const method = req.method().toUpperCase();
    const isReadOnlyMethod = method === "GET" || method === "HEAD";
    if (!isReadOnlyMethod && req.url().startsWith(baseOrigin)) {
      blockedMutating.push({
        method,
        url: req.url(),
        postData: req.postData() || null,
      });
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({ ok: true, readonly_blocked: true }),
      });
      return;
    }
    await route.continue();
  });
}

async function verifyLayerAndSignalJump(page, opts) {
  const indicatorResponses = [];
  const traceResponses = [];
  const onResp = async (res) => {
    const u = res.url();
    if (res.status() !== 200) return;
    if (u.includes("/api/indicators?")) {
      try {
        indicatorResponses.push({ url: u, data: await res.json() });
      } catch {
        // Ignore aborted bodies
      }
    } else if (u.includes("/api/decision-trace?")) {
      try {
        traceResponses.push({ url: u, data: await res.json() });
      } catch {
        // Ignore aborted bodies
      }
    }
  };
  page.on("response", onResp);

  try {
    for (const layer of ["liquidity", "disbalance", "peak_dump", "neon", "heatmap"]) {
      const cb = page.locator(`#layer-${layer}`);
      if (!(await cb.isChecked())) {
        await cb.evaluate((el) => el.click());
      }
      assertCondition(await cb.isChecked(), `[desktop] Layer #layer-${layer} failed to check`);
    }
    await page.waitForTimeout(700);
    const hasLiquidity = indicatorResponses.some((r) => Array.isArray(r.data?.liquidity_zones));
    const hasHeatmap = indicatorResponses.some((r) => Array.isArray(r.data?.heatmap_bands));
    const hasNeon = indicatorResponses.some((r) => Array.isArray(r.data?.neon_channel?.points));
    const hasDisbalance = indicatorResponses.some((r) => Array.isArray(r.data?.disbalance?.points));
    const hasPeakDump = indicatorResponses.some((r) => Array.isArray(r.data?.peak_dump?.events));
    assertCondition(
      hasLiquidity && hasHeatmap && hasNeon && hasDisbalance && hasPeakDump,
      `[desktop] /api/indicators missing expected layer payloads: liq=${hasLiquidity} hm=${hasHeatmap} neon=${hasNeon} disb=${hasDisbalance} pd=${hasPeakDump}`,
    );

    const tfBtn = page.locator(`.tf-btn[data-tf="${opts.tf}"]`);
    assertCondition((await tfBtn.count()) > 0, `TF button ${opts.tf} not found`);
    await tfBtn.click();
    await page.waitForFunction(
      (tf) =>
        (document.querySelector("#chart-title")?.textContent || "").includes(`· ${tf}`) &&
        !(document.querySelector("#crosshair-hud")?.textContent || "").includes("загрузка"),
      opts.tf,
      { timeout: opts.timeoutMs },
    );
    await page.waitForTimeout(200);

    const chartBox = await page.locator("#chart-container canvas").first().boundingBox();
    await page.mouse.move(chartBox.x + chartBox.width * 0.5, chartBox.y + chartBox.height * 0.5);
    await page.waitForTimeout(250);
    const hudText = (await page.locator("#crosshair-hud").textContent()) || "";
    assertCondition(
      hudText.includes("O ") && hudText.includes("C "),
      `[desktop] Crosshair HUD did not render OHLC values on hover: "${hudText}"`,
    );

    await page.locator("#autoscale-btn").click();
    await page.waitForTimeout(250);

    const sigRowCount = await page.locator("#signals-tbody tr.clickable").count();
    assertCondition(sigRowCount > 0, "[desktop] Expected >=1 clickable signal row in #signals-tbody");

    traceResponses.length = 0;
    await page.locator("#signals-tbody tr.clickable").first().click();
    await page.waitForFunction(
      () => {
        const banner = document.querySelector("#decision-hist-banner");
        return banner && getComputedStyle(banner).display !== "none";
      },
      null,
      { timeout: opts.timeoutMs },
    );
    await page.waitForTimeout(450);

    const histTrace = traceResponses
      .map((r) => r.data)
      .find((t) => t && t.mode === "historical" && t.active_plan);
    assertCondition(Boolean(histTrace), "[desktop] Historical decision-trace with active_plan not loaded");
    verifyPlanPricesOrder(histTrace.active_plan);

    const barHm = new Date(histTrace.bar_time * 1000).toISOString().slice(11, 16);
    const barTsText = (await page.locator("#decision-bar-ts").textContent()) || "";
    assertCondition(
      barTsText.includes(barHm) && barTsText.includes("UTC"),
      `[desktop] Exact bar jump mismatch: expected ${barHm} UTC in "${barTsText}"`,
    );

    const reasonsText = (await page.locator("#decision-reasons").textContent()) || "";
    assertCondition(
      reasonsText.includes("Entry ") && reasonsText.includes("SL ") && reasonsText.includes("TP "),
      `[desktop] Decision reasons missing Entry/SL/TP: "${reasonsText}"`,
    );

    const chartTitleAfterJump = (await page.locator("#chart-title").textContent()) || "";
    const shortSym = histTrace.symbol.split("/")[0];
    assertCondition(
      chartTitleAfterJump.includes(shortSym) && chartTitleAfterJump.includes(`· ${histTrace.tf}`),
      `[desktop] Chart title "${chartTitleAfterJump}" does not match signal ${shortSym} ${histTrace.tf}`,
    );

    await page.locator("#decision-back-latest").click();
    await page.waitForFunction(
      () => {
        const banner = document.querySelector("#decision-hist-banner");
        return banner && getComputedStyle(banner).display === "none";
      },
      null,
      { timeout: opts.timeoutMs },
    );

    for (const tab of ["stats", "trades", "signals"]) {
      await page.locator(`[data-tab="${tab}"]`).click();
      await page.locator(`#tab-${tab}`).waitFor({ state: "visible" });
    }

    return {
      tfSwitchedTo: opts.tf,
      indicatorFetches: indicatorResponses.length,
      crosshairHudSample: hudText.slice(0, 120),
      jumpedSignal: {
        planId: histTrace.active_plan.plan_id,
        symbol: histTrace.symbol,
        tf: histTrace.tf,
        direction: histTrace.active_plan.direction,
        entryPrice: histTrace.active_plan.entry_price,
        slPrice: histTrace.active_plan.sl_price,
        tpPrice: histTrace.active_plan.tp_price,
        barTimeUtc: barTsText,
      },
      tabsChecked: ["stats", "trades", "signals"],
    };
  } finally {
    page.off("response", onResp);
  }
}

async function auditViewport(browser, baseUrl, baseOrigin, opts, viewport) {
  const context = await browser.newContext({
    viewport: { width: viewport.width, height: viewport.height },
    locale: "ru-RU",
  });
  const page = await context.newPage();
  page.setDefaultTimeout(opts.timeoutMs);

  const pageErrors = [];
  const consoleErrors = [];
  const failedRequests = [];
  const httpErrors = [];
  const websockets = [];
  const blockedMutating = [];

  if (opts.readonly) {
    await installReadOnlyGuard(page, baseOrigin, blockedMutating);
  }

  page.on("pageerror", (err) => pageErrors.push(String(err)));
  page.on("console", (msg) => {
    if (msg.type() === "error") consoleErrors.push(msg.text());
  });
  page.on("requestfailed", (req) => {
    failedRequests.push(`${req.method()} ${req.url()} (${req.failure()?.errorText || "failed"})`);
  });
  page.on("response", (res) => {
    if (res.status() >= 400) httpErrors.push(`${res.status()} ${res.url()}`);
  });
  page.on("websocket", (ws) => {
    const entry = { url: ws.url(), framesReceived: 0, closed: false };
    ws.on("framereceived", () => {
      entry.framesReceived += 1;
    });
    ws.on("close", () => {
      entry.closed = true;
    });
    websockets.push(entry);
  });

  try {
    await page.goto(baseUrl, { waitUntil: "domcontentloaded" });
    await page.waitForFunction(
      () => {
        const ts = document.querySelector("#decision-bar-ts")?.textContent || "";
        const price = document.querySelector("#chart-live-price")?.textContent?.trim() || "";
        return ts.includes("UTC") && price.length > 0 && price !== "—";
      },
      null,
      { timeout: opts.timeoutMs },
    );
    await page.waitForTimeout(600);

    const chartBox = await page.locator("#chart-container canvas").first().boundingBox();
    assertCondition(
      chartBox && chartBox.width > 100 && chartBox.height > 100,
      `[${viewport.name}] Chart canvas missing or collapsed: ${JSON.stringify(chartBox)}`,
    );

    const pixelCheck = await sampleChartCanvasPixels(page);
    assertCondition(
      pixelCheck.distinctColors >= 4,
      `[${viewport.name}] Chart canvas appears blank (${pixelCheck.distinctColors} colors)`,
    );

    const initialMetrics = await page.evaluate(() => ({
      scrollWidth: document.documentElement.scrollWidth,
      innerWidth: window.innerWidth,
      domNodes: document.getElementsByTagName("*").length,
      chartTitle: document.querySelector("#chart-title")?.textContent?.trim() || "",
      decisionTs: document.querySelector("#decision-bar-ts")?.textContent?.trim() || "",
      livePrice: document.querySelector("#chart-live-price")?.textContent?.trim() || "",
      collectorPill: document.querySelector("#collector-pill")?.textContent?.trim() || "",
      verdict: document.querySelector("#decision-verdict")?.textContent?.trim() || "",
      nearestZonesCount: document.querySelector("#nearest-zones-cnt")?.textContent?.trim() || "",
    }));
    assertCondition(
      initialMetrics.scrollWidth <= initialMetrics.innerWidth,
      `[${viewport.name}] Horizontal overflow: ${initialMetrics.scrollWidth} > ${initialMetrics.innerWidth}`,
    );

    let interactions = {};
    if (viewport.width >= 1024) {
      if (viewport.name === "desktop") {
        interactions = await verifyLayerAndSignalJump(page, opts);
        if (opts.readonly) {
          const sawFocusBlock = blockedMutating.some(
            (r) => r.method === "POST" && r.url.includes("/api/focus"),
          );
          assertCondition(
            sawFocusBlock,
            "[desktop] Expected read-only guard to intercept POST /api/focus",
          );
        }
      } else {
        interactions = { desktopFhdChecked: true };
      }
    } else {
      await page.locator('[data-mnav="trades"]').click();
      await page.waitForTimeout(300);
      await page.locator('[data-mnav="chart"]').click();
      await page.waitForTimeout(300);
      interactions = { mobileNavChecked: ["trades", "chart"] };
    }

    const postMetrics = await page.evaluate(() => ({
      scrollWidth: document.documentElement.scrollWidth,
      innerWidth: window.innerWidth,
      domNodes: document.getElementsByTagName("*").length,
      usedJSHeapMB:
        performance.memory && Number.isFinite(performance.memory.usedJSHeapSize)
          ? Math.round((performance.memory.usedJSHeapSize / (1024 * 1024)) * 100) / 100
          : null,
    }));
    assertCondition(
      postMetrics.scrollWidth <= postMetrics.innerWidth,
      `[${viewport.name}] Post-interaction overflow: ${postMetrics.scrollWidth} > ${postMetrics.innerWidth}`,
    );

    if (opts.out) {
      mkdirSync(opts.out, { recursive: true });
      await page.screenshot({
        path: path.join(opts.out, `${viewport.name}-${viewport.width}x${viewport.height}.png`),
      });
    }

    assertCondition(pageErrors.length === 0, `[${viewport.name}] pageerror: ${pageErrors.join("; ")}`);
    assertCondition(
      consoleErrors.length === 0,
      `[${viewport.name}] console.error: ${consoleErrors.join("; ")}`,
    );
    assertCondition(
      failedRequests.length === 0,
      `[${viewport.name}] failed requests: ${failedRequests.join("; ")}`,
    );
    assertCondition(httpErrors.length === 0, `[${viewport.name}] HTTP >=400: ${httpErrors.join("; ")}`);

    return {
      viewport: `${viewport.width}x${viewport.height}`,
      pixelCheck,
      initialMetrics,
      postMetrics,
      chartCanvas: {
        width: Math.round(chartBox.width),
        height: Math.round(chartBox.height),
      },
      blockedMutatingCount: blockedMutating.length,
      blockedMutatingSample: blockedMutating.slice(0, 5),
      websockets,
      interactions,
    };
  } finally {
    await context.close();
  }
}

async function main() {
  const opts = parseArgs(process.argv.slice(2));
  const baseOrigin = new URL(opts.url).origin;
  const healthBefore = await fetchJson(`${opts.url}/api/health`, opts.timeoutMs);
  const instruments = await fetchJson(`${opts.url}/api/instruments?limit=1`, opts.timeoutMs);
  const firstSymbol =
    Array.isArray(instruments) && instruments[0]?.symbol ? instruments[0].symbol : "BTC/USDT:USDT";
  const candlesPayload = await fetchJson(
    `${opts.url}/api/candles?symbol=${encodeURIComponent(firstSymbol)}&market=futures&tf=1h&limit=500`,
    opts.timeoutMs,
  );
  const signalsPayload = await fetchJson(`${opts.url}/api/signals?limit=300`, opts.timeoutMs);

  let dbParity = null;
  if (!opts.skipDb) {
    dbParity = verifyApiMatchesSqlite(opts, healthBefore, firstSymbol, candlesPayload, signalsPayload);
  }

  const executablePath = process.env.PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH || undefined;
  const browser = await chromium.launch({
    ...(executablePath ? { executablePath } : {}),
    headless: true,
    args: ["--no-sandbox", "--disable-dev-shm-usage"],
  });

  try {
    const viewports = [
      { name: "desktop-fhd", width: 1920, height: 1080 },
      { name: "desktop", width: 1366, height: 768 },
      { name: "mobile", width: 390, height: 844 },
    ];
    const results = [];
    for (const vp of viewports) {
      results.push(await auditViewport(browser, opts.url, baseOrigin, opts, vp));
    }

    const healthAfter = await fetchJson(`${opts.url}/api/health`, opts.timeoutMs);
    if (opts.readonly) {
      assertCondition(
        JSON.stringify(healthBefore.ui_focus) === JSON.stringify(healthAfter.ui_focus),
        `ui_focus mutated during read-only audit! before=${JSON.stringify(healthBefore.ui_focus)} after=${JSON.stringify(healthAfter.ui_focus)}`,
      );
      if (!opts.skipDb) {
        const deliveryDb = openReadOnlyDb(opts.deliveryDb);
        try {
          const focusAfterDb = deliveryDb
            .prepare("SELECT symbol, tf, updated_at_ms FROM ui_focus WHERE slot = 'primary'")
            .get();
          assertCondition(
            JSON.stringify(dbParity.uiFocusBefore) === JSON.stringify(focusAfterDb || null),
            `delivery.db ui_focus mutated during read-only audit!`,
          );
        } finally {
          deliveryDb.close();
        }
      }
    }

    const report = {
      ok: true,
      readonly: opts.readonly,
      url: opts.url,
      apiSqliteParity: dbParity,
      results,
    };
    console.log(JSON.stringify(report, null, 2));
  } finally {
    await browser.close();
  }
}

main().catch((err) => {
  console.error(err instanceof Error ? err.stack || err.message : String(err));
  process.exitCode = 1;
});
