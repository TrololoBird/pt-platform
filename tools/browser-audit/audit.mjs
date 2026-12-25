import { mkdirSync } from "node:fs";
import path from "node:path";
import process from "node:process";
import { chromium } from "playwright-core";

function parseArgs(argv) {
  const opts = {
    url: "http://127.0.0.1:8765",
    tf: "4h",
    out: "",
    timeoutMs: 15000,
  };
  for (const arg of argv) {
    if (arg.startsWith("--url=")) opts.url = arg.slice(6);
    else if (arg.startsWith("--tf=")) opts.tf = arg.slice(5);
    else if (arg.startsWith("--out=")) opts.out = arg.slice(6);
    else if (arg.startsWith("--timeout-ms=")) {
      const parsed = Number.parseInt(arg.slice(13), 10);
      if (Number.isFinite(parsed) && parsed > 0) opts.timeoutMs = parsed;
    }
  }
  return opts;
}

function assertCondition(cond, message) {
  if (!cond) {
    throw new Error(message);
  }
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

async function auditViewport(browser, baseUrl, opts, viewport) {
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

  page.on("pageerror", (err) => pageErrors.push(String(err)));
  page.on("console", (msg) => {
    if (msg.type() === "error") consoleErrors.push(msg.text());
  });
  page.on("requestfailed", (req) => {
    failedRequests.push(`${req.method()} ${req.url()} (${req.failure()?.errorText || "failed"})`);
  });
  page.on("response", (res) => {
    if (res.status() >= 400) {
      httpErrors.push(`${res.status()} ${res.url()}`);
    }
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

    const initialMetrics = await page.evaluate(() => ({
      scrollWidth: document.documentElement.scrollWidth,
      innerWidth: window.innerWidth,
      domNodes: document.getElementsByTagName("*").length,
      chartTitle: document.querySelector("#chart-title")?.textContent?.trim() || "",
      decisionTs: document.querySelector("#decision-bar-ts")?.textContent?.trim() || "",
      livePrice: document.querySelector("#chart-live-price")?.textContent?.trim() || "",
      collectorPill: document.querySelector("#collector-pill")?.textContent?.trim() || "",
      verdict: document.querySelector("#decision-verdict")?.textContent?.trim() || "",
    }));

    assertCondition(
      initialMetrics.scrollWidth <= initialMetrics.innerWidth,
      `[${viewport.name}] Horizontal overflow: scrollWidth=${initialMetrics.scrollWidth} > innerWidth=${initialMetrics.innerWidth}`,
    );

    const interactions = {};
    if (viewport.name === "desktop") {
      for (const layer of ["liquidity", "disbalance", "peak_dump"]) {
        const cb = page.locator(`#layer-${layer}`);
        if (!(await cb.isChecked())) {
          await cb.evaluate((el) => el.click());
        }
        assertCondition(await cb.isChecked(), `[desktop] Layer #layer-${layer} failed to check`);
      }

      const targetTfBtn = page.locator(`.tf-btn[data-tf="${opts.tf}"]`);
      if (await targetTfBtn.count()) {
        await targetTfBtn.click();
        await page.waitForFunction(
          (tf) => (document.querySelector("#chart-title")?.textContent || "").includes(`· ${tf}`),
          opts.tf,
          { timeout: opts.timeoutMs },
        );
        interactions.tfSwitchedTo = opts.tf;
      }

      await page.locator('[data-tab="stats"]').click();
      await page.locator("#tab-stats").waitFor({ state: "visible" });
      await page.locator('[data-tab="trades"]').click();
      await page.locator("#tab-trades").waitFor({ state: "visible" });
      await page.locator('[data-tab="signals"]').click();
      await page.locator("#tab-signals").waitFor({ state: "visible" });
      interactions.tabsChecked = ["stats", "trades", "signals"];
    } else {
      await page.locator('[data-mnav="trades"]').click();
      await page.waitForTimeout(300);
      await page.locator('[data-mnav="chart"]').click();
      await page.waitForTimeout(300);
      interactions.mobileNavChecked = ["trades", "chart"];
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
      initialMetrics,
      postMetrics,
      chartCanvas: {
        width: Math.round(chartBox.width),
        height: Math.round(chartBox.height),
      },
      websockets,
      interactions,
    };
  } finally {
    await context.close();
  }
}

async function main() {
  const opts = parseArgs(process.argv.slice(2));
  const health = await fetchJson(`${opts.url}/api/health`, opts.timeoutMs);
  const instruments = await fetchJson(`${opts.url}/api/instruments?limit=1`, opts.timeoutMs);
  const firstSymbol =
    Array.isArray(instruments) && instruments[0]?.symbol ? instruments[0].symbol : "BTC/USDT:USDT";
  const candlesPayload = await fetchJson(
    `${opts.url}/api/candles?symbol=${encodeURIComponent(firstSymbol)}&market=futures&tf=1h&limit=50`,
    opts.timeoutMs,
  );
  const candleCount = Array.isArray(candlesPayload?.bars) ? candlesPayload.bars.length : 0;
  assertCondition(
    candleCount > 0,
    `Expected >0 bars from /api/candles for ${firstSymbol}, got ${candleCount}`,
  );

  const executablePath = process.env.PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH || undefined;
  const browser = await chromium.launch({
    ...(executablePath ? { executablePath } : {}),
    headless: true,
    args: ["--no-sandbox", "--disable-dev-shm-usage"],
  });

  try {
    const viewports = [
      { name: "desktop", width: 1366, height: 768 },
      { name: "mobile", width: 390, height: 844 },
    ];
    const results = [];
    for (const vp of viewports) {
      results.push(await auditViewport(browser, opts.url, opts, vp));
    }
    const report = {
      ok: true,
      url: opts.url,
      apiCrossCheck: {
        symbol: firstSymbol,
        healthStatus: health?.status ?? null,
        wsShardsConnected: health?.collector?.ws_shards_connected ?? null,
        wsShardsTotal: health?.collector?.ws_shards_total ?? null,
        dbModes: health?.db_modes ?? null,
        candleCount50: candleCount,
      },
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
