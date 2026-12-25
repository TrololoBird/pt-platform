# PT Platform Browser Audit (`playwright-core`)

Isolated Node.js dev harness for read-only verification of the live `pt-delivery` web terminal without adding packages to the Python runtime or `.venv`.

## Reproducible Setup

```bash
npm --prefix tools/browser-audit ci
npm --prefix tools/browser-audit run install:browser
```

## Usage

```bash
# Run read-only audit against local pt-delivery (default http://127.0.0.1:8765)
npm --prefix tools/browser-audit run audit

# Optional flags
node tools/browser-audit/audit.mjs --url=http://127.0.0.1:8765 --tf=4h --out=audit/screenshots_browser_audit
```

What the audit verifies:
- **Strict read-only guard**: intercepts and blocks all `POST`/`PUT`/`PATCH`/`DELETE` requests (including `POST /api/focus`) before they hit the backend, and asserts `delivery.db` `ui_focus` is unchanged before/after the run.
- **API ↔ read-only SQLite equality**: opens `data/market.db` and `data/delivery.db` via `node:sqlite` (`readOnly: true`, `PRAGMA query_only = ON`) and verifies `/api/health`, `/api/candles` OHLCV bars, and `/api/signals` `trade_plans`.
- **Chart, layers, jump-to-bar, Entry/SL/TP & scale**: checks canvas pixel rendering (non-blank), hover OHLC in `#crosshair-hud`, `/api/indicators` layer toggles, exact historical signal jump (`#decision-hist-banner`, `#decision-bar-ts`, `#decision-reasons` Entry/SL/TP, directional order invariant, `#autoscale-btn`, `#decision-back-latest`), WebSocket traffic, zero console/page/HTTP errors, and `1366x768` + `390x844` layout parity.
