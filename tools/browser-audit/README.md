# PT Platform Browser Audit (`playwright-core`)

Isolated Node.js dev harness for verifying the live `pt-delivery` web terminal without adding packages to the Python runtime or `.venv`.

## Reproducible Setup

```bash
npm --prefix tools/browser-audit ci
npm --prefix tools/browser-audit run install:browser
```

## Usage

```bash
# Run against local pt-delivery (default http://127.0.0.1:8765)
npm --prefix tools/browser-audit run audit

# Optional flags: custom URL, timeframe switch check, screenshot directory
node tools/browser-audit/audit.mjs --url=http://127.0.0.1:8765 --tf=4h --out=audit/screenshots_browser_audit
```

Notes:
- `audit/screenshots*/` and `node_modules/` are gitignored.
- Set `PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH` only if overriding the managed Chromium binary explicitly.
