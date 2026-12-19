# Prizrak Trade Platform — Engineering & Operations Rules

1. **Flat Architecture, Zero Crutches.** Never add compatibility adapters, silent fallbacks, or mixin God-objects. Group code by cohesion. Aim for roughly 900–1000 lines at most per cohesive subsystem and 50–80 per function. Avoid artificial *_helper.py splits and mixins. No silent `except Exception: pass`.
2. **Strict Single-Writer SQLite WAL (3 Processes, 3 DBs).**
   - `pt-collector` is the sole writer to `data/market.db`.
   - `pt-executor` is the sole writer to `data/execution.db` (reads `market.db` strictly `mode=ro` + `PRAGMA query_only=ON`, tracks idempotency in `consumed_plans`).
   - `pt-delivery` is the sole writer to `data/delivery.db` (reads `market.db` and `execution.db` strictly `mode=ro`).
   - Never open a database writable from more than one process.
3. **Zero-Repainting Causal Math Only (`indicators/`).**
   - Pure vectorized `NumPy` (no `numba`, `pandas`, `polars`, network, or disk I/O).
   - Signals lock strictly on closed candles (`k.x == True`). No centered windows or backward-labeled pivots.
   - Every indicator must have a unit test verifying `compute(candles[:t+1])[t] == compute(candles[:T])[t]`.
4. **Data Transport Discipline (2 vCPU VM).**
   - Layer A (`pt-collector`): `@kline` (`5m..1d`) sharded ≤150–200 streams per `picows` connection, `!ticker@arr`, `!markPrice@arr`, `!forceOrder@arr`, rate-budgeted REST OI/funding.
   - Layer B (`orderbook_worker`): `@depth`, `bookTicker`, and `@aggTrade` ONLY for active focus / radar candidates (never `@aggTrade` across all 300–450 pairs).
   - `Matplotlib (Agg)` PNG rendering runs in `ProcessPoolExecutor(max_workers=1)` with vector markers (no color emojis in PNG).
5. **No Exchange Mocks or Backtest Theater.**
   - Do NOT build fake exchange simulators, 1m replayers, or mock BingX/Binance harnesses.
   - Use `ccxt.pro.bingx` (`set_sandbox_mode(True)` for VST) with host `assert`, `listenKey` refresh every 25–30 min, `BOTH` post-fill guard, and `PARTIALLY_FILLED` protection check.
   - Evaluate strategies exclusively on real closed BingX VST demo trades (`Winrate`, `Profit Factor`, `Max Drawdown`).
6. **Forbidden Stack.** Never introduce `ParquetRecorder`, micro-file streaming, `polars`, `pandas`, `numba`, `httpx`, `requests`, `urllib`, `ClickHouse`, `PostgreSQL`, `Redis`, `RabbitMQ`, or custom BingX HTTP/WS/HMAC clients. Use `meteorjson` (`core/json_codec.py`) and `aiohttp` only.
7. **Quality Gate & Permissions.**
   - Before every commit run:
     `.venv/bin/pyright && .venv/bin/ruff check . && .venv/bin/python -m compileall -q -x '/\.venv(/|$)' . && .venv/bin/pytest -q && git diff --check`
   - `pyright` must pass with **0 errors**.
   - Never commit `config.local.toml`, `data/*.db*`, or `/etc/pt-platform.env`. Keep edited files readable (`0644`).
8. **Server Coexistence Policy.** During `pt-*` runs on this 2-core VM, stop `edgehunter-engine.service` and `edgehunter-delivery.service`; never stop VPN, DNS, or `caddy`.
