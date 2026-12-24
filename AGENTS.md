# Prizrak Trade Platform — Engineering & Operations Rules

1. **Flat Architecture, Zero Crutches.** Never add compatibility adapters, silent fallbacks, or mixin God-objects. Group code by cohesion. Aim for roughly 900–1000 lines at most per cohesive subsystem and 50–80 per function. Avoid artificial *_helper.py splits and mixins. Keep new changes within these limits. Existing large modules (`execution/oms.py`, `collector/service.py`, `storage/market_store.py`, `collector/backfill.py`) must not grow with unrelated logic, but do not split them alongside small targeted fixes. Every field of `CollectorConfig`, `ExecutionConfig`, and `DeliveryConfig` must be loaded in `config.py::load_config()` and covered by a unit test. No production `assert` in `pt_platform/**` (tests only). Do not suppress diagnostics with type-ignore or noqa comments. Catch specific exceptions and log recovery with `LOGGER.warning` or `LOGGER.exception`. Never swallow broad exceptions via pass, continue, empty results or early return.
2. **Strict Single-Writer SQLite WAL (3 Processes, 3 DBs).**
   - `pt-collector` is the sole writer to `data/market.db` and reads `ui_focus` from `data/delivery.db` read-only.
   - `pt-executor` is the sole writer to `data/execution.db` (reads `market.db` strictly `mode=ro` + `PRAGMA query_only=ON`, tracks idempotency in `consumed_plans`).
   - `pt-delivery` is the sole writer to `data/delivery.db` (reads `market.db` and `execution.db` strictly `mode=ro`).
   - All cross-process reads require `mode=ro` and `PRAGMA query_only=ON`. Reuse each `ReadOnlyPool` across cycles and close at shutdown. Move heavy SQLite transactions out of async code via `asyncio.to_thread`. Never open a database writable from more than one process.
3. **Zero-Repainting Causal Math Only (`indicators/`).**
   - Pure vectorized `NumPy` (no `numba`, `pandas`, `polars`, network, or disk I/O).
   - Signals lock strictly on closed candles (`k.x == True`). No centered windows or backward-labeled pivots.
   - Every indicator must have a unit test verifying `compute(candles[:t+1])[t] == compute(candles[:T])[t]`.
4. **Data Transport Discipline (2 vCPU VM).**
   - Layer A (`pt-collector`): `@kline` (`5m..1d`) sharded ≤150–200 streams per `picows` connection, `!ticker@arr`, `!markPrice@arr`, `!forceOrder@arr`, rate-budgeted REST OI/funding.
   - Layer B (`orderbook_worker`): `@depth`, `bookTicker`, and `@aggTrade` ONLY for active focus / radar candidates (never `@aggTrade` across all 500+ futures and 350+ spot pairs).
   - All process pools (collector and delivery/chart_png.py) require `ProcessPoolExecutor(..., mp_context=multiprocessing.get_context("spawn"))` to prevent fork deadlocks.
   - `Matplotlib (Agg)` PNG rendering runs in `ProcessPoolExecutor(max_workers=1)` with vector markers (no color emojis in PNG).
5. **Execution and LIVE admission.**
   - Require in-memory OMS/FSM stubs in tests for OrderNotFound, WS loss and SL failure. No production exchange simulators or replacement of real tests with 1m replays.
   - Use `ccxt.pro.bingx` (`set_sandbox_mode(True)` for VST) with explicit runtime host guard (`if ...: raise RuntimeError(...)`), `listenKey` refresh every 25–30 min, `BOTH` post-fill guard, and `PARTIALLY_FILLED` protection check.
   - Treat `BingXGateway._install_listen_key_keepalive` (`keep_alive_listen_key` override) and the HTTP `Date` fallback in `execution/bingx_gateway.py::BingXGateway.fetch_quote` as mandatory safeguards against `ccxt.pro.bingx` / BingX quirks; never remove them without an upstream fix.
   - In `execution/protection.py::inspect_coverage`, a missing or empty protective order `status` must never be treated as `"open"`.
   - LIVE (`vst_sandbox=False`) reads USDT balance only, never VST. Use `signal_outcomes` for diagnostics only. Admit strategies to LIVE exclusively based on real closed BingX VST demo trades (`Winrate`, `Profit Factor`, `Max Drawdown`).
6. **Forbidden Stack.** In `pt_platform/` and `[project.dependencies]` never introduce `ParquetRecorder`, micro-file streaming, `polars`, `pandas`, `numba`, `httpx`, `requests`, `urllib`, `ClickHouse`, `PostgreSQL`, `Redis`, `RabbitMQ`, or custom BingX HTTP/WS/HMAC clients. Use `meteorjson` (`core/json_codec.py`) and `aiohttp` only. Keep hypothesis, beartype, pytest-cov, pytest-timeout, vulture, import-linter, radon and mutmut exclusively in `[dependency-groups] dev`.
7. **Quality Gate & Permissions.**
   - Follow `docs/PROFILE_2026.md`. Change trading logic only by explicit request with matching documentation. Never add undocumented trading filters, slot limits, or partial-exit rules bypassing `docs/PROFILE_2026.md` and `config.py`. Reference symbols in docs as `module.py::symbol`, never brittle line numbers.
   - Allow exchange clock skew down to `-1_000 <= now_ms - ts_ms` for Binance and BingX.
   - In delivery/static use `escapeHtml` for every API or error value in innerHTML. No external CDN scripts.
   - Before every commit run:
     `PYTHONDEVMODE=1 .venv/bin/python -W error -m compileall -q -x '/\.venv(/|$)' . && .venv/bin/pyright && .venv/bin/ruff check . && .venv/bin/lint-imports && .venv/bin/vulture pt_platform --min-confidence 80 && PYTHONDEVMODE=1 PYTHONASYNCIODEBUG=1 .venv/bin/pytest -q --timeout=25 && node --test tests/signal_ui.test.cjs && git diff --check`
   - `pyright` must pass with **0 errors**. Run branch coverage and a dev-only runtime type pass separately from the production performance measurements. Use BeartypeConf(is_pep484_tower=True) to follow PEP 484 numeric types; never suppress string/None violations.
   - Never commit `config.local.toml`, `data/*.db*`, or `/etc/pt-*.env` (`/etc/pt-platform.env`, `/etc/pt-collector.env`, `/etc/pt-delivery.env`, `/etc/pt-executor.env`). Keep edited files readable (`0644`).
8. **Server Coexistence Policy.** During `pt-*` runs on this 2-core VM, stop `edgehunter-engine.service` and `edgehunter-delivery.service`; never stop VPN, DNS, or `caddy`.
