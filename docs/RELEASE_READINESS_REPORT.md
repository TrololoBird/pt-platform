# Release Readiness Report

> Исторический срез. Повторяемость 72/72 характеризует тот же расчёт, а описанная канарейка относится к тогдашним условиям. Сравнение шести окон FRVP характеризует историческую выборку. Текущие рамки приёмки и границы сравнения FRVP описаны в [реестре исправлений](audit/PRIZRAK_IMPLEMENTATION_REGISTER_2026-12-29.md).

> This report records a deployment audit at the baseline below. Its test counts, environment observations and verdict apply to that audit only.

**Date:** 2026-12-26 (UTC)
**Baseline commit:** `a599e5d` (audited live on VPS) → Stage 3 hardening committed on top of `a599e5d` on `main`.
**Safety status:** `kill_switch = True` (default in `pt_platform/config.py::ExecutionConfig`), `pt-executor` = `inactive`. Zero live exchange orders sent.

## Final Verdict

**`GO (Ready for Micro-Risk Live Canary — Infrastructure & Slippage Verification Only)`**

- **GO** for launching a tightly capped micro-risk live USDT canary *only after* explicit human authorization and pre-canary `/etc/pt-executor.env` verification (setting `PT_MIN_PLAN_CREATED_AT_MS` to the deploy timestamp, minimal `PT_RISK_USDT` / `PT_RISK_PCT`, `PT_MAX_CONCURRENT_RISK_PCT`, `PT_MAX_WEEKLY_LOSS_PCT`, `PT_SINGLE_INTRADAY_SLOT=true`).
- **NO-GO** for assuming positive strategy expectancy or scaling to production `0.5% / 1.0%` risk yet: the historical `profile_2026` cohort carries PF **`0.444–0.493`**, and the new `a599e5d` cohort has not yet accumulated closed trades or `MITIGATED` cancellations.

---

## Phase A — Live VPS Stability & New Cohort SQL Audit (`a599e5d`)

- **Services & Memory (`systemctl show`):**
  - `pt-collector`: `active`, `MemoryCurrent = 640 MB / MemoryMax = 1200 MB` (`ws_shards = 18/18`, `degraded = false`, `worker_errors = 0`, `dead_letter_count = 0`, `pending_evaluations = 0`, `spot_1d_ready = true`).
  - `pt-delivery`: `active`, `MemoryCurrent = 119 MB / MemoryMax = 768 MB` (`db_modes: market=ro, execution=ro, delivery=rw`).
  - `pt-executor`: `inactive` (`status = OFFLINE`, `entry_allowed = false`, `block_reason = EXECUTOR_OFFLINE`, `kill_switch = True`).
- **WAL sizes:** `market.db-wal = 12.2 MB`, `delivery.db-wal = 536 KB`, `execution.db-wal = 136 KB`.
- **`external_feeds` / `CRYPTOCAP`:** healthy (`coingecko` row present: `total_market_cap_usd = 1.81T`, `btc_dominance_pct = 54.34%`; `cme_schedule` row present; zero `429`/timeout/error logs in `journalctl`). Yahoo Finance CME scraper remains completely removed. These aggregate figures do not establish circulating supply for individual assets.
- **New cohort (`created_at_ms >= 1798260932896`, `117` plans: `1h: 44`, `15m: 73`):**
  - Structure mix: `PURE_BASE: 72`, `PP: 17`, `TRAP: 16`, `RANGE: 5`, `BASE_ON_BASE: 4`, `BASE_IN_BASE: 2`, `BASE_PLUS_BASE: 1`.
  - **PT-CANON-01 live replay** (`compute_liquidity_detector` on real candles for all `BASE`/`RANGE` plans): **72/72 matched, `unmatched = 0`, `touches < 4 = 0`** (`{4: 43, 5: 22, 6: 4, 7: 3}`).
  - **Geometry & `meta_json`:** `0` bad price/VA orderings, `0` `net_rr < 1.0`, `0` HTF `COUNTER` violations (`WITH: risk_scale=0.5`, `COUNTER: risk_scale=0.25`). The only 17 plans without `zone_val`/`zone_vah` are `('PP', 'PP')` zones.
  - **Lower-TF `FRVP` coverage:** `66/117` (**56.4%**) used `5m` (`1h->5m: 20/44`, `15m->5m: 46/73`); remaining used native TF fallback.
  - **`MITIGATED` check:** `0` `MITIGATED` outcomes occurred yet on `a599e5d` (by `05:10Z`: `115 PENDING`, `2 CANCELLED_BEFORE_FILL/TP_BEFORE_FILL`). Must be re-verified once live `MITIGATED` events accumulate.
  - **API parity.** `/api/signals?limit=200`, `/api/signal-stats` and `/api/trades` returned `200`. The collector removes the obsolete instrument flag in `storage/schemas.py::migrate_market_schema` when it opens an existing database.
- **Historical `profile_2026` cohort stats (`data/market.db`, read-only audit):**
  - `PENDING: 752`, `ACTIVE: 70`, `CANCELLED_BEFORE_FILL: 1178` (`TP_BEFORE_FILL: 736`), `HIT_SL: 196`, `HIT_TP: 21` → closed WR **`9.68%`** (`21/217`).
  - Profit Factor: `coalesce(oms_result_r, result_r)` all 217 = **`0.444`**; `tradable_on_bingx=1` (192) = **`0.465`** (`result_r` = **`0.493`**); `oms_result_r IS NOT NULL` subset (90) = **`0.766`**.
  - `/api/signal-stats` summary (filtered view): `984` total, `86` closed, WR `11.6%`, `total_net_r = -36.84`, `oms_total_net_r = -39.82`, `profit_factor_r = 0.52`, `oms_be_saved_count = 1`.

---

## Phase B — Ground-Truth `FRVP` vs Binance Futures `aggTrades`

23 public REST requests (Binance USDⓈ-M aggregate trades endpoint, `aggTrades`, total IP weight ~`460 < 600`). **`0` `agg_id` gaps** and **`0.00%` volume error** vs SQLite `candles` across all 6 bases:

| Symbol | TF | Bars | Trades | Gaps | Vol err | H/tick | `dPOC(5m)` | `dPOC(native)` | Entry in GT VA | `net R:R` at GT POC |
|---|---:|---:|---:|---:|---:|---:|---:|---:|:---:|---:|
| `GRVT/USDT:USDT` | `1h` | 7 | 2,122 | 0 | 0.00% | 14 | 7.1% | 2.8% | YES | 6.34 |
| `DYM/USDT:USDT` | `1h` | 7 | 4,394 | 0 | 0.00% | 89 | 20.2% | 19.3% | YES | 16.48 |
| `LA/USDT:USDT` | `1h` | 7 | 3,163 | 0 | 0.00% | 58 | **0.0%** | 15.4% | YES | 3.22 |
| `ONE/USDT:USDT` | `15m` | 7 | 2,627 | 0 | 0.00% | 122 | 13.1% | 13.3% | YES | 6.72 |
| `VELVET/USDT:USDT` | `15m` | 7 | 1,444 | 0 | 0.00% | 91 | 2.2% | 2.4% | YES | 7.43 |
| `W/USDT:USDT` | `1h` | 7 | 5,509 | 0 | 0.00% | 48 | 8.3% | 8.1% | YES | 4.88 |

- **Entry in GT VA:** **`6/6` (100%)**.
- **Median `dPOC(5m)` = `7.74% H`** vs **median `dPOC(native)` = `10.68% H`** (27.5% relative improvement; zero systemic binning/tick bias — `DYM` and `ONE` reflect bimodal intrabar volume distributions, `GRVT` has 14 ticks so 1 tick = `7.1% H`). Note: `7.74% H` exceeds the `5%` stretch goal and is recorded transparently.

---

## Phase C — Autonomous Visual Inspection (Playwright + Vision)

- **18 PNGs captured and visually inspected** (16 live Web UI screenshots in `/tmp/pt_stage3_visual/` + 2 `render_chart_png_sync` PNGs), compared against `docs/references/03_pt_reversal_zones.jpg` and `docs/references/07_pt_liquidity_detector.jpg`.
- **10 plan views (`1920x1080`):** `BTC 1h PURE_BASE`, `ETH 15m PURE_BASE`, `W 1h PURE_BASE`, `POWR 1h PP`, `1000PEPE 1h TRAP`, `XTZ 1h BASE_ON_BASE`, `COOKIE 1h RANGE`, `RVN 1h BASE_IN_BASE`, `JCT 4h TRAP ACTIVE`, `PONS 1h`. All showed clean 4+ touch boxes, logical SL/TP placement, `D2-17` off-range badges (`ETH 15m`, `JCT 4h`).
- **Additional views:** `Stats` tab displays both `Static Full` and `OMS 50% TP1 + БУ` columns; `ETH 4h` with `Neon` + `Peak & Dump` is uncompressed (`D2-17`); `Spot 1D` hides `PP_EARLY` noise; mobile `390x844` has full Russian translations and fullscreen chart height `758px` on `844px` viewport (`D2-19`).
- **Defect found & fixed:** right-edge `Peak & Dump` labels (`"Порог ★"`, `"Интерес"`) slightly clipped in `pt_platform/delivery/chart_png.py::render_chart_png_sync` → moved inside right edge (`x = n - 0.85`, `ha = "right"`, translucent `bg` pill, `clip_on = True`), visually re-verified on `17_render_spot_1d_0g_fixed.png`.

---

## Phase D — `pyright strict` & Defects Fixed from Reviews

1. **`pyrightconfig.json`:** enabled `"strict": ["pt_platform/core"]` and full strict rule set (all `report*` diagnostics extracted from installed `pyright 1.1.414`, keeping `"reportMissingTypeStubs": "none"` only for untyped third-party `ccxt`). Resolved all 151 errors across `core/types.py` and `execution/{bingx_gateway,oms,protection,entry_policy,service}.py` with zero `# type: ignore`, zero `# noqa`, and zero production `assert`.
2. **`PT-CANON-01` `1h` `compact_body_range` gap** (`egm-codebase-details` P1): `pt_platform/indicators/liquidity_detector.py::compute_liquidity_detector` now passes `min_touches=4` to `compact_body_range`. Added `tests/test_structures.py::test_1h_compact_body_range_requires_four_touches`; updated pre-`PT-CANON-01` Dec 18 fixtures in `tests/test_registry.py::test_btc_hourly_december_exits` and `tests/test_structures.py::test_compact_hourly_exit_never_closes_inside_zone_bounds`.
3. **Missing `INCOMPLETE` UI badge** (`egm-codebase-details` P1): added `INCOMPLETE: "Неполные данные"` in `pt_platform/delivery/static/signal-stats.js`, updated `?v=2be0f6f4a6f0` in `pt_platform/delivery/static/index.html`, and added assertion in `tests/signal_ui.test.cjs`.
4. **Empty `clientOrderId` quirk** (`Boost Breaker` P2): `pt_platform/execution/oms.py::OrderManagementSystem.sync_recent_fills` now uses `str(raw_coid) if raw_coid else None` so `""` never blocks later enrichment.
5. **Docs synchronization:** aligned `docs/PROFILE_2026.md` and `docs/PRIZRAK_YOUTUBE_SPEC.md` (`enable_setup2_range=False`, removed nonexistent `cme_basis_pct`, fixed `core/types.py::cme_market_schedule` path, inclusive `frvp_va_pct` stop rule & `rows=64`, CoinGecko `CRYPTOCAP` notes, canonical `module.py::symbol` references).
6. **Lint/style cleanups:** resolved `PLW0108` (`core/types.py`), 5× `E501` (`execution/bingx_gateway.py`), `I001`/`F401`/`E501` in tests.

---

## Phase E — Multi-Layer Review & Verification Results

- **Independent Reviews:**
  - `egm-codebase-details`: flagged `compact_body_range` `min_touches=3`, `INCOMPLETE` badge, and doc drift — **all fixed**.
  - `egm-implementation-readiness`: **`READY WITH CAVEATS`** (safety invariants verified; documented pre-canary gates below).
  - `Boost Breaker -> Judge`: **`PASS`** on Phase D code/safety (no P0/P1 runtime defects; all `ruff`/`pyright`/empty-`coid_str` items fixed).
  - `CodeRabbit` CLI / `SonarQube` CLI: **`SKIPPED`** (`NO_CODERABBIT_CLI`, `NO_SONAR_CLI`, `NO_CONFIG_FILES`).
- **Final `pt-gate` (all passed, exit 0):**
  - `PYTHONDEVMODE=1 python -W error -m compileall`: **OK**
  - `pyright`: **`0 errors, 0 warnings, 0 informations`**
  - `ruff check .`: **`All checks passed!`**
  - `lint-imports`: **`Contracts: 4 kept, 0 broken.`** (108 files, 565 dependencies)
  - `vulture pt_platform --min-confidence 80`: **0 issues**
  - `pytest -q --timeout=25`: **`686 passed`**
  - `node --test tests/signal_ui.test.cjs`: **`37/37 passed`**
  - `git diff --check`: **OK**
- **Indicator benchmark:** `CAUSALITY=OK`, `ema200_shift_diff=0.2218`, `est_450sym=5.78s`.
- **Browser audit (`tools/browser-audit/audit.mjs`):** **`ok: true`**, `matchedBars: 500`, `matchedSignals: 300`, `scrollWidth == innerWidth` across `1920x1080`, `1366x768`, `390x844` (re-run post-restart below).

---

## Canonical Unification Addendum (2026-12-26)

- **Single project & clean nomenclature:** UI/API build labels unified to `"canonical"`; zero version splits, obsolete sandbox flags, or unwired config flags remain.
- **Core & OMS fixes verified:**
  - Pre-publication gate in `collector/service.py::CollectorService._evaluate_single_bar_sync` blocks `LOW_VOLUME` (`<$5M` LONG / `<$25M` SHORT), `NOT_ON_BINGX`, and `MONITORING_TAG` before inserting into `trade_plans`/`signal_outcomes` (recorded as `REJECTED` decision traces).
  - Configurable `monitoring_denylist` (`BB`, `JOE`, `MANTRA`, `RVN`, `SAGA`, `STRAX`, `TNSR`, `WAXP`) + `monitoring_denylist_updated_at` in `config.py::ExecutionConfig`, enforced in `collector/backfill.py::BinanceRestBackfill.discover_instruments`, `collector/service.py::CollectorService._evaluate_single_bar_sync`, and `execution/bingx_gateway.py::BingXGateway.is_market_delisting_or_monitoring`, exposed in `/api/health`.
  - Persistent `structural_zones` table & incremental lifecycle (`storage/structural_zones.py::sync_structural_zones` invoked via `strategies/higher_timeframes.py::HigherTimeframes.native_liquidity`) lifting the 500-bar window cap and feeding `CHOPPED` transitions to `storage/recovery.py::recovery_trigger`.
  - `htf_structural_trend` excludes `INVALIDATED` PP; `_find_squeeze_in_direction` verifies deep `VA` contact; `compact_body_range` applies `_is_horizontal_range` anti-drift.
  - `collector/signal_tracker.py` wired with `recovery_trigger` for `RECOVERY_BE_ON_RETEST` + `CHOPPED` parity (`oms_result_r`, `oms_be_hit`).
  - `Accumulation.range_status` (`RANGE_EXPANDED`), `first_touch_side`, optional `enable_mtf_retest_entry` (`MTF_RETEST_CONFIRM`), Setup 2 `POTENTIAL_RANGE` 4th-point entry with `TP1` at opposite boundary and runner target at next opposing level.
  - `OrderManagementSystem.execute_plan` executes a single atomic `POST_ONLY` entry per plan with `pre_send_gate` recheck; multi-leg grid, auto-hedge/pyramid, and blind weekend CME cancellation were removed.
  - `strategies/spot_planner.py::build_spot_pool_plans` uses untested `1D`/`1W` structural supports with `>=20%` spacing, `target_x2_price`, `take_profit_50pct_free_coins=True`, `sl_price=None`, and `SPOT_ISOLATED_NO_UTA`.
- **Delta hardening verified (`P0-1..P1-6` + parity & lifecycle gaps):**
  - `execution/oms.py::OrderManagementSystem.execute_plan` re-evaluates `pre_send_gate` and `auth_locked` immediately before every grid leg and breaks immediately if `verify_or_repair_protection` fails (preventing unprotected `:leg2`/`:leg3` submission).
  - `execution/service.py::ExecutorService._cancelled_entry_plans`, `_recovery_be_plan_ids`, and `storage/execution_store.py::list_expired_bot_entries` operate directly on single-order `plan_id` values.
  - `execution/oms.py::OrderManagementSystem.verify_or_repair_protection` writes a durable `IN_FLIGHT` order row before every protective SL/TP `POST` (primary and fallback) and allows fallback SL strictly on explicit `GatewayErrorKind.REJECT`, never on `NetworkError` / `RequestTimeout` before reconciliation.
  - `collector/signal_tracker.py` keeps single-entry `oms_result_r` parity with `execution/oms.py::OrderManagementSystem.process_tp1` and `process_recovery_be`; `_missing_prefix_detected` matches `_closed_bars` (`until = min(first_5m - 1, now_ms)`) so uncovered `native`/`5m` seam holes mark `INCOMPLETE / MISSING_PREFIX_BARS`.
  - `storage/structural_zones.py` enforces causal `max_confirmed_ts` / `max_updated_ts` bounds (skipping writes on historical replays) and provides `prune_terminal_structural_zones` (30-day terminal retention, preserving active/trap and pinned `signal_outcomes` zones, invoked from `collector/service.py::CollectorService._run_chunked_prune`); `strategies/higher_timeframes.py::HigherTimeframes._compute` syncs `1d` (and `4h`/`1h`) zones into `structural_zones`; `delivery/runtime.py::DeliveryRuntime.get_or_compute_indicators` loads aged active zones for Web UI parity and includes `quote_volume` / `taker_buy_quote_volume` in the `blake2b` cache key.
  - `strategies/profile_strategy.py::_evaluate_setup2_range` enforces directional `first_touch_side` and reports `tp1_net_rr` separately from `tp_net_rr` (`net_rr`, `planned_net_rr`); `/api/health` (`delivery/schemas.py::HealthResponse`, `delivery/web_api.py`) exposes `monitoring_denylist_stale` (`age > 14d` or missing) with rate-limited warning logs (plus collector startup warning).

## Pre-Canary Hardening Caveats (Status After Follow-Up)

1. **Executor remains blocked.** The deployment audit found stale plan admission settings, non-canary sizing and missing live credentials. Keep `pt-executor` inactive and `kill_switch=True` until the environment and admission checks have been reviewed.
2. **RESOLVED — Atomic `reconciled`-epoch commit:** `execution/oms.py::OrderManagementSystem.startup_reconciliation` accepts `expected_epoch` + `commit_reconciled=False`, and `ExecutorService._reconcile_after_disconnect` / `_protection_and_ttl_loop` commit `reconciled=True` strictly via `OrderManagementSystem.commit_reconciled` after `await self._refresh_balance()` only when `(admission_epoch, reconcile_epoch)` is unchanged. Verified by `tests/test_executor_service.py::test_ws_disconnect_during_reconcile_or_balance_refresh_never_exposes_entry_allowed`.
3. **RESOLVED — Pre-POST durable `IN_FLIGHT` intent for `emergency_close_position`:** `execution/oms.py::OrderManagementSystem.verify_or_repair_protection` persists a deterministic `IN_FLIGHT` `EMERGENCY` row (`_make_deterministic_coid`) strictly before `POST` and blocks duplicate retries until `_reconcile_emergency_in_flight` verifies zero order/fill and intact qty on exchange. Verified by `tests/test_oms.py::test_emergency_close_timeout_persists_in_flight_and_blocks_duplicate_post_until_reconciled`.
4. Accumulate live `MITIGATED` cancellations and closed micro-risk USDT trades (`Winrate`, `PF`, `Max DD`, `STOP_MARKET` slippage in `execution.db` aggregated per cycle) before scaling risk.
