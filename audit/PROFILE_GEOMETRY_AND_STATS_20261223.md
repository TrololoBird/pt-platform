# Profile geometry, targets, excursions, chart verification (2026-12-23)

> Исторический срез. Геометрия модели и статистика сигналов проверяются отдельно от авторских сетапов и фактических исполнений. См. [реестр исправлений](../docs/audit/PRIZRAK_IMPLEMENTATION_REGISTER_2026-12-29.md).

Base: main 0a7538747e7575b7f6a31a288160e7e06fdec2ef. Implements user-specified blocks A--E and updates PROFILE_2026.md. No production database migration, service restart, keys, config, orders, or trading-mode changes authorized by this prompt.

## Changes

- A: one/two-bar and multilevel DOUBLE_TRAP, causal inversion timestamps, only deepest squeezed zone consumed; exclude flip/squeeze bar from new stop invalidation; finite ATR, unfinished wide range cap 6 ATR, safe FRVP VA tie and bounds, CHOPPED nested parent, PP shadow/outer HTF stop.
- B: HTF target age 120/120/90 higher bars, 18/20/25 working-timeframe ATR distance (1D unbounded within window), no future confirmation, confirmed local swings and opposite structural edges as nearest-obstacle veto, retained exact target zone metadata, valid TP1 spacing. No invented targets or fee changes.
- C: scale-independent RSI, period and finite-data safeguards, CVD clipping, consistent missing OI, protected swing break precedence, directional exact tick rounding, cache prefix and native/week atomic projection, one-bar lower-timeframe lag, corrupt JSON and empty frame handling.
- D: market schema v8 excursion_formula, idempotent migration with exact retained contiguous candles, explicit fee-based/unknown units, exclude fee-based and unavailable metrics from averages, preserve status/prices/PnL. Existing live schema remains v7; migration runs only in collector on a future authorized restart.
- E: visible candle + Entry/SL scaling, explicit expand/collapse distant TP control, exact IN/TP1/SL/TP markers, historic timeline fit including later exits, old API warning, target provenance band and historical exact-ID/price recovery, safe text rendering. Revised JS supports old running API with missing metadata.

TradingView tie-break confirmation: https://www.tradingview.com/support/solutions/43000502040-volume-profile-indicators-basic-concepts/ (equal adjacent volume: nearer POC, then upper row). The local OHLCV VA coverage rule remains >=70% per canon.

## Five real historical cases (read-only 500 closed candles per symbol at publication)

| Symbol | Published TP | Distance from close (ATR) | New target / plan diagnostic |
|---|---:|---:|---|
| EDEN | 0.15875 | 102.71 | no eligible target |
| TRUTH | 0.012907 | 79.02 | no eligible target |
| DRIFT | 0.009327 | 62.61 | no eligible target |
| ALCH | 0.02945 | 73.32 | no eligible target; plan RANGE_MIDDLE |
| HOME | 0.003097 | 13.67 | target exists but NEAR_OBSTACLE 0.006763, 1.8013 net R vs minimum 2.5 |

All five old target IDs and prices reproduced in baseline before changes. These are isolated as-of rule checks, not a backtest or profitability claim. Old published records remain unchanged.

## Excursion and UI verification

Read-only extraction into a separate in-memory SQLite: 427 filled rows (250 HIT_SL, 28 HIT_TP, 149 ACTIVE), 21,028 retained candle rows. All reconstructed using price-based risk; 0/250 HIT_SL with MAE < 1 after reconstruction. No update of live records. Exact historical target ID/price recovery validated on LA, LIGHT, BTC and HOME; missing geometry is explicitly unavailable, not fabricated.

## Gates (exit 0)

- compileall with PYTHONDEVMODE and warnings as errors; Pyright 0 errors/warnings; Ruff; import-linter 2/2 contracts; Vulture >=80; git diff --check.
- Full normal pytest, dev/asyncio debug, timeout 25: 474/474, including both original timing benchmarks without relaxed limits.
- Node signal UI: 25/25.
- Separate beartype functional pass, PEP484 numeric tower: 472/472, timing benchmarks excluded only from instrumented pass. Initial stdin harness failed two multiprocessing spawn tests due to nonexistent <stdin> main file; corrected by a temporary guarded Python runner, no test or production changes needed.
- Separate branch coverage: 472/472, overall 78%; liquidity detector 98%, accumulation 99%, swing breaks 100%, HTF 92%, Profile 91%, signal tracker 92%, stats 97%.

Production remained on previous running Python code: pt-collector PID 1343860 and pt-delivery PID 1343861, started 00:23:26 UTC, both active; pt-executor inactive. Health endpoint status ok, collector degraded false. Live market user_version=7 and prior 74 SL rows below 1R remain unchanged. Updated browser API and schema v8 require later authorized rollout; no live Playwright revalidation of the new server process during this no-restart task. There is no git remote configured; no push claimed.
