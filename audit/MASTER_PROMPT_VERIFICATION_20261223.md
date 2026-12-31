# Independent master-prompt verification, 2026-12-23

> Историческая проверка реализации. Разделение тестов платформы и методической приёмки зафиксировано в [реестре исправлений](../docs/audit/PRIZRAK_IMPLEMENTATION_REGISTER_2026-12-29.md).

Scope: VPS main, baseline 9c52fdb37da891cc6f726c4a7b9ae7b2927bfa5c. The existing master-audit commit already included dev dependencies, Pyright and Ruff policy, import-linter contracts, NumPy errstate, Hypothesis and SQLite migration tests. Verified directly and added missing enforcement in AGENTS.md. The strategy canon in docs/PROFILE_2026.md was not changed.

## Observed checks

| Check | Baseline | Final |
|---|---:|---:|
| compileall with -W error | 0 | 0 |
| Pyright errors/warnings | 0/0 | 0/0 |
| Ruff | 0 | 0 |
| import-linter | 2 kept | 2 kept |
| Python strict/async suite | 376 passed | 400 passed |
| JS unit suite | 16 passed | 18 passed |
| vulture min confidence 80 | 0 findings | 0 findings |
| git diff --check | 0 | 0 |
| Python branch-inclusive coverage (rounded) | 71% | 72% |
| Python executor service | 26% | 28% |
| Python Binance WS | 26% | 49% |
| Python BingX gateway | 53% | 59% |
| JS signal-stats line coverage | 88.57% | 94.44% |

Beartype default configuration initially failed collection in five test files because it does not implement Python typing's implicit int-to-float numeric tower by default. Repeated with documented is_pep484_tower=True, retaining the type assertions. First such run: 36 failing tests, 340 passing. Runtime forward references, structural Protocol and typed local Telegram test sessions corrected. Final runtime-instrumented functional suite: 399 passed; one timing-only benchmark was separately measured without instrumentation (passed the original 7.5 s bound, 5.47 s whole item in the prior gate; also passed both final normal and coverage suites). The unchanged benchmark fails at 11.44 s under full instrumentation, which is not a production performance result. See https://beartype.readthedocs.io/en/latest/api_claw/.

## Reproduced defects and fixes

- core/types.py:29 and collector/delivery callers: 11 type-ignore comments and unchecked narrowing; actual validated Timeframe contract, explicit non-null source row, regression against diagnostic suppressions and invalid values.
- indicators/common.py:97 and strategies/common.py: imports previously hidden behind TYPE_CHECKING blocked runtime checking; runtime-checkable structural snapshot and resolvable type references. Existing Hypothesis and snapshot factory tests failed before repair.
- tests/test_wave3_delivery_telegram.py:31: None passed instead of ClientSession; real local session, transport prevented/stubbed in tests only; no network.
- strategies/common.py:106: infinite TP returned NaN in R:R; validate finite prices and outputs, test_nonfinite_reward_is_rejected_without_nonfinite_metrics.
- execution/protection.py:28: malformed raw exchange info raised AttributeError; contradictory hedge-side protection could be counted in BOTH. Block unknown data and contradictory direction; preserve existing test of same-direction ownership. Tests test_malformed_raw_protection_is_not_accepted and test_both_rejects_contradictory_position_side.
- execution/service.py:353: a future balance timestamp admitted an entry; reject missing timestamp and beyond -1000 ms skew, regression across boundaries and failure states.
- delivery/static/signal-stats.js:8 and app.js: formatters inserted malformed API counts or formatter text into HTML and emitted nonfinite values/invalid date exceptions; reject invalid numbers, escape text, safe dates and ages. Two JS regressions failed before fix.
- collector/binance_ws.py: dispatch and channel handlers accepted COIN-M, fabricated source time using receipt clock, reused old market context, and accepted strings/numbers as candle closure. Filter st, require exchange E, ignore older per-symbol channel ticks and require boolean true. Regression in tests/test_collector_math.py; preserve signed clock telemetry contract. Binance wire reference: https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/ws-streams/market
- execution/bingx_gateway.py: fetch_quote malformed mark raw info caused AttributeError; malformed numeric mark caused ValueError; boolean mark was converted to 1. All invalid inputs fail closed; independent missing mark timestamp remains zero. Tests test_gateway_invalid_mark_payload_fails_closed and test_gateway_never_borrows_bbo_timestamp_for_mark.

## Limits and open work

No production DB, config.local.toml, or environment secrets changed. No restart, exchange account, actual order, Telegram message or live trading action. Collector and delivery checked active on existing runtime, executor remains offline. New code verified in main; running process provenance is not the new commit until controlled deployment. The final test coverage is not exhaustive: collector/backfill 20%, collector/service 41%, executor/service 28%, OMS 70%; 38 D/E/F complexity findings before the last wire fixes. Do not claim the whole product free of defects. Optional mutmut and eslint/tsc were unavailable. Numeric validity and causality checked on existing property tests, not private exchange execution. Profitability and LIVE admission still require real closed VST trades; signal_outcomes are diagnostics only.
