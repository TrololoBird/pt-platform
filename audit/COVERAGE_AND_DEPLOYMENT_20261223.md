# Critical branch coverage and deployment checklist (2026-12-23)

> Исторический отчёт о покрытии и развёртывании. Условия актуальной приёмки приведены в [реестре исправлений](../docs/audit/PRIZRAK_IMPLEMENTATION_REGISTER_2026-12-29.md).

Base: main 8693ec363e6d1a8f9c4ad53ade23af70c71efde5. No strategy canon, private credentials, live DBs or service settings modified during Step 1.

| Branch-inclusive coverage | Before | Target | Integrated |
|---|---:|---:|---:|
| execution/service.py | 28% | 70% | 81% |
| collector/backfill.py | 20% | 55% | 68% |
| execution/oms.py | 70% | 80% | 85% |
| Total Python | 72% | - | 78% |

All integrated gates returned zero: compileall without warnings, Pyright 0 errors/warnings, Ruff, import-linter (2 contracts kept), full pytest with branch coverage and debug asyncio mode (441 tests), JS (18/18), git diff --check, Vulture (confidence 80). Separate beartype functional pass with PEP 484 numeric tower passed 440 tests; the one unchanged 7.5-second timing-only benchmark was included in and passed the normal coverage run, not the instrumented pass.

## Verified defects and regressions
- Executor: SHORT_LOW_VOLUME is terminal per the requested contract, not an endlessly retried rejection. Graceful shutdown no longer misreports every stopped worker as a critical task failure or obscures the real failure. Tests cover transient retries, terminal refusals, claim recovery, position/order WS failure, balance selection and timestamps, cancellation races, critical task failure and kill switch.
- Collector: an empty or stale initial backfill was reported as successful; a reconnect could clear unresolved interior gaps or empty responses. The configured history window is checked (not only the previous two days), including malformed candle intervals. Incremental requests are allowed when only the tail is missing; recent contiguous short histories for newly listed contracts are accepted without inventing prelisting bars. Full validated REST windows avoid duplicate DB scans. Invalid OI timestamps are rejected instead of using receipt time; malformed, nonfinite, boolean or negative values are rejected and logged. Tests cover BingX catalog failure, spot multiplier mapping, incremental/reconnected series, late closes and transport/rate-limit failures.
- OMS: a direct known exchange ID OrderNotFound could bypass the open-order snapshot and prematurely release a still-live order. Always verify the snapshot, matching exchange/client ID and retaining ambiguous evidence, and then check position side and fills. An incomplete TP1 response could be persisted as sent without a usable exchange/trigger ID; now rejected. Tests cover lost TP1 acknowledgement, half exit, retraced mark, break-even, stop repair, Hedge opposite-side handling, one-way position normalization, ownership and fill-history gaps.

AGENTS.md already contained all required rules (9c52fdb and 028acf0): explicit host check, spawn process pools, no production assert/type-ignore/noqa, separate dev tooling, -1000 ms skew, JS gate. No change necessary.

## Deployment preflight
Before Step 1, collector and delivery active on older runtime; executor inactive/disabled. Execution DB user_version=5 and zero orders/fills/positions, so no migration from schema 1 to 5 needed. /etc/pt-executor.env, /etc/pt-platform.env and config.local.toml absent; systemd inline environment has no VST key or secret. Private VST reconciliation and demo trading cannot be verified without configured demo credentials. Never enable LIVE or bypass the kill switch merely to pass a health check. Coverage is not proof of exchange acceptance or profitability.

Controlled analytics restart and validated hot backups are a separate operational step after this commit; report actual health and any rollback separately.
