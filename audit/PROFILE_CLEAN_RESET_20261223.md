# Profile clean reset, 2026-12-23

> Исторический срез после сброса. Границы модельных исходов и актуальные требования к структуре и защите приведены в [реестре исправлений](../docs/audit/PRIZRAK_IMPLEMENTATION_REGISTER_2026-12-29.md).

Authorized operator reset of historical diagnostic signals, not trading executions. Backend build: 694fa43. Executor stopped and unchanged.

All three services stopped before backups: data/backups/{market,execution,delivery}_pre_reset_20261223_040339.db. Every backup passed SQLite quick_check. Market reset removed 1966 trade_plans, 1966 signal_outcomes, 52217 decision_traces, 4247 alerts, 20680 HTF cache rows, 3102 divergence and 3102 peak/dump scanner rows, 359 reversal scanner rows. Pending evaluations already empty. Foreign-key check and quick_check passed. Delivery outbox cleared; last_alert_seq_id explicitly set to 0 (deleting it alone would initialize from MAX and potentially skip the first new alerts). Execution DB retained unchanged; no orders/positions/consumed plans/OMS events before reset.

All retained tables matched the backup exactly by count and ordered SHA3 SQL hash before restart: candles 1793067, spot_candles_1d 171611, instruments 517, spot_instruments 359, market_context 756988, latest_quotes 517, force_orders 151389.

Collector started at 04:04:42 UTC and migrated market schema to v8, with price-based risk as the default excursion formula. Delivery started at 04:04:53 UTC. Backfill complete at 04:05:39 UTC (2959/3102 futures series already current, 143 fetched; 294/359 spot pairs current, 65 fetched). 18/18 WS acknowledged, degraded false, runtime_errors empty. At 04:05:43 UTC candles 1793584, spot 171611, trade plans/outcomes/traces zero, six new alerts seq 1..6 created after start. Later all 3102 futures scanner series and 359 spot scanner entries rebuilt; HTF 2068 = four TFs x 517. Signal-stats all zero; no false zero excursion averages.

Playwright detected stale cached primitives.js while fresh app.js instantiated PlanOverlayPrimitive: TypeError. Fixed by hashing content of the four first-party assets in index.html and added a regression to enforce exact cache keys. Reloaded actual terminal: HOME 15m candles and zero signal statistics visible; new hashed assets loaded, no new console errors. Existing error log entry was from pre-fix load. No service restart required for the static fix. Full normal gate 474 Python and 26 JS, Pyright 0, Ruff clean, two import-linter contracts, git diff check clean.
