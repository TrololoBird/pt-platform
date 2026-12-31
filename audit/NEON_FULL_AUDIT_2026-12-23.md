# Prizrak Trade Platform — Full Red-Team Audit Report (2026-12-23)

> Исторический аудит проектного Neon. Результаты касаются формулы платформы и визуальных ориентиров, а точная авторская формула остаётся неизвестной. См. [реестр исправлений](../docs/audit/PRIZRAK_IMPLEMENTATION_REGISTER_2026-12-29.md).

- **База:** `main` (после `694fa43` / `dc91121`)
- **Итоговый HEAD:** `6580e23` (+ коммит отчёта)
- **Режим:** Adversarial / Red-Team, Repro-First (падающий тест → фикс первопричины → регрессионный набор)
- **Неприкосновенные границы:** `docs/PROFILE_2026.md`, `data/*.db*`, `config.local.toml`, `/etc/pt-platform.env`, ключи и systemd-сервисы **не изменялись и не перезапускались**. Версии схем БД не менялись (`market=8`, `execution=5`, `delivery=2`).

## 1. Сводная таблица по 4 трекам

| Трек | Статус | Исправлено (Critical / High / Medium) | Коммит | Новые тесты |
| --- | --- | --- | --- | --- |
| 1 — Сигналы, статистика и правки `694fa43` | Готово | 9 (0 / 4 / 5) | `a590889` | `tests/test_audit_track1_regressions.py` (10) |
| 2 — Execution / OMS / BingX VST | Готово | 15 (4 / 7 / 4) | `749afb5` | `tests/test_audit_track2_regressions.py` (14) |
| 3 — FIFO, сборщик, Layer B и SQLite | Готово | 14 (2 / 7 / 5) | `b328469` | `tests/test_audit_track3_regressions.py` (8) |
| 4 — Индикаторы, Telegram, PNG и фронтенд | Готово | 12 (2 / 5 / 5) | `6580e23` | `tests/test_audit_track4_regressions.py` (5) + `tests/signal_ui.test.cjs` (+1) |
| **Итого** | **Готово** | **50 (8 / 23 / 19)** | **4 атомарных коммита** | **+37 pytest, +1 JS** |

### Покрытие веток (`pytest --cov=pt_platform --cov-branch`)
- **До (база `dc91121`):** 474/474 passed, **78%** (9639 stmts, 1839 miss, 3040 branches, 419 partial).
- **После (`6580e23`):** 511/511 passed, **79%** (10293 stmts, 1870 miss, 3330 branches, 474 partial).
- `node --test tests/signal_ui.test.cjs`: 26/26 → **27/27 passed**.

---

## 2. Исправленные дефекты по трекам

Формат: `файл:область` → воспроизведение → первопричина → исправление → тест.

### Трек 1 (`a590889`)
1. `pt_platform/storage/market_store.py:prune_candles_for_tf` — обрезка `5m` посреди UTC-суток нарушала выравнивание стыка `5m` → нативный ТФ → переписана на per-symbol PK-seek с выравниванием cutoff к `00:00 UTC` для `tf == "5m"` и `limit >= 288` (правило `fine_history_wins` сохранено) → `test_prune_5m_aligns_to_utc_day_preventing_unaligned_handover`.
2. `pt_platform/collector/signal_tracker.py:_advance_closed` — пропуск последнего `5m`-бара мог оставлять план в вечном `PENDING` → ожидание `entry`-бара только при `bar is None` и `break` сразу после выхода из `PENDING` → `test_signal_tracker_missing_last_5m_bar_does_not_deadlock_pending`.
3. `pt_platform/strategies/profile_strategy.py:_local_obstacles` — закрытие внутри `CHOPPED`-зоны самоинвалидировало валидный вход → проверка по `bars.close[index + 1:]` и дальней кромке (`top` для `LONG` / `bottom` для `SHORT`) → `test_local_obstacles_keeps_inside_chopped_zone_and_close_at_obstacle`.
4. `pt_platform/indicators/liquidity_detector.py:_advance` — при перевороте в `TRAP` сохранялись старые границы `structure_low`/`structure_high` → сброс в `None` при флипе → `test_flipped_trap_clears_opposite_parent_structure_bounds`.
5. `pt_platform/indicators/liquidity_detector.py:_find_squeeze_in_direction` / `_squeeze_target` — `DOUBLE_TRAP` в новом направлении в течение 2 баров после `TRAP` не формировался → возврат `(deep_idx, is_returning) | None` → `test_double_trap_in_new_direction_within_two_bars_of_trap`.
6. `pt_platform/indicators/liquidity_detector.py` (цикл `consumed`) — митигированный `TRAP` не восстанавливал `original_direction` → восстановление исходного направления → `test_consumed_trap_restores_original_direction_on_mitigation`.
7. `pt_platform/strategies/profile_strategy.py` — `NaN`/`<=0` в `price`/`tick_size`/`raw_entry`/`raw_sl`/`target.price` до `round_tick` → явные проверки `math.isfinite` и `> 0` до округления → `test_profile_strategy_nonfinite_price_and_entry_safe`.
8. `pt_platform/delivery/runtime.py:_ind_cache`, `clock_skew_ms`, `get_plans_execution_statuses` — неполный ключ кэша индикаторов (не отличал частичный pre-backfill снимок), приём `bool` как `clock_skew_ms`, тихий `sqlite3.Error` → расширение ключа кэша, отклонение `bool`, логирование `LOGGER.warning` → `test_indicator_cache_key_distinguishes_partial_pre_backfill_snapshot`, `test_collector_telemetry_rejects_bool_clock_skew_and_logs_exec_status_err`.
9. `pt_platform/delivery/web_api.py:_LiveBars.poll`, `ws_live` — кэш `/ws/live` не включал `(funding_rate, open_interest, oi_delta_pct)` и терял первый `bar_closed` после пустого старта → включение OI/funding в `sig`, инициализация `last_tf_closes` до цикла без `if prev_v > 0` → `test_ws_live_emits_first_bar_closed_after_empty_startup`.

### Трек 2 (`749afb5`)
1. `pt_platform/execution/bingx_gateway.py:fetch_quote` — реальный BingX `premiumIndex` возвращает `timestamp: None` (а `info.updateTime` — граница фандинга до ~52 мин) → сброс `last_response_headers = None` перед `fetch_mark_price` и разбор HTTP-заголовка `Date` (UTC) без утечки заголовка от предыдущего `fetch_ticker` → `test_fetch_quote_uses_http_date_header_when_mark_timestamp_absent`.
2. `pt_platform/execution/bingx_gateway.py:_install_listen_key_keepalive` — баг `ccxt.pro.bingx`: `keep_alive_listen_key()` не обновлял `lastAuthenticatedTime`, вызывая смену `listenKey` через 25 мин → обновление `lastAuthenticatedTime` и перепланирование `max(60_000, refresh_ms - 60_000)` → `test_listen_key_keepalive_updates_last_authenticated_time`.
3. `pt_platform/execution/bingx_gateway.py:classify_ccxt_error` — `ccxt.DuplicateOrderId` (коды BingX `101481`, `109201`) наследовался от `InvalidOrder` → явная классификация в `GatewayErrorKind.IN_FLIGHT` → `test_duplicate_order_id_classified_as_in_flight`.
4. `pt_platform/execution/bingx_gateway.py` (VST guard) — `user_url` мог откатиться на `swap_url` → жёсткий `user_url = str(api_urls.get("user", ""))` без fallback (включая `python -O`, без `assert`).
5. `pt_platform/execution/bingx_gateway.py:fetch_my_trades` — верхняя граница обрезала филы впереди локальных часов в пределах допустимого перекоса `-1_000ms` → `hi_bound = max(start, now + 5_000)` → `test_fetch_my_trades_includes_fills_ahead_of_local_clock_within_skew`.
6. `pt_platform/execution/risk.py:evaluate_pre_trade_risk`, `pt_platform/execution/service.py:_process_single_plan` — округление `SL` внутрь и float-погрешность `step_size` → направленный `round_tick` (`floor` для `LONG`, `ceil` для `SHORT`), `Decimal` `ROUND_FLOOR` для `step_size`, удаление преждевременного `ROUND_HALF_UP` `format_price` → `test_risk_sl_rounds_outward_and_step_size_uses_decimal`.
7. `pt_platform/execution/protection.py:inspect_coverage` — truthy строка `"0"` перебивала `stopLossPrice` в `or`-цепочке → отбор первого значения через `parse_positive_float` → `test_protection_ignores_zero_string_stop_price_fallback`.
8. `pt_platform/storage/execution_store.py:upsert_order_conn`, `insert_queued_order` — WS-событие с пустым `clientOrderId` создавало `EXTERNAL`-заглушку и перехватывало `IN_FLIGHT` `BOT`-ордер; `INSERT OR REPLACE` затирал поля → переход на `ON CONFLICT DO UPDATE` и безопасный reclaim `EXTERNAL`-заглушки при сопоставлении по `coid` → `test_in_flight_order_not_hijacked_by_external_stub_row`.
9. `pt_platform/storage/execution_store.py` (`parse_finite_float`, `position_direction_and_side`), `oms.py` — `""`, `"NaN"`, `"inf"`, не-словарные `fee`/`info`, пустой `tp1_price` вызывали сбои и сиротские `QUEUED`-ордера → конечный парсинг с логированием, валидация `tp1_price` до `persist_queued_order`, `isinstance(..., dict)` → `test_malformed_exchange_payloads_do_not_crash_oms_or_store`.
10. `pt_platform/storage/execution_store.py:list_protection_pending_entries`, `update_order_status` — `FILLED` с `filled == 0` терял `protection_pending=1`, статус мог откатиться с `FILLED` в `IN_FLIGHT` → сохранение `protection_pending=1` для `FILLED` и монотонность `_STATUS_RANK` → `test_zero_filled_closed_entry_keeps_protection_pending_and_status_monotonic`.
11. `pt_platform/execution/oms.py:verify_or_repair_protection` — прикреплённые `SL`/`TP` не сохранялись как `owner='BOT'`, а ошибка `cancel_order` вылетала наружу вместо аварийного контура → сохранение прикреплённых `SL`/`TP` как `BOT`, `cancel_order` внутри `try` (игнор `OrderNotFound`), fallback `SL` до emergency close, `sync_recent_fills` до `current_qty()` → `test_verify_protection_persists_attached_sl_tp_as_bot_and_handles_cancel_failure_safely`.
12. `pt_platform/execution/oms.py:_recover_tp1_fill`, `process_tp1` — отсутствие `clientOrderId` в `allFillOrders` и откат цены ниже БУ после TP1 → асинхронный поиск `exchange_order_id` через `fetch_order_by_client_id`, `fallback_sl_price=orig_sl`, перевод `tp1_sent=2` только при реальном БУ → `test_process_tp1_recovers_fill_without_client_order_id_and_falls_back_on_be_retrace`.
13. `pt_platform/execution/oms.py:compute_reserved_risk` — закрытые сделки оставляли фантомную зарезервированную экспозицию → вычитание закрытого объёма из `trades_pnl` (`still_open = max(filled - closed_qty, 0.0)`) → `test_compute_reserved_risk_subtracts_closed_trades_no_phantom_lockout`.
14. `pt_platform/execution/service.py:_watch_balance_loop` — WS `ACCOUNT_UPDATE` BingX (`info` — список) передаёт wallet balance без `availableMargin` → добавлен `_is_ws_account_update(bal)` для debounced REST refresh (`>= 2.0s`), при иных payload сохраняется чтение `free_balance(bal)` → `test_watch_balance_triggers_rest_refresh_instead_of_wallet_balance_overwrite`, `test_balance_stream_scope_and_invalid_data`.
15. `pt_platform/execution/service.py` (`__init__`, `_TRANSIENT_REJECTIONS`, `asyncio.to_thread`), `position_sampling.py` — утечка соединений при ошибке `__init__`, вечное потребление планов на `KILL_SWITCH`/`OperationFailed`, блокирующий SQLite в `async def` → закрытие ресурсов, добавление `KILL_SWITCH`/`KILL_SWITCH_ACTIVE`/`EXCHANGE_TRANSIENT` и `ccxt.OperationFailed`, вынос SQLite в `asyncio.to_thread`, `AUTH_LOCKED`, пакетный `record_fills_batch` → `test_transient_exchange_error_and_kill_switch_do_not_permanently_consume_plan`.

### Трек 3 (`b328469`)
1. `pt_platform/execution/fifo.py`, `pt_platform/execution/oms.py:_owned_remainder` — на одном `ms` SHORT-выход с коротким синтетическим `fill_id` обрабатывался раньше `ENTRY`; `IN_FLIGHT`-ордера с `exchange_order_id=NULL` не джойнились; `VST`-комиссии помечались неполными; нулевая комиссия затирала валюту; `INVALID` side и `inf` fee ломали FIFO и `_owned_remainder` → раздельные `o2`/`o1` джойны, сортировка `ENTRY`-first + `exchange_order_id`, разрешение `VST` в `VST`-режиме для `USDT`, сохранение валюты, отбраковка невалидного `side`/неконечных чисел с `LOGGER.warning` → `test_fifo_same_ms_synthetic_fill_id_short_and_inflight_and_vst_fees`.
2. `pt_platform/storage/execution_store.py:record_closed_trade_conn`, `pt_platform/storage/trade_journal.py:enrich_closed_trade` — `side="BUY"` не джойнился с `position_marks.side="LONG"`, а деление на `entry_price` не защищалось от нуля → нормализация `BUY`→`LONG`/`SELL`→`SHORT` и `NULLIF(t.entry_price, 0)` → тот же тест.
3. `pt_platform/collector/backfill.py:_write_healed_candles`, `heal_reconnected_series`, `pt_platform/collector/service.py:_disconnect_watermark` — если живой бар `N+1` записывался раньше дозагрузки после реконнекта, пропущенный бар `N` не попадал в `pending_evaluations` → сохранение `_disconnect_watermark`, diff уже существующих `open_ts` в БД до вставки, HTF-first порядок дозагрузки и `get_series_max_open_ts` через PK-seek → `test_reconnect_heal_queues_missed_bar_even_after_newer_live_bar_flushed`.
4. `pt_platform/collector/binance_ws.py:shard_streams`, `pt_platform/collector/service.py:_eval_chunk_sync` — таймфреймы одного символа разъезжались по разным шардам WS, а LTF не блокировался при невылеченном HTF → групповая упаковка по символам (`<= max_per_shard`), блокировка LTF при невылеченном HTF, парковка в `_blocked_evals` с релизом в `_drain_evaluations` и при дозагрузке → `test_shard_streams_keeps_all_timeframes_of_symbol_on_same_shard`, `test_shutdown_does_not_ack_unscanned_bars`.
5. `pt_platform/collector/binance_ws.py` (`_BinanceShardListener`, `_run_shard`, `_dispatch_event`, `_handle_kline`) — отсутствие ACK-таймаута, сброс backoff до стабильного аптайма, нулевой jitter, пропуск `st` внутри `k`, невалидированные `kline` → ACK-таймаут 25s, jitter на `secrets.randbelow`, сброс backoff после `>= 30s`, `on_all_shards_connected`, проверка `st` в `k`, строгая валидация `open_ts % step == 0`, `close_ts`, конечности и положительности OHLC → `test_binance_ws_rejects_unaligned_or_nonfinite_kline_and_ob_worker_rejects_bool_st`, `test_ws_only_boolean_true_closes_candle` (фикстура выровнена к кратному `5m`: `1_700_000_100_000`).
6. `pt_platform/collector/backfill.py` (`_fetch_bingx_swap_symbols`, `fetch_bingx_catalogs`, `cached_bingx_catalog`) — пустой каталог BingX мог затереть флаги доступности → исключение `RuntimeError("Empty BingX swap catalog")`, отлов `KeyError`/`TypeError`, fallback для мигрированных записей с `checked_ms==0` → `test_bingx_empty_catalog_preserves_cached_flags`.
7. `pt_platform/collector/backfill.py:_futures_by_base`, `pt_platform/delivery/market_context.py`, `pt_platform/storage/market_store.py:resolve_spot_symbol` — спот-тикеры `PEPE/USDT` / `BABYDOGE/USDT` не находили фьючерсы `1000PEPE`/`1MBABYDOGE` → поддержка префиксов `("1000000", "1000", "1M")` и приоритетный поиск через `spot_instruments.futures_symbol` → `test_spot_to_futures_1000_prefix_lookup_in_market_context`.
8. `pt_platform/storage/db.py:init_schema`, `pt_platform/storage/schemas.py` — старый `market.db` без `meta_json` падал на `idx_profile_zone` до миграции; старый `execution.db` падал на `NULL`-колонках и пересоздавал 8 таблиц при каждом старте → порядок `CREATE TABLE` → `migrate_fn` → `CREATE INDEX`, добавление `meta_json` до `backfill_outcomes`, пересечение колонок `signal_outcomes`/`old_outcomes`, `COALESCE` в `_copy_rows`, `TEMP TABLE` diff без лишнего роста `PRAGMA schema_version` → `регрессионный тест миграции обеих БД с пропущенными полями`.
9. `pt_platform/storage/schemas.py`, `pt_platform/delivery/runtime.py:load_telegram_queue_counts`, `pt_platform/execution/service.py:_consume_new_trade_plans` — `SCAN` на горячих запросах очистки `force_orders`/`htf_cache`/`decision_traces`, поиске `orders` по `plan_id`, подсчёте очереди Telegram и опросе планов → индексы `idx_force_orders_ts`, `idx_htf_cache_close`, `idx_decision_traces_eval`, `idx_orders_plan`, фильтр `WHERE status IN ('PENDING', 'FAILED')`, `UNION`-запрос от `signal_outcomes WHERE status='PENDING'` → `test_hot_queries_use_indexes_zero_scan`.
10. `pt_platform/collector/service.py:_reconnect_heal_loop`, `_flush_pending_writes`, `run` — отсутствие backoff на застрявших сериях (теперь от `_HEAL_RETRY_S` до `300s`), `track_signals` запускался по невылеченным символам и с `now_ms=0`, синхронный `init_schema` в `async def` → исправлено и вынесено в `asyncio.to_thread` → `test_heal_retries_and_enqueues_only_new_closes`.
11. `pt_platform/collector/orderbook_worker.py` — приём `st=True`, риск утечки задач при таймауте закрытия, сброс `_market_acked` без `_on_market_disconnected(gen)`, отсутствие backoff/jitter и дедупликации `_resync_queue` → исправлено всё 5 → `test_binance_ws_rejects_unaligned_or_nonfinite_kline_and_ob_worker_rejects_bool_st`.

### Трек 4 (`6580e23`)
1. `pt_platform/indicators/{divergences,liq_heatmap,neon_channel,disbalance_zones,peak_dump,reversal_zones}.py` — утечка `NaN` в объёмах/ценах (`strength=nan`, `intensity=nan`, `RSI_TRENDLINE_BREAK_*` на `NaN` close), блэкаут микро-цен `1e-9` из-за жёстких `1e-12`-эпсилонов, переполнение `mid * exp(20)` на `1e305` в `neon_channel`, отрицательные пороги `peak_dump` → санитайзинг `np.nan_to_num`, price-relative эпсилоны (`max(abs(p) * 1e-8, 1e-30)`), защита переполнения `neon_channel`, скалярный `math.isfinite` в горячих циклах (ускорение `450x500` бенчмарка под `--cov-branch`) → `test_indicators_micro_price_flat_nan_and_overflow_under_errstate`, `test_benchmark_450_symbols_x_500_bars`.
2. `pt_platform/delivery/service.py` (`_init_alert_cursor_safe`, `_init_oms_cursor_safe`, `_drain_oms_p0_events`), `pt_platform/delivery/runtime.py:load_telegram_health` — вечное молчание Telegram после пересоздания `market.db`/`execution.db`, пропуск свежих стартовых `P0` OMS, коллизия `dedup_key=oms_event_{eid}`, 1 транзакция на каждый `INFO`-ряд → сброс курсора при `cursor > mx`, стартовое окно 120s для OMS P0, `oms_event_{eid}_{created_at_ms}`, батчинг `INFO`-курсора, метрика `alert_cursor_ahead`, `LOGGER.warning` → `test_telegram_cursor_resets_after_db_wipe_and_fresh_oms_p0`.
3. `pt_platform/delivery/service.py:_expire_terminal_signal`, `_dispatch_lane`, `_telegram_alert_loop`, `pt_platform/delivery/web_api.py:lifespan` — падение P0/P1 полосы на битом/не-dict JSON в `photo_path` или удалённом плане, рендер PNG для истёкших P1, синхронные `TelegramDispatcher`/`DeliveryRuntime`/`close` в `async def` → безопасный разбор + истечение битых/удалённых записей, проверка `expires_at_ms` до PNG, перехват `AttributeError`, `asyncio.to_thread` → `test_expire_terminal_signal_handles_malformed_json_and_deleted_plan`.
4. `pt_platform/delivery/telegram.py:send_via_bot_api` — терминальные HTTP `400/401/403/404` логировались без `description` → безопасное чтение и усечённое логирование `description` → `test_telegram_terminal_http_logs_description`.
5. `pt_platform/delivery/chart_png.py:render_chart_png_sync`, `AsyncChartRenderer` — `NaN`/`Inf` ломали пределы оси, далёкий `TP` сжимал свечи, `BrokenProcessPool`/таймаут убивал пул навсегда → конечные границы, price-relative `p_span`, отсечение далёкого TP с ASCII-подписью `TP -> ...`, `asyncio.Lock` + `_respawn_pool()` → `test_chart_png_distant_tp_nan_and_broken_pool_respawn`.
6. `pt_platform/delivery/static/primitives.js:toX`, `signal-stats.js`, `app.js`, `index.html` — `toX` возвращал `null` на внутренних не-точных метках; кнопка дальнего `TP` прыгала `bottom→top` для `SHORT`; `formingBar` отсутствовал в `planEvents`/`fitPlanTimeline`; гонка `planTimelineId` при открытии исторического сигнала >500 баров на активном символе; `NaN`/`RangeError`/`TypeError` в `countdownText`, `fmtTimeRangeUtc`, `renderDropdown`, `trEnum`, `.toFixed`, `total_signals`/`active_count`, `liquidity["toString"]` → все исправлены, `toX` экспортирован, обновлены 12-символьные SHA-256 `?v=...` ключи в `index.html` → `tests/signal_ui.test.cjs` (27/27).

*Подтверждённые чистые проверки Трека 4:* 0 XSS-векторов во всех `.innerHTML`, строгая префикс-инвариантность всех 6 индикаторов, `truncate_safe_html` (5k fuzz-проверок), `INFO` не уходит как `P0`, `ProcessPoolExecutor` использует `spawn`, 0 цветных эмодзи в PNG, 0 внешних CDN-скриптов.

---

## 3. Спорные места и торговые / операционные вопросы (канон не менялся)

1. **`profile_strategy.py:485` (`>` vs `>=` в фильтре локальных препятствий):** оставлен строгий `>`, так как канонические тесты `test_hourly_range_edge_has_to_clear_actual_reward[100.5-PLAN_FORMED]` и `test_local_unbroken_swing_blocks_farther_target` явно трактуют препятствие на уровне цены как уже достигнутое.
2. **`signal_tracker.py` (`fine_history_wins`):** правило приоритета `5m`-истории сохранено (`test_fine_history_wins_on_partially_pruned_native_bar`); причина рассинхрона устранена на уровне `prune_candles_for_tf` (выравнивание к `00:00 UTC`).
3. **Неограниченный возраст `CHOPPED`-родителя и стык HTF-каскада:** стоит отдельно утвердить, нужен ли TTL на `CHOPPED` родительскую зону и единая проверка вложенности HTF.
4. **Гэп через Entry+SL на `PENDING`-сигнале:** текущая логика статистики консервативна; стоит подтвердить канон для открывающих свечей с гэпом за оба уровня.
5. **`LIMIT_ENTRY_ALREADY_CROSSED_*`:** сейчас терминальный отказ — проверить, нужно ли разрешать повтор при кратковременном проколе спреда.
6. **`load_trades_summary()` и программный гейт VST→LIVE:** рекомендуется отдельно отделить `EXTERNAL`-закрытия, `fee_incomplete`-сделки и per-plan KPI перед автоматическим допуском стратегий в `LIVE`.
7. **BingX `BOTH` mode `reduceOnly`:** при первом реальном smoke-прогоне на BingX VST проверить фактическое поле `reduceOnly` в `fetch_open_orders` для `STOP_MARKET`/`TAKE_PROFIT_MARKET`.
8. **`planAutoscale` и сброс `expandPlanTarget` по кнопке «Авто»:** поведение UX оставлено без самовольного изменения; при необходимости сброс можно привязать к кнопке `A` / «Авто».

---

## 4. Хэши коммитов и результаты проверок

- `a590889` — `Fix Track 1 signal handover, obstacles, traps, cache, and live WS`
- `749afb5` — `Fix Track 2 BingX gateway, OMS protection, TP1, risk rounding, and store guards`
- `b328469` — `Fix Track 3 FIFO accounting, collector sharding/heal, and SQLite migrations/indexes`
- `6580e23` — `Fix Track 4 indicator numerical guards, Telegram cursors, chart PNG, and frontend`
- Commit 5 — этот отчёт (`audit/NEON_FULL_AUDIT_2026-12-23.md`)

### Итоговый Quality Gate (выполнен на `6580e23`)
- `PYTHONDEVMODE=1 .venv/bin/python -W error -m compileall -q -x '/\.venv(/|$)' .` → **PASS**
- `.venv/bin/pyright` → **0 errors, 0 warnings, 0 informations**
- `.venv/bin/ruff check .` → **All checks passed!**
- `.venv/bin/lint-imports` → **2 kept, 0 broken** (102 files, 506 dependencies)
- `.venv/bin/vulture pt_platform --min-confidence 80` → **0 findings**
- `PYTHONDEVMODE=1 PYTHONASYNCIODEBUG=1 .venv/bin/pytest --cov=pt_platform --cov-branch --timeout=25 -q` → **511/511 passed, 79% branch coverage** (включая `test_benchmark_450_symbols_x_500_bars`)
- `node --test tests/signal_ui.test.cjs` → **27/27 passed**
- `git diff --check` → **clean**
- Отдельный прогон `beartype` (`BeartypeConf(is_pep484_tower=True)`): **508/509** на первом прогоне (единственный сбой — мок `_Session` в новом тесте `test_telegram_terminal_http_logs_description`), после замены на реальный `aiohttp.ClientSession` и `monkeypatch.setattr(aiohttp.ClientSession, "post", ...)` целевой прогон `tests/test_audit_track4_regressions.py` прошёл **5/5** без предупреждений.
- Проверка инвариантов: 0 `# type: ignore` / `# noqa` в `pt_platform/` и `tests/test_audit_track*.py`, 0 прод-`assert` в `pt_platform/`, 0 запрещённых импортов.
- Боевые БД (`data/*.db*`), `config.local.toml`, `/etc/pt-platform.env`, ключи и systemd-сервисы не трогались и не перезапускались.
