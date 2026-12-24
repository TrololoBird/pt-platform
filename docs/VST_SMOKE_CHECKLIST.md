# Первый smoke-тест BingX VST

Исполняет оператор после ручного добавления ключей. Рабочий каталог `/opt/pt-platform`. Для теста нужен отдельный пустой демо-счёт без чужих ордеров. Доступ к панели BingX VST для аварийного закрытия должен быть открыт заранее. Результаты проверки фиксировать в UTC без ключей, подписей и listenKey.

## 1. До разрешения входов

- [ ] Проверить `systemctl is-active pt-collector pt-delivery pt-executor edgehunter-engine edgehunter-delivery`. Первые два сервиса активны, остальные остановлены. Не останавливать VPN, DNS и Caddy. Проверить `systemctl cat pt-executor` и путь `EnvironmentFile=-/etc/pt-executor.env`.
- [ ] При остановленном исполнителе сохранить согласованную резервную копию текущей execution.db командой SQLite `.backup` из read-only подключения в закрытый каталог оператора. Зафиксировать исходный `PRAGMA user_version` и `PRAGMA quick_check`. Не копировать один файл БД без WAL.
- [ ] Через `sudoedit /etc/pt-executor.env` внести только демо-ключи `BINGX_VST_API_KEY`, `BINGX_VST_API_SECRET`. Установить `PT_BINGX_VST=true` и сначала `PT_KILL_SWITCH=true`. Юнит `deploy/systemd/pt-executor.service` загружает `/etc/pt-executor.env` поверх общего резервного `config.py::DEFAULT_ENV_PATH` (`/etc/pt-platform.env`), поэтому проверить `chmod 600 /etc/pt-executor.env` (и `/etc/pt-platform.env`, если используется), владельца и отсутствие LIVE-ключей в обоих файлах. Секреты не передавать в командной строке, Git или логи.
- [ ] В `[execution]` локальной конфигурации проверить `vst_sandbox=true`, `hedged=false`, `enable_tp1_breakeven=false`, `max_open_positions=1`. Задать минимальные подходящие денежные лимиты. Проверить переопределения `PT_RISK_USDT` и `PT_RISK_PCT`. С учётом stepSize, minQty и большего из 5 USDT и minNotional разрешить только минимальный допустимый объём. Если лимит не позволяет минимальный объём, оставить отказ. Проверить все ещё действующие планы (`signal_outcomes.status = 'PENDING'`) перед снятием блокировки, сервис автономно обрабатывает подходящие планы.
- [ ] Выполнить `systemctl start pt-executor` с закрытым входом. Наблюдать `journalctl -fu pt-executor` и `curl -fsS http://127.0.0.1:8765/api/health`. Только исполнитель при старте вызывает `storage/schemas.py::migrate_execution_schema` (целевая схема v5): если исходная схема `< v5` — проверить миграцию до v5; если уже v5 — проверить `user_version = 5` и `quick_check` из второго подключения только для чтения.

```sh
sqlite3 -readonly data/execution.db 'PRAGMA query_only=ON; PRAGMA user_version; PRAGMA quick_check;'
```

- [ ] Убедиться в режиме VST. `ccxt.pro.bingx` вызывает `set_sandbox_mode(True)`, проверяет хосты swap, user и ws.linear. При LIVE, ошибке хоста или авторизации остановить тест. Проверить синхронизацию BOTH, завершённую сверку позиций и заявок, свежий баланс, приватные потоки orders и positions, запрет новых входов. Убедиться, что сессия сохраняется при обновлении listenKey через 25 минут.
- [ ] При расхождении данных или сбое миграции сохранить диагностику, остановить исполнитель при отсутствии открытого риска. Не менять вручную таблицы, номера версий и статусы.

## 2. Проверка одной заявки

- [ ] При готовности счёта и подтверждённых ограничениях установить `PT_KILL_SWITCH=false` и выполнить `systemctl restart pt-executor`. Проверить повторную сверку. Использовать естественный свежий план Profile с допустимым стопом после округления цен до биржевого шага по фактическим правилам `execution/risk.py::evaluate_pre_trade_risk`: до стопа минимум 5 тиков (`strategies/common.py::stop_too_few_ticks`), дистанция стопа не ниже порога комиссий и спреда `STOP_BELOW_FEE_FLOOR` (по умолчанию `0,18%`) и не выше потолка `config.py::ExecutionConfig.effective_max_stop_pct` (`min(0.10, max_stop_pct)`, то есть не выше `10%` либо строже при меньшем `execution.max_stop_pct`), чистое соотношение прибыли к риску от `2,5R` (`strategies/common.py::check_stop_and_net_rr`). Не вставлять планы вручную.
- [ ] Сверить идентификатор плана, символ, сторону, объём, `expires_at_ms = 0` (в таблице `orders` — `NULL`) и цены. Проверить получение bid/ask через `fetch_ticker`, отдельной mark-цены через `fetch_mark_price`, свежесть котировки и отсутствие пересечения спреда при POST_ONLY. Сопоставить округлённую геометрию, комиссии, спред и net R:R ≥ 2,5.
- [ ] Для неисполненной заявки проверить отмену по событию стратегии/зоны (фиксированный таймер TTL в коде снят, `expires_at_ms == 0`): при переходе `signal_outcomes.status` в `CANCELLED_BEFORE_FILL` (`TP_BEFORE_FILL` либо потеря рабочей зоны `MITIGATED`, `CHOPPED`, `INVALIDATED`, `WINDOW_EXPIRED` на закрытии свечи) цикл `execution/service.py::ExecutorService._protection_and_ttl_loop` через `execution/oms.py::OrderManagementSystem.poll_and_expire_orders` и `storage/execution_store.py::list_expired_bot_entries` отменяет остаток заявки на бирже и в `orders`. При исполнении до события отмены сценарий отмены отметить непроверенным до следующей подходящей заявки.
- [ ] После первого fill, включая PARTIALLY_FILLED, проверить сторону и размер фактической позиции BOTH. Без ожидания полного исполнения сверить обе защиты на исполненный объём, направление закрытия и SL/TP по `orderId` и `triggerOrderId`. При изменении размера проверить обновление защиты. Убедиться в отсутствии TP1, автопереноса и второй интрадей-заявки.
- [ ] При отсутствии защиты, ошибочном направлении или дублировании немедленно прекратить тест. Через VST отменить остаток входа и закрыть незащищённую позицию, сверить нулевой остаток и отменить оставшиеся защитные ордера. Остановка процесса сама по себе не отменяет биржевые заявки.

## 3. Рестарт и закрытие

- [ ] Только при подтверждённых на бирже SL и TP записать идентификаторы и количество. Вернуть `PT_KILL_SWITCH=true` для запрета новых входов и выполнить `systemctl restart pt-executor` в середине позиции. Убедиться в повторной сверке, сохранении защиты и отсутствии повторной отправки того же плана. Проверить `consumed_plans`.
- [ ] После штатного закрытия сверить нулевую позицию, отсутствие оставшихся заявок и вторичного открытия. Для каждого запроса ограничить выборку демо-аккаунтом и временем теста. Пример проверки последних строк:

```sh
sqlite3 -readonly -header -column data/execution.db <<'SQL'
PRAGMA query_only=ON;
SELECT account_id,plan_id,symbol,role,client_order_id,exchange_order_id,trigger_order_id,
       position_side,status,amount,filled,price,expires_at_ms,protection_pending
FROM orders WHERE mode='VST' ORDER BY rowid DESC LIMIT 15;
SELECT account_id,fill_id,symbol,side,position_side,exchange_order_id,price,amount,fee,fee_currency,ts_ms
FROM fills WHERE mode='VST' ORDER BY ts_ms DESC LIMIT 15;
SELECT account_id,plan_id,symbol,amount,entry_price,exit_price,gross_pnl,fee_total,
       fee_currency,fee_incomplete,net_pnl,close_origin,closed_at_ms
FROM trades_pnl WHERE mode='VST' ORDER BY closed_at_ms DESC LIMIT 15;
SQL
```

- [ ] Сверить уникальность fill_id в рамках счёта, символа и стороны, количество, средние цены, комиссии и FIFO. При неполных комиссиях не подтверждать чистый PnL. Сохранить протокол и отметки о непроверенных сценариях. После подтверждения отсутствия открытого риска выполнить `systemctl stop pt-executor`, оставить блокировку входов. Smoke не является оценкой доходности.
