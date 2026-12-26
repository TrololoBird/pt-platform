# Мастер-план продукта: Prizrak Trade Platform (Финальная выверенная версия)

> **Статус: АРХИВНЫЙ ДОКУМЕНТ (до старта Этапа 0; НЕ является источником актуальных правил).**
>
> **Актуальные источники истины:** операционные и инженерные правила — [`AGENTS.md`](../AGENTS.md), каноническая торговая спецификация и фактическая калибровка — [`docs/PROFILE_2026.md`](PROFILE_2026.md), техническая спецификация методики канала — [`docs/PRIZRAK_YOUTUBE_SPEC.md`](PRIZRAK_YOUTUBE_SPEC.md). (Исторический VST-регламент и демо-допуск упразднены.)
>
> **УСТАРЕЛО / ОТМЕНЕНО в этом документе** (помечено также непосредственно в §2, §4, §6, §7):
> - **§1, §5:** упоминания `демо BingX VST → реал`, оценки прибыльности по сделкам демо-счёта BingX VST и журнала VST → упразднены; платформа переходит к двухступенчатому LIVE-допуску без VST (`AGENTS.md` #5).
> - **§4:** `assert` для проверки VST-хоста в рантайме → заменён на безусловный `RuntimeError` (`AGENTS.md` #5, `execution/bingx_gateway.py::_verify_vst_host`).
> - **§4:** «без сравнения цен Binance vs BingX» → заменено на обязательный контроль базиса `max_basis_pct` (`execution/risk.py::evaluate_pre_trade_risk`).
> - **§4, §6, §7:** автостратегия `Peak & Dump` (`strategies/peak_dump_strategy.py`) → исключена из автоторговли (модуль отсутствует, `indicators/peak_dump.py` используется только как контекст).
> - **§4:** отказ от `1D`-фьючерсов, `expires_at_ms` TTL (`now_ms > expires_at_ms`) и отложенный до V2 `TP1/БУ` → в текущем коде `1D` разрешён (`strategies/profile_strategy.py::ALLOWED_TFS`), TTL снят (`expires_at_ms=0`), а `50% TP1 + БУ` уже реализованы в `execution/oms.py::OrderManagementSystem.process_tp1` (`enable_tp1_breakeven=True`).
> - **§2, §6, §7:** ранние `bar_limits` (`5m=400`), единый `/etc/pt-platform.env` и критерий `CPU < 15%` на 2 vCPU для 500+ пар → заменены актуальными значениями `config.py::DEFAULT_BAR_LIMITS` (`5m=600`), `collector/service.py::CollectorService._run_chunked_prune` (`15m>=1400`, `30m>=700`, `5m>=576`) и отдельными `/etc/pt-{collector,delivery,executor}.env` (`AGENTS.md` #7).
>
> **Рабочая директория:** `/opt/pt-platform`  
> **Эталонные скриншоты:** `docs/references/01..07_*.jpg`

---

## 1. Концепция, границы системы и режим работы на сервере

Платформа объединяет три независимых контура на единой рыночной базе и работает на текущей 2-ядерной VM (`Ubuntu 22.04.5 LTS`, `2 vCPU`, `3.8 GiB RAM`):

1. **Аналитический веб-терминал (замена TradingView):** интерактивный график по всему рынку Binance USD-M (300–450 монет) на локальном **`TradingView Lightweight Charts v5.4.0`** (`delivery/static/vendor/`) с переключением ТФ, нативными подвалами (`Multi-Pane`), 6 чекбоксами графических индикаторов и таблицами живых сканеров.
2. **Сигнальный радар в Telegram:** тематические ветки форума (лента сигналов, `Liquidity Radar Pro`, оповещения `OrderBook`, монитор дивергенций, спотовые зоны дна) с централизованным троттлингом под лимиты Telegram и асинхронным рендером PNG-графиков.
3. **Автономный торговый исполнитель (демо BingX VST → реал):** изолированный ордерный движок поверх штатного `ccxt.pro.bingx` (`set_sandbox_mode(True)`), принимающий `TradePlan` от стратегий и ведущий сделки с жёстким риск-менеджментом.

### Операционные правила сервера
* **Изоляция ресурсов на 2-ядерной VM:** на время работы с `pt-*` останавливаются сторонние сервисы (`edgehunter-engine.service`, `edgehunter-delivery.service`); **VPN, DNS и `caddy` остаются нетронутыми**.
* **Принцип проверки стратегий:** локальные бэктест-лаборатории, симуляторы и 1m-реплееры исключены. Корректность математики и отсутствие перерисовки проверяются чистыми unit-тестами (`Zero-Repainting`) и живым smoke-прогоном на BingX VST; прибыльность оценивается **исключительно по реальным закрытым сделкам на демо-счёте BingX VST** через три метрики: **Winrate**, **Profit Factor** (с учётом комиссий) и **Max Drawdown**.

---

## 2. Данные, актуальные биржевые API (2026) и охват рынка

Потоки данных строго разделены на два слоя, чтобы держать 300–450 пар на 2 ядрах CPU без перегруза и файловой свалки.

### Слой A — Широкий рынок (все активные USDT-M пары Binance)
* **Актуальные WS-эндпоинты Binance USD-M Futures (2026):**
  * `wss://fstream.binance.com/market/stream` — `@kline` (`5m`, `15m`, `30m`, `1h`, `4h`, `1d`) и `!forceOrder@arr` (1 крупнейшая ликвидация за 1000 мс — используется как валидатор каскада).
  * `wss://fstream.binance.com/public/stream` — высокочастотные потоки стакана/тикера (для Слоя B).
  * **Шардирование WS:** 300–450 пар × 6 ТФ = 1800–2700 стримов → обязательное шардирование по ≤150–200 стримов на одно `picows`-соединение.
  * **Критическая поправка под 2 vCPU:** `@aggTrade` **НЕ** подписывается на весь рынок в Слое A — дельта тейкеров (`taker_buy_quote_volume`) берётся напрямую из нативных свечей `@kline`.
* **Справочник инструментов (`instruments`):** все активные пары Binance USDT-M через `ccxt.async_support.binanceusdm` (`load_markets`), шаги цены/лота, 24ч объём и флаг `tradable_on_bingx`. Таблица `MMR_L` для `PT Heatmap` — фиксированные стандартные тиры плеч (`10x / 25x / 50x / 100x`), чтобы `pt-collector` работал полностью без приватных API-ключей Binance.
* **Свечи (`OHLCV` + `taker_buy_quote_volume`):**
  * Нативные закрытые свечи (`k.x == True`) по всему рынку: **`5m`, `15m`, `30m`, `1h`, `4h`, `1d`** (без каскадной зависимости старших ТФ от 1m-роллапа).
  * ТФ **`1m`**: только для активного фокуса (Слой B).
  * **Скользящее окно в `market.db`:** `1m` — 300 баров, `5m` — 400, `15m` — 500, `30m` — 400, `1h` — 600, `4h` — 500, `1d` — 500 баров (~1.4 года под спотовые зоны дна).
    > **УСТАРЕЛО / ОТМЕНЕНО:** в актуальном коде `config.py::DEFAULT_BAR_LIMITS` задаёт `5m=600`, а `collector/service.py::CollectorService._run_chunked_prune` удерживает минимум `1400` баров на `15m`, `700` на `30m` и `576` на `5m` (см. [`docs/PROFILE_2026.md`](PROFILE_2026.md)).
  * **Старт без дыр:** сначала открывается WS-буфер (`picows`), затем REST-backfill (`ccxt.async_support.binanceusdm`) строго до отметки старта WS; разрыв определяется по `open_ts - prev_open_ts > tf_ms`.
* **Рыночный контекст:** `!ticker@arr` + `!markPrice@arr` + REST-опрос фандинга (`fetch_funding_rates`, массовый) и Open Interest (`fetch_open_interest` посимвольно, т.к. `fetchOpenInterests` у Binance отсутствует) раз в 5 минут через единый инстанс `ccxt.async_support.binanceusdm` (`enableRateLimit=True`, `await exchange.close()` при остановке) и жёсткий `VenueBudget` / rate-limiter (приоритет: ликвидные пары и `tradable_on_bingx`, свой непрерывный архив в `market.db`).

### Слой B — Точечный микроскоп (`OrderBook`, `@aggTrade` и `Liquidity Radar`)
* Отдельный изолированный воркер, не блокирующий цикл свечей.
* Подписка на `@depth`, `bookTicker` (`/public/stream`) и при необходимости `@aggTrade` (с фильтром `nq`) **только для активного фокуса и монет в зоне интереса** `PT Liquidity Detector` / `Peak & Dump`.
* **Канал передачи фокуса из UI:** `pt-delivery` пишет выбранную пользователем монету в свою `delivery.db` (таблица `ui_focus`), а `pt-collector` читает `delivery.db` в `mode=ro` раз в 1–2 сек (Single-Writer не нарушается).
* Детерминированная реконструкция L2-стакана (WS-дельты в буфер → REST-снимок глубиной 500 → проверка `U <= lastUpdateId + 1 <= u` → авто-`resync` при пропуске).

---

## 3. Спецификация 8 модулей индикаторов (`indicators/`)

### Единый контракт без перерисовки (`Zero-Repainting`)
* Каждый модуль — один чистый файл (`150–350` строк на чистом векторизованном **`NumPy`**, без `numba`, `pandas`, `polars`, сетевого и дискового I/O).
* Сигнал фиксируется **строго по закрытию свечи (`k.x == True`)**. Запрещены центрированные окна (`center=True`, двусторонние фильтры); все пивоты с правым плечом `R` маркируются строго на баре подтверждения `t`, а не задним числом на `t - R`.
* **Обязательный unit-тест каузальности:** прогон индикатора на префиксе `candles[:t+1]` обязан выдавать идентичный результат на баре `t` по сравнению с полным массивом `candles[:T]`.

### Разделение 8 модулей: 6 графических слоёв + 2 сканера/радара

#### А. 6 графических индикаторов (независимые чекбоксы на графике)

| # | Модуль | Роль в системе | Визуализация (по эталонам `docs/references/`) | Каузальная математика и жизненный цикл |
|---|---|---|---|---|
| 1 | **`PT Liquidity Detector`** (`liquidity_detector.py`) | **Триггер / Уровень + Цель** | `07_pt_liquidity_detector.jpg`: красные/зелёные рамки баз + серые микробазы; полупрозрачные полосы тянутся вправо **только** от нерасторгованных баз (строго выбранный ТФ) | База: **4+ чётких точек границ** + сжатие (`Range / ATR_14 <= 1.8–2.5` на 6–20 барах) + **полноценный выход** (displacement `>= 1.2–1.5 ATR`) + ПОК базы. **1-е касание с реакцией → уровень удаляется** (повторный вход только при сломе на МТФ). Сквозной пробой → **Ловушка** (смена полярности). Сквозной прокол туда-обратно без остановки → **Двойная ловушка** (уровень остаётся свежим). Поддержка 4 конструкций: **Чистая база**, **База + база**, **База на базе**, **База в базе**. Отдельно фиксируются **Рейндж** и **ПереПриор (`ПП`)**: зона `ПП` = вся тень свечи экстремума, подтверждение `ПП` = закрытие **2–3 полных тел свечей того же ТФ** |
| 2 | **`PT Heatmap`** (`liq_heatmap.py`) | **Ориентир / Цель + Магнит** | `06_pt_heatmap.jpg`: горизонтальные толстые ярко-красные (>80-й перцентиль) и фиолетовые (50–80-й) полосы; **жёсткий обрыв ровно на свече касания** | От значимых свингов и приростов `ΔOI > 0` проецируются уровни плеч `L ∈ {10, 25, 50, 100}` с учётом `MMR_L` по бинам `0.25 ATR`. При пересечении `[L_t, H_t]` полоса мгновенно переходит в `SWEPT` и обрывается на баре `t`; старые неснятые пулы экспоненциально затухают; `!forceOrder@arr` валидирует каскад |
| 3 | **`PT Neon Channel`** (`neon_channel.py`) | **Контекст / Фильтр** | `05_pt_neon_channel.jpg`: пунктирная средняя + двойная фиолетовая полоса сверху и двойная бирюзовая снизу с мягкой заливкой + статус (*«Цена внутри канала»*) | **Каузальная (односторонняя) регрессия Надарая — Ватсона** (гауссово ядро только по прошлым лагам `k ∈ [0, W-1]`, `W=60, h=14`) + адаптивный разброс `σ_t = 0.5*MAE_t + 0.5*ATR_14`. Внутренняя граница `m̂_t ± 2.0σ_t`, внешняя `m̂_t ± 3.0σ_t` |
| 4 | **`PT Disbalance Zones`** (`disbalance_zones.py`) | **Подтверждение / Фильтр** | `04_pt_disbalance_zones.jpg`: Multi-Pane подвал `[-100; +100]` (красно-зелёная гистограмма, статус *«Вне зон внимания»*), лёгкая подсветка экстремумов + маркеры (в UI `🚀`, в PNG — векторная стрелка/значок) | `D_t = 100 * tanh((w1*Z_price + w2*Z_rsi + w3*Z_delta) / s)`, где `Z_price = (C - EMA_50)/ATR_14`, `Z_rsi = (RSI_14 - 50)/15`, `Z_delta` — сглаженная дельта тейкеров из свечи. Зона внимания `|D_t| >= 55`; сигнал при `|D_t| > 65` и развороте осциллятора |
| 5 | **`PT Peak & Dump`** (`peak_dump.py`) | **Триггер (Mean-Reversion)** | `01_pt_peak_and_dump.jpg`: вертикальные тонкие синие/красные полосы, 3 грейда маркеров (ромб / золотой / снайпер), плашки справа `Порог ★` / `Зона перегрева` / `Зона интереса` + компактная таблица-сканер в левом нижнем углу | `Z_dev = (C - EMA_20)/ATR_14`, `V_spike = V/SMA_50(V)`. **Ромб:** `|Z_dev| > 2.5` + `RSI_7` (>78 / <22). **Золотой:** + `V_spike > 2.2` + фитиль `>= 35%` диапазона. **Снайпер:** + пробой `Порога ★` (`|Z_dev| > 3.2`) + спад OI (при свежести `oi_age <= 10m`) или дивергенция дельты свечи |
| 6 | **`PT Зоны разворота`** (`reversal_zones.py`) | **Спот-монитор дна (`1D`)** | `03_pt_reversal_zones.jpg`: бирюзовая линия `Macro Floor` под ценой, красные точки касания, зелёные вертикальные бары набора под линией + Multi-Pane подвал `0..100` (бирюзовая заливка, фиолетовая линия, подсветка столбцов) | На дневных свечах (`1D`): `Macro Floor = EMA_100(L_t) - k * ATR_50` + индекс капитуляции `0..100` (просадка от 180–365д хая, сжатие волатильности, тест `L_t <= 1.05 * Floor_t` при затухании продаж) |

#### Б. 2 аналитических сканера/радара (отдельные панели UI и ветки Telegram)

| # | Модуль | Роль | Вывод | Математика |
|---|---|---|---|---|
| 7 | **`Монитор дивергенций`** (`divergences.py`) | **Фильтр / Алерты** | Карточки и таблица дивергенций на `15m / 1h / 4h / 1d` | Классические и скрытые дивергенции/конвергенции цены против `RSI(14)`, `CVD` и `OI` по подтверждённым пивотам (`R=3`, дистанция 8–60 баров, проверка чистоты луча без промежуточных пересечений) |
| 8 | **`OrderBook & Liquidity Radar`** (`orderbook_radar.py`) | **Микроструктура / Алерты** | Сводки плотностей и локальных пулов в Telegram и на графике | Нормализация глубины в полосах `5/10/25/50 bps` к медианному 5m-объёму монеты + **фильтр спуфинга** (`level_lifetime_sec >= 30–60s`, учёт `cancel_to_fill_ratio`) |

---

## 4. Торговые стратегии, методика Prizrak_Trade и автономный OMS

Стратегии читают выходы индикаторов и выдают единый контракт **`TradePlan`**:
`plan_id` (детерминированный), `symbol`, `tf`, `strategy`, `strategy_bar_ts`, `direction`, `entry_mode`, `entry_price`, `sl_price`, `tp_price`, `created_at_ms`, `expires_at_ms`, `risk_scale`, `reason`.

### Матрица ролей и общие правила стратегий
* **Генераторы входов (Triggers):** `PT Liquidity Detector` (Стратегия 1), `PT Peak & Dump` (Стратегия 2).
* **Фильтры и подтверждения (Confluence):** `PT Neon Channel`, `PT Disbalance Zones`, `Монитор дивергенций`, опционально сужение полос Боллинджера и совпадение с `MA/EMA 200`.
* **Цели и ориентиры (Targets/SL):** встречные свежие базы того же ТФ / `СТФ` (`ТФ-1` — только промежуточный ориентир, `ТФ-2` игнорируется), кластеры `PT Heatmap`.
* **Защита от «ловушки таймфрейма»:** пробой базы `4h` засчитывается строго по закрытию `4h`-свечи, а не по `15m`-стоповому объёму.
* **Асимметрия шортов по ликвидности:** для всех автоматических `SHORT` (в обеих стратегиях) вводится повышенный порог `24h volume` / ликвидности — шортятся только «тяжёлые» структурные монеты, низколиквидные «ракеты» допускаются только в `LONG`.
* **Антиспам-кулдауны:** настраиваемый cooldown на `(symbol, strategy, direction)` для алертов и повторных `TradePlan`.
* **Упрощение управления позицией в v1:** строго **1 ордер входа + 1 атомарный `tp_price` + 1 атомарный `sl_price`** ради надёжности OMS. Частичный технический тейк, перенос SL в безубыток и сетки доборов — отдельный апгрейд **v2** после сбора статистики на демо.
  > **УСТАРЕЛО / ОТМЕНЕНО в части `TP1/БУ`:** в текущем коде V1 авто-`TP1` (`50%`) и перевод `SL` в БУ (`+0.30%`) уже реализованы в `execution/oms.py::OrderManagementSystem.process_tp1` (`enable_tp1_breakeven=True`); отложена только ручная/многоступенчатая логика сверх `TP1` (сетки доборов, пирамидинг). При этом статистика UI (`delivery/signal_stats.py::load_signal_stats`) моделирует закрытие всей позиции без `TP1/БУ`.

### Конкретные стратегии
1. **Стратегия 1 — «Профиль Рынка» (`strategies/profile_strategy.py`, `15m / 1h / 4h`):**
   * Вход от **1-го касания** свежей нерасторгованной зоны `PT Liquidity Detector` (ПОК-база, Рейндж, подтверждённый `ПП`, Двойная ловушка); ослабленные зоны — только с подтверждением (`Neon Channel` / `Disbalance Zones` / дивергенция / слом на МТФ).
   * **Стоп-лосс:** откладывается строго от **самой дальней шпильки (сквиза)** базы с буфером `10–20%` высоты базы (или `1–3%` безопасный буфер / за локальный стоповый объём при «Базе в базе»). **Жёсткий потолок для фьючерсов:** если расчётный стоп превышает `5–10%` (конфигурируемый порог, типично для крупных `1D` баз), фьючерсный `TradePlan` не создаётся (такие базы уходят только в алерты/спот).
     > **УСТАРЕЛО / ОТМЕНЕНО в части отказа от `1D`-фьючерсов:** в актуальном коде `1D` разрешён в `strategies/profile_strategy.py::ALLOWED_TFS` (в пределах общего потолка `ExecutionConfig.effective_max_stop_pct = min(0.10, max_stop_pct)`), а ослабленные зоны и `PP_EARLY` не участвуют в автопланах (см. [`docs/PROFILE_2026.md`](PROFILE_2026.md)).
   * **Тейк-профит:** единый `tp_price` на ближайшей встречной нерасторгованной базе того же/старшего ТФ или кластере `PT Heatmap`; честный `net R:R` с учётом комиссий и спреда.
2. **Стратегия 2 — «Peak & Dump» (`strategies/peak_dump_strategy.py`, `15m / 30m` по всему рынку):**
   > **УСТАРЕЛО / ОТМЕНЕНО:** автостратегия `Peak & Dump` (`strategies/peak_dump_strategy.py`) **исключена из автоторговли** и отсутствует в `pt_platform/strategies/`; модуль `indicators/peak_dump.py::compute_peak_dump` используется только как контекстный сигнал и в UI/DecisionTrace (`AGENTS.md`, [`docs/PROFILE_2026.md`](PROFILE_2026.md)).
   * Рабочее ядро — **`15m` и `30m`** строго по **золотым/снайперским** сигналам с приоритетом **лимитного (`maker` / `Post-Only`) входа** (круг `~0.04%` вместо `~0.12%` у taker).
   * Жёсткий пропуск аномально широких сигнальных свечей (где реальный стоп `>= 2.0 ATR`); цели `1.5–2.5 ATR`.
3. **Спот-монитор (`PT Зоны разворота`, `1D`):** только алерты в Telegram-ветку, без фьючерсных ордеров.

### Автономный исполнитель (`pt-executor` на `ccxt.pro.bingx`)
* **Шлюз (`execution/bingx_gateway.py`, ≤250 строк):** тонкая обёртка над единым на процесс инстансом `ccxt.pro.bingx` (`enableRateLimit=True`, `newUpdates=True`, `options={'defaultType': 'swap', 'listenKeyRefreshRate': 1_500_000}`, `streaming={'keepAlive': 25_000, 'maxPingPongMisses': 2}`, `set_sandbox_mode(True)` для VST с жёстким `assert` хоста на старте, обязательный `await exchange.close()` при завершении).
  > **УСТАРЕЛО / ОТМЕНЕНО (опасное требование `assert`):** в рантайме `pt_platform/**` запрещены любые `assert` (`AGENTS.md` #1, #5); проверка VST-хоста выполнена через безусловный `RuntimeError` в `execution/bingx_gateway.py::_verify_vst_host`.
  * **Загрузка и точность:** `await load_markets()` один раз на старте; все цены и объёмы форматируются строго через `price_to_precision` / `amount_to_precision` (передача строго `amount`, без `cost`).
  * **Режим позиций:** на старте синхронизация One-Way (`BOTH`, `hedged=False`) или Hedge (`hedged=True`) с реальным режимом счёта (`set_position_mode` / конфиг), чтобы `positionSide` и `reduceOnly` не конфликтовали.
  * **Атомарные SL/TP и `Post-Only`:** в `create_order` передаются именно словари `params={'stopLoss': {'triggerPrice': ..., 'type': 'STOP_MARKET', 'workingType': 'MARK_PRICE'}, 'takeProfit': {'triggerPrice': ..., 'type': 'TAKE_PROFIT_MARKET', 'workingType': 'MARK_PRICE'}}` (НЕ плоские `stopLossPrice`/`takeProfitPrice`, которые в `ccxt.bingx` создают отдельный триггерный ордер) и `params={'postOnly': True, 'clientOrderId': ...}` для maker-лимитников.
  * **Потоки CCXT Pro:** независимые `while True` задачи для `watch_orders()`, `watch_positions()`, `watch_balance()` поверх общего WS `swap:private` и встроенного single-flight `authenticate()` / `keep_alive_listen_key`. **Запрещено** оборачивать `watch_*` в `asyncio.wait_for` — обрыв детектирует `streaming.keepAlive`.
  * **Классификация ошибок CCXT:** `NetworkError` / `RequestTimeout` при отправке ордера → `IN_FLIGHT` (без слепого ретрая, статус выясняется через `fetch_order` / `watch_orders`); `RateLimitExceeded` / `DDoSProtection` → backoff; `AuthenticationError` → `P0` алерт; `InvalidOrder` / `InsufficientFunds` → отказ плана без повтора.
* **Передача `TradePlan` при `Single-Writer`:** `pt-executor` читает `market.db` в `mode=ro` (проверка `PRAGMA data_version` каждые `250–500 мс`), игнорирует планы с `now_ms > expires_at_ms` и ведёт таблицу `consumed_plans (plan_id PRIMARY KEY, status, ts_ms)` в `execution.db` для 100% идемпотентности.
  > **УСТАРЕЛО / ОТМЕНЕНО (`expires_at_ms` TTL):** таймеры TTL сняты, `expires_at_ms = 0` сохраняется лишь для совместимости схемы, а отсечка исторического хвоста при старте выполняется через `ExecutionConfig.min_plan_created_at_ms` / `ExecutorService._effective_min_plan_created_at_ms` ([`docs/PROFILE_2026.md`](PROFILE_2026.md)).
* **Pre-Trade Risk Gate (`execution/risk.py`):** проверка `tradable_on_bingx`, валидной котировки на самом BingX (`bid/ask/mark > 0`, **без сравнения цен Binance vs BingX** — демо-счёт VST используется для визуальной демонстрации сделок), сайзинг от риска (`risk_usdt` или `%` от `'VST'`/`'USDT'`) с учётом `cost_pct`, проверка потолка стопа, запрет `LIMIT` при уже пробитой `entry_price` на BingX, лимиты открытых позиций/экспозиции, глобальный kill-switch.
  > **УСТАРЕЛО / ОТМЕНЕНО («без сравнения цен Binance vs BingX»):** в актуальном коде действует обязательный контроль базиса между `mark` BingX и `binance_mark` через порог `ExecutionConfig.max_basis_pct` (`1.5%`, отказ `BINANCE_BINGX_BASIS_TOO_WIDE` в `execution/risk.py::evaluate_pre_trade_risk`).
* **OMS & FSM (`execution/oms.py`):**
  * Детерминированный `clientOrderId` пишется в `execution.db` **до** отправки в сеть.
  * Per-symbol `asyncio.Lock`: `QUEUED → SUBMITTED → WORKING → PARTIALLY_FILLED → FILLED → CLOSED / EXPIRED / CANCELLED`; таймаут/5xx → `IN_FLIGHT` (без слепого ретрая, статус выясняется через `fetch_order` / Private WS).
  * Атомарные `stopLoss`/`takeProfit` в `create_order` + **обязательная post-fill проверка защиты** для `MARKET` в режиме `BOTH` **и для `PARTIALLY_FILLED` лимитных ордеров** (при несоответствии объёма защиты фактическому `positionAmt` — перевыставление SL/TP, при отсутствии SL — немедленное аварийное закрытие).
  * **Startup Reconciliation:** сначала сверка ордеров/филлов/позиций с биржей, потом разрешение новой торговли; чужие позиции помечаются `EXTERNAL`.

---

## 5. Архитектура процессов, хранение и интерфейс

### Три изолированных процесса и три независимые SQLite WAL (строгий Single-Writer)

| Процесс (`systemd`) | Единственный писатель БД | Читает `mode=ro` | Ответственность |
|---|---|---|---|
| **`pt-collector`** | `data/market.db` (`WAL`, `synchronous=NORMAL`, `BEGIN IMMEDIATE`) | — | Сбор свечей `5m..1d` (+ `1m` фокус) по 300–450 парам, OI/funding, точечный L2 `OrderBook`, расчёт 8 модулей на закрытии свечи, запись алертов и `TradePlan` |
| **`pt-executor`** | `data/execution.db` (`WAL`, `synchronous=NORMAL`, `BEGIN IMMEDIATE`) | `data/market.db` | Забор `TradePlan` с `consumed_plans`, Pre-Trade Risk, OMS на `ccxt.pro.bingx`, журнал сделок и метрик (`Winrate`, `Profit Factor`, `Max Drawdown`) |
| **`pt-delivery`** | `data/delivery.db` (`WAL`, `synchronous=NORMAL`) | `data/market.db`, `data/execution.db` | Веб-терминал (`FastAPI` + `Lightweight Charts v5.4.0`), Telegram-диспетчер, фоновый рендер PNG |

### Веб-терминал (`pt_platform/delivery/web_api.py` + `pt_platform/delivery/static/`)
* Локальный `Lightweight Charts v5.4.0` (`pt_platform/delivery/static/vendor/`), `Multi-Pane` под `Disbalance Zones` и `Зоны разворота`, `ISeriesPrimitive` на Canvas для боксов `Liquidity Detector`, полос `Heatmap` с обрывом, двойного `Neon Channel` и зон `Peak & Dump`.
* Поиск по 300–450 монетам, переключение ТФ, 6 чекбоксов слоёв, таблицы сканеров (`Peak & Dump`, `Дивергенции`, `Зоны разворота`), журнал демо-сделок BingX VST с `Winrate / Profit Factor / Max Drawdown`, `/api/health`.
* **Ноль прямых походов на Binance REST из веб-процесса** — только `mode=ro` к `market.db` и `execution.db`. Внешний доступ — через уже установленный `Caddy` (HTTPS + базовая авторизация).

### Telegram-диспетчер по 5 тематическим веткам (`pt_platform/delivery/telegram.py`)
* Потолок **16 msg/min** на всю супергруппу (4 в резерве от квоты 20 msg/min), уважение `retry_after` при 429, приоритеты (`P0`: статус/аварии BingX VST; `P1`: торговые сигналы и `Liquidity Radar`; `P2`: `OrderBook` и дивергенции) и батчинг однотипных алертов за 5–10 сек.
* **Отправка с PNG по протоколу Telegram Bot API:** для карточек с графиком сначала рендерится PNG (~250 мс в `ProcessPoolExecutor(max_workers=1)`, маркеры вроде `🚀` рисуются векторно без цветных emoji) и отправляется **одним** `sendPhoto` (PNG + caption, экономит квоту вдвое и избегает невалидного `editMessageMedia` поверх текста). При таймауте рендера (>2 с) — fallback на обычный `sendMessage`.
* Все статусы отправки, `tg_message_id` и offset команд хранятся строго в `data/delivery.db`.

---

## 6. Проверенный стек (`/opt/pt-platform/.venv`), структура и инженерные правила

* **Окружение (уже установлено и проверено):** `Python 3.14.8`, `uvloop 0.22.1`, `picows 2.3.1`, `ccxt 4.5.97` (пин коммита `88567eda42d16eeb9a9d8a92575afb6d94d39367`), `numpy 2.5.4`, `aiohttp 3.14.5`, `meteorjson 3.13.0`, `sqlite3 3.53.1`, `fastapi 0.168.1`, `uvicorn 0.58.0`, `pydantic 2.14.4`, `matplotlib 3.11.2`, `pillow 13.0.0`, `pyright 1.1.414`, `ruff 0.17.7`, `pytest 9.2.0`, локальный `lightweight-charts 5.4.0`.
* **Чёрный список (строго запрещено):** `ParquetRecorder`, микрофайлы на диск, `Polars`, `pandas`, `numba`, `ClickHouse`, `PostgreSQL`, `Redis`, `RabbitMQ`, самописные клиенты BingX, бэктест-лаборатории/мок-биржи, `httpx`, `requests`, `urllib`, миксины-комбайны, `TYPE_CHECKING __getattr__`, искусственное дробление на *_helper.py (ориентир для связной подсистемы до 900–1000 строк, функции до 50–80), тихие `except Exception: pass`.
* **Качество кода:** `.venv/bin/pyright` = **0 errors**, `.venv/bin/ruff check .` = **0 errors**, `compileall`, `pytest -q`, `git diff --check`. Права файлов — `0644`, секреты только в `/etc/pt-platform.env` *(**УСТАРЕЛО / ОТМЕНЕНО:** на сервере используются отдельные сервисные env-файлы `/etc/pt-collector.env`, `/etc/pt-delivery.env`, `/etc/pt-executor.env` по `AGENTS.md` #7; `config.py::DEFAULT_ENV_PATH` задаёт лишь запасной путь)* (никогда в git).

### Целевая структура `/opt/pt-platform`
*(Исторический эскиз структуры на момент Этапа 0; из перечисленных ниже файлов `strategies/peak_dump_strategy.py` **УСТАРЕЛО / ОТМЕНЕНО** и не входит в кодовую базу.)*
```text
/opt/pt-platform/
├── AGENTS.md
├── pyproject.toml
├── pyrightconfig.json
├── docs/
│   ├── MASTER_PLAN.md
│   ├── lightweight-charts/typings.d.ts
│   └── references/01..07_*.jpg
├── data/                         # market.db, execution.db, delivery.db (в .gitignore)
├── tests/
└── pt_platform/
    ├── config.py
    ├── core/{json_codec,types}.py
    ├── storage/{db,schemas}.py
    ├── collector/{binance_ws,backfill,orderbook_worker,service}.py
    ├── indicators/
    │   ├── liquidity_detector.py
    │   ├── liq_heatmap.py
    │   ├── neon_channel.py
    │   ├── disbalance_zones.py
    │   ├── peak_dump.py
    │   ├── reversal_zones.py
    │   ├── divergences.py
    │   └── orderbook_radar.py
    ├── strategies/{profile_strategy,peak_dump_strategy}.py
    ├── execution/{bingx_gateway,risk,oms,service}.py
    └── delivery/
        ├── web_api.py
        ├── chart_png.py
        ├── telegram.py
        ├── service.py
        └── static/vendor/lightweight-charts*.js
```

---

## 7. Поэтапный план разработки (1 этап = 1 чистая сессия)

| Этап | Состав работ | Критерий приёмки (живая проверка) |
|---|---|---|
| **Этап 0 — Каркас** | `config.py`, `core/{types,json_codec}.py`, `storage/{db,schemas}.py` (`market.db`, `execution.db` с `consumed_plans`, `delivery.db`) | `pyright` = `0 errors`, инициализация 3 БД, тест запрета записи через `ReadOnlyPool`, `pt-gate` зелёный |
| **Этап 1 — Сборщик всего рынка (`pt-collector`)** | `collector/{binance_ws,backfill,service}.py` (шардирование `picows`, 300–450 пар, `5m..1d`, `tradable_on_bingx`, `!ticker@arr`, rate-limited OI/funding) | 10 минут на сервере (при остановленных `edgehunter-*`): нет дыр последовательности, `CPU < 15%` *(**УСТАРЕЛО / ОТМЕНЕНО:** целевой ориентир из раннего плана не подтверждён для 500+ пар на `2 vCPU`)*, `loop_lag_p95 < 20ms`, `0` `.parquet` |
| **Этап 2 — Веб-терминал (`Lightweight Charts v5`) + `PT Liquidity Detector`** | `delivery/{web_api,service}.py` (`mode=ro`), UI с `ISeriesPrimitive` + `indicators/liquidity_detector.py` (4 типа баз, `ПП` 2–3 свечи, Ловушка/Двойная ловушка) | В браузере открывается любая монета/ТФ; рамки и полосы совпадают с `07_pt_liquidity_detector.jpg`, тест `Zero-Repainting` зелёный |
| **Этап 3 — `PT Heatmap` + `Монитор дивергенций`** | `indicators/{liq_heatmap,divergences}.py` + чекбоксы слоёв + таблица дивергенций | Полосы обрываются на свече `SWEPT` как на `06_pt_heatmap.jpg`, дивергенции каузальны |
| **Этап 4 — `PT Neon Channel` + `PT Disbalance Zones`** | `indicators/{neon_channel,disbalance_zones}.py` + двойные полосы канала и Multi-Pane подвал `[-100; +100]` | Визуальная сверка с `04_pt_disbalance_zones.jpg` и `05_pt_neon_channel.jpg`, тест `Zero-Repainting` |
| **Этап 5 — `PT Peak & Dump` + `PT Зоны разворота`** | `indicators/{peak_dump,reversal_zones}.py` + таблицы сканера (`5m/15m/30m/1h` и `1D`) | Визуальная сверка с `01_pt_peak_and_dump.jpg` и `03_pt_reversal_zones.jpg`, обсчёт всего рынка без спайков лага |
| **Этап 6 — `OrderBook / Liquidity Radar` + Telegram-диспетчер** | `collector/orderbook_worker.py` (Слой B), `indicators/orderbook_radar.py`, `delivery/{telegram,chart_png}.py` (`16 msg/min`, `max_workers=1`, `delivery.db`) | 5 веток Telegram получают карточки с PNG без 429, `delivery` делает `0` записей в `market.db` и `execution.db` |
| **Этап 7 — Стратегии + `pt-executor` (BingX VST)** | `strategies/{profile_strategy,peak_dump_strategy}.py` *(**УСТАРЕЛО / ОТМЕНЕНО в части `peak_dump_strategy.py`:** автоторговля `Peak & Dump` исключена)* (шорт-фильтр, потолок стопа 5–10%, cooldown *(**УСТАРЕЛО / ОТМЕНЕНО:** cooldown-таймер снят)*), `execution/{bingx_gateway,risk,oms,service}.py` | Живой smoke-тест на BingX VST (`Post-Only LIMIT` + `PARTIALLY_FILLED`/отмена; `MARKET` + `BOTH` guard + закрытие + рестарт посреди позиции) → старт сбора Winrate/PF/DD *(актуальный чеклист — [`docs/VST_SMOKE_CHECKLIST.md`](VST_SMOKE_CHECKLIST.md))* |
