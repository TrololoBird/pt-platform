# Git review от 29 декабря 2026

Снимок публичного репозитория принят по [main 66db0b9](https://github.com/TrololoBird/pt-platform/tree/66db0b9cbaa83db19b87f88c12c0a353b6241d95). История от `940a06d` до `66db0b9` содержит 130 достижимых коммитов. Состояние VPS по этому снимку не определяется.

## Ветки и PR

До создания документационной ветки GitHub публиковал два heads: `main` = `66db0b9cbaa83db19b87f88c12c0a353b6241d95`, `feat/zone-tiering-profile-diag-ui` = `d881e392eb7d6749a531dd12b0ceaed86b1f4372`. GitHub PR refs подтвердили тот же head #23. Для merged ниже учитывается результат в main, включая squash. Состояние PR не устанавливает финансовую или методическую приёмку.

| PR | Итог относительно main | Изменения и связь с методологией |
|---|---|---|
| [#1](https://github.com/TrololoBird/pt-platform/pull/1) | merged | CI и воспроизводимость |
| [#9](https://github.com/TrololoBird/pt-platform/pull/9) | merged | dev lock |
| [#10](https://github.com/TrololoBird/pt-platform/pull/10) | merged | NumPy lock |
| [#11](https://github.com/TrololoBird/pt-platform/pull/11) | merged | picows lock |
| [#12](https://github.com/TrololoBird/pt-platform/pull/12) | merged | FastAPI lock |
| [#13](https://github.com/TrololoBird/pt-platform/pull/13) | obsolete | Комплекс pre-VST, включая accumulation/traps/PP. Head 43c8197 — предок main через #14. PR закрыт без merge, изменения вошли другим путём. |
| [#14](https://github.com/TrololoBird/pt-platform/pull/14) | merged | Pre-VST, допуски OMS, разметка и сохранение зон, перерисовка и доставка |
| [#15](https://github.com/TrololoBird/pt-platform/pull/15) | merged | Инструменты read-only проверки терминала |
| [#16](https://github.com/TrololoBird/pt-platform/pull/16) | merged | Гейты, типизация, профиль и IN_FLIGHT |
| [#17](https://github.com/TrololoBird/pt-platform/pull/17) | merged | Три сетапа, POC/ПП/RANGE, MTF, риск и спот; названия в PR не доказывают каноничность |
| [#18](https://github.com/TrololoBird/pt-platform/pull/18) | merged | Хранение зон, кэш, TP1/tracker, допуски OMS и Setup 2 |
| [#19](https://github.com/TrololoBird/pt-platform/pull/19) | merged | Один вход, каузальность профиля/зон, спот и терминал |
| [#20](https://github.com/TrololoBird/pt-platform/pull/20) | merged | Mark timestamps, verified SL risk, каузальный трекер и спот |
| [#21](https://github.com/TrololoBird/pt-platform/pull/21) | merged | Перенос семи регрессионных сценариев с сохранением #20 |
| [#22](https://github.com/TrololoBird/pt-platform/pull/22) | merged | История зон, подтверждённая защита и исходная геометрия плана |
| [#23](https://github.com/TrololoBird/pt-platform/pull/23) | open / unresolved | Удержание зон, порог 1h, диагностические поля FRVP, отображение и фильтры терминала |

Кандидат #23 содержит три коммита: `154ae9e` (удержание зон и порог 1h), `f359750` (классы уровней/планов, FRVP и UI), `d881e39` (обработка периодического обновления). Из 22 файлов пересечение с этапом 1 — `AGENTS.md` и `docs/PROFILE_2026.md`. Локальный трёхсторонний просмотр `git merge-tree` от общей базы показывает два текстовых конфликта в профиле, изменения AGENTS совмещаются автоматически. Удержание и синхронизация истории, 0,25 ATR вместо 0,15, `WORKABLE`/`ALERT_YELLOW`/`MAP_ONLY`, 5 ATR, середина Neon 35–65%, критерий выходных UTC и параметры бимодальности/сглаживания относятся к инженерной реализации. При будущей стыковке отдельно проверить закрытые бары, видимость ACTIVE, исходную геометрию, отсутствие влияния диагностик на планы, соответствие границ профиля и 1h порог на размеченных примерах. Формулировки про каноническую паузу доджи и числовое определение реакции из #23 требуют обновления по [новой спецификации](../PRIZRAK_YOUTUBE_SPEC.md). [Дифф PR #23](https://github.com/TrololoBird/pt-platform/pull/23/files)

## Issues

| Issue | Состояние GitHub | Тема |
|---|---|---|
| [#2](https://github.com/TrololoBird/pt-platform/issues/2) | open | [P0] Entry gate admits entries without both private WS streams |
| [#3](https://github.com/TrololoBird/pt-platform/issues/3) | open | [P0] Incomplete owned stop can skip protection emergency path |
| [#4](https://github.com/TrololoBird/pt-platform/issues/4) | open | [P1] Admission snapshot may become stale across asynchronous SQL reads |
| [#5](https://github.com/TrololoBird/pt-platform/issues/5) | open | [P1] HTTP Date is not a market mark-price timestamp |
| [#6](https://github.com/TrololoBird/pt-platform/issues/6) | closed | [P2] Zone direction is not localized on desktop/mobile |
| [#7](https://github.com/TrololoBird/pt-platform/issues/7) | closed | [P1] Neon exact prefix-invariance fails on hosted runner |
| [#8](https://github.com/TrololoBird/pt-platform/issues/8) | open | [P1] Pillow 13.0.0: CVE-2026-137940 without patched release |

Даже если в main есть связанный защитный код, для #2–5 требуется самостоятельная проверка воспроизведения на поддерживаемом контуре. Для #8 учитывается текущее состояние issue. Стадия 1 не выносит решения по закрытию issues.

## Changelog main

Диапазоны включают обе границы и следуют порядку `git log --reverse`. Соседние диапазоны покрывают все 130 записей истории, включая merge-коммиты. Точечные сведения о непоглощённом head приведены выше.

| Записи | SHA | Сводка |
|---|---|---|
| 1 | `940a06d` | Исходный срез до исправлений аудита. |
| 2–6 | `e4c1b7b…96dad95` | WAL, WS, сбор OI и Layer B, защита OMS, унифицированный индикаторный/стратегический вход в расчёт, доставка и кэш. |
| 7–12 | `78fb5cc…9759b89` | V2 Stages 1–6: снимки рынка, каузальность индикаторов, first touch и breakout, приоритеты Telegram, OMS/FIFO и миграции. |
| 13–22 | `b01bc7e…114ed0c` | Две серии волн: DecisionTrace, Binance Spot 1D, UI, OMS, публикация и HTF, идентичность зоны, препятствия, FIFO. |
| 23–28 | `c588c9a…e2ad738` | Мобильный/спотовый UI, незавершённые закрытия, изоляция времени, каузальные OI и уровни, управление очередью и защитой. |
| 29–49 | `b753f29…bbdc51f` | Profile на закрытых барах, референсы HTF, структурные цели/стопы и тики, RANGE/пивоты/ловушки, UI-контекст, PENDING/исходы, индикаторные слои и защита OMS. |
| 50–64 | `9c52fdb…8df78bc` | Системный аудит, границы транспорта, проверки исполнения/бэкфилла, изменения геометрии и статистики, Neon, инструкции и отключение раннего ПП по умолчанию. |
| 65–72 | `b6090e8…139109f` | Зафиксированный CI, отчётность по зависимостям, детерминизм Neon, merge #1 и обновление NumPy. |
| 73–109 | `c7c7068…e6ee49f` | Pre-VST, OMS и допуски, пороги accumulation/ПП/ловушек, сдвиг окна и история зон, HTF/OI/Spot, отображение модели сигналов и техническая стабилизация (#13/#14). |
| 110–119 | `c1d74a5…e2b7dea` | Обновления зависимостей и их merge-коммиты (#9–12). |
| 120–123 | `3c08288…8d7c29a` | Единый tooling и браузерная проверка read-only (#15). |
| 124–130 | `c588be6…66db0b9` | #16–22: strict/IN_FLIGHT, формализация сетапов, жизнь зон и каузальность FRVP/трекера, защитный риск и представление исходного плана. |

Изменения в разметке, окнах FRVP, выборе целей, реакции, ловушках и сопровождении влияют на интерпретацию правил. Их текущие границы и технические расхождения приведены в [реестре реализации](PRIZRAK_IMPLEMENTATION_REGISTER_2026-12-29.md#приёмка-следующего-этапа).
