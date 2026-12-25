# Надёжная доставка в Плёнке (ПКП-6)

Обязательная часть на учебном OrderFlow — `labs/orderflow`, протокол опытов `labs/orderflow/docs/experiments/07-delivery.md`.
Здесь — перенос в Плёнку и вариант B. Сырые выводы: `docs/evidence/pkp06/`.

## Где что

| Требование | Плёнка |
|---|---|
| inbox команд с хешем тела | `kit/inbox` (`Register`, `ErrMessageIDReused`), таблица `billing.command_inbox` (миграция 005) |
| эффект и событие одной транзакцией | `billing/internal/adapter/pgsql/gift.go` → `GrantGift` (SERIALIZABLE: inbox, заказ-подарок, право, событие или отказ) |
| смещение после коммита | `kit/bus.Consumer` (`Raw`, `AfterHandled`), `billing/cmd/command-worker` (`CRASH_AFTER_DB_COMMIT=1` → код 17) |
| аренда SKIP LOCKED, пауза с разбросом, карантин | `kit/outbox` (`claim`, `markFailed`, `quarantine`), `kit/bus.Fatal` |
| порядок версий агрегата | запрет старшей версии при неотправленной младшей в `claim`; миграции 004 catalog и billing |
| метрики | `Relay.Stats`: pending, oldest_age, max_attempts, quarantined; `outbox-relay -stats` |
| регламент | `docs/runbooks/outbox-quarantine.md` |
| синхронная команда + outbox (вариант B, п. 1) | `POST /api/billing/checkout`, тесты `services/billing/outbox_test.go` (РХД ПР-4) |
| замер задержки опроса (п. 2) | `billing/cmd/outbox-latency`, `scripts/outbox-latency-series.sh` → `pkp06/10-latency.txt`; простой — `scripts/outbox-idle.sh` → `10-idle.txt` |
| проект Debezium (п. 3) | `deploy/debezium/billing-outbox-connector.json`, ADR-002 |
| сбой между публикацией и отметкой + downstream-inbox (п. 4) | `pkp06/12-plenka-exp-b.txt`: два сообщения с одним id, одна строка inbox playback |
| ADR-002 (п. 5) | `docs/adr/ADR-002-outbox-polling-vs-cdc.md` |

## Требования к проекту

| Операция, меняющая состояние и оповещающая через Kafka | Граница атомарности |
|---|---|
| оформление заказа, выдача доступа, переходы саги, возврат (billing) | outbox в той же транзакции |
| подарок фильма (billing, команда из Kafka) | inbox + эффект + outbox в одной транзакции |
| изменения тайтла (catalog) | outbox в той же транзакции |
| сессии и профиль (identity) | в Kafka не оповещает — outbox не нужен |

| Потребитель at-least-once | Защита от повтора |
|---|---|
| billing ← catalog.titles.v1 | реплика с условием «ревизия новее» (событие — снимок) |
| billing ← billing.commands.v1 | `command_inbox` (id + хеш) и правило «фильм уже у зрителя» |
| playback ← catalog.titles.v1, billing.orders.v1 | inbox событий + ревизия в проекции |
