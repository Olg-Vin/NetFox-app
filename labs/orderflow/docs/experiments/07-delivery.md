# Надёжная доставка: эксперименты A и B (ПКП-6, OrderFlow)

Стенд: PostgreSQL 16 (`orlova-orderflow-postgres`, порт 25433), Kafka 3.8 (`orlova-test-kafka-1`, `localhost:29092`),
Go 1.26, 14.12.2026. Это те же образы, что у стенда «Плёнки» в РХД ПР-4/5 (`apache/kafka:3.8.0`, `postgres:16-alpine`),
а не брокер 4.3.1 из ПКП-5 и не postgres 18.3 из методички: всё, что нужно работе (группы потребителей, ручная
фиксация смещений, `FOR UPDATE SKIP LOCKED`, частичные индексы), в этих версиях есть. Топики создаются заново на
общем брокере стенда. Миграция `migrations/00002_messaging.sql` применена goose (версия 2). Бинарники собраны в `bin/`
(`go build -o bin/ ./cmd/...`). Сырые выводы: `docs/evidence/pkp06/01…07*.txt` и журналы процессов там же.

## Сквозной поток

`kafka-producer` → `order.commands.v1` → `order-command-worker` (inbox + заказ + outbox одной транзакцией) →
`outbox-relay` → `order.events.v1`.

| Команда | Итог |
|---|---|
| `go run ./cmd/kafka-producer -order ord-6001 -id cmd-6001` | partition 0, offset 0 |
| `orders` | `ord-6001 PENDING 1 3000` — 1 строка |
| `outbox_messages` | `6dcab38d-d47d-4722-9bed-37fdcaebccf6 order.created attempts=0 published=t` — 1 строка |
| `command_inbox` | `order-command-v1 cmd-6001 order.commands.v1 0 0` — 1 строка |

## Эксперимент A: падение после коммита в базу

1. `CRASH_AFTER_DB_COMMIT=1 ./order-command-worker`, затем `kafka-producer -order ord-6002 -id cmd-6002`
   (partition 1, offset 0).
2. Воркер: `command handled partition=1 offset=0 duplicate=false`, затем `CRASH_AFTER_DB_COMMIT: exit before offset commit`,
   **код выхода 17**.
3. База: `orders=1 inbox=1 outbox=1` для `ord-6002`/`cmd-6002`; событие `order.created` —
   `event_id faadd625-fc89-4a4e-84bc-bee617656bc8`, опубликовано ретранслятором (partition 1, offset 0 в `order.events.v1`).
4. Группа `order-command-v1`: партиция 1 — `CURRENT-OFFSET -`, `LOG-END-OFFSET 1` (смещение не зафиксировано).
5. Перезапуск без переменной: `command handled partition=1 offset=0 duplicate=true`, `offset committed partition=1 offset=0`.
6. База: снова `orders=1 inbox=1 outbox=1`; в `command_inbox` у `cmd-6002` позиция первой доставки (1/0).
   Группа: партиция 1 — `CURRENT-OFFSET 1`, `LAG 0`.

Цепочка: коммит в базу → падение → смещение не зафиксировано → повторная доставка → inbox отвечает «повтор» →
смещение фиксируется. Бизнес-эффект один.

## Контракт команды

| Что отправили | Что произошло |
|---|---|
| `cmd-6002` с `qty=5` (тот же id, другое тело) | `message id reused with different payload` → `order.commands.v1.dlq`, заказ не изменился (`ord-6002 3000`) |
| `{order: broken` (не JSON) | poison record → `order.commands.v1.dlq` с причиной `decode envelope …` |
| `cmd-6003` с `qty=0` | доменный отказ: `order.create_rejected` в `order.results.v1`, ключ `cmd-6003`, `reason=invalid_order`; заказа нет |

## Эксперимент B: падение ретранслятора после публикации

1. `CRASH_AFTER_PUBLISH=1 ./outbox-relay` (аренда 10 с), команда `ord-6004`/`cmd-6004`.
2. Ретранслятор: `published event_id=9f6ab71c-a18e-4451-9115-8355af0e6c5b partition=2 offset=0`, затем
   `CRASH_AFTER_PUBLISH … MarkPublished not called`, **код выхода 18**.
3. База: `published=f`, `locked_by=relay-eebe4c3e`, аренда действует.
4. Новый ретранслятор ждёт конца аренды (00:24:22 → 00:24:32) и публикует ту же запись: `partition=2 offset=1`,
   `published=t`.
5. Консольный потребитель `order.events.v1`, партиция 2: два сообщения с одним `event_id`
   `9f6ab71c-a18e-4451-9115-8355af0e6c5b` — смещения 0 и 1.

Публикации 00:25:38 и 00:25:48 в `relay2.log.txt` (order.results.v1 и order.events.v1) — строки интеграционного
теста `go test`, который запускался при работающем ретрансляторе на той же базе; к опытам они не относятся. Позже
тесты переведены на отдельную базу `orderflow_t`.

Это at-least-once. Дубль отсекает inbox потребителя по `event_id`: в Плёнке это проверено на
playback (`docs/evidence/pkp06/12-plenka-exp-b.txt`).

## Тесты

`go vet ./...` — без замечаний. `TEST_DATABASE_URL=… go test -race -count=1 ./...` на пустой базе `orderflow_t` —
`internal/order` и `internal/platform/outbox` ok: повтор, смена тела, отказ по состоянию, порядок версий в Claim,
пауза, потеря аренды, два ретранслятора параллельно (20 агрегатов × 3 версии, у каждого порядок 1, 2, 3). Схему
тесты готовят сами (`internal/testdb`).
