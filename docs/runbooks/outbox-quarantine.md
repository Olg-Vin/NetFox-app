# Регламент: outbox — застрявшие и отравленные сообщения (ПКП-6)

Ответственный: дежурный разработчик сервиса-владельца outbox (billing или catalog).

## Метрики и тревоги

Ретранслятор пишет в журнал строку `outbox stats` (`kit/outbox.Relay.Stats`): встроенный в billing — раз в минуту,
отдельный `cmd/outbox-relay` — раз в `OUTBOX_STATS_EVERY` (по умолчанию тоже минута). Те же числа печатает
`outbox-relay -stats`:

| Метрика | Что значит | Порог тревоги |
|---|---|---|
| `oldest_age_ms` | возраст самой старой неотправленной записи | > 60 000 — уровень ERROR в журнале, тревога |
| `pending` | ждут отправки | растёт 5 минут подряд — брокер или ретранслятор не справляется |
| `max_attempts` | больше всего попыток у одной записи | > 6 — брокер отвечает ошибкой дольше минуты |
| `quarantined` | записи в карантине | > 0 — тревога сразу |

Отдельный `outbox-relay` пишет ещё строку `outbox published` на каждую запись, которую подтвердил брокер:
`event_id`, топик, партиция, смещение, номер попытки и экземпляр (`OUTBOX_LOG_PUBLISHED=0` — выключить). По ней
видно, кто и когда отправил событие, в том числе повторно.

Возраст старейшей записи — главный сигнал: карантин версии N держит версии N+1… того же агрегата, и их
возраст растёт, даже если брокер здоров.

## Что считается ошибкой

- **Временная** (обрыв связи, тайм-аут, `NOT_ENOUGH_REPLICAS`, смена лидера): запись остаётся в очереди,
  `next_attempt_at` = сейчас + пауза 1, 2, 4 … 30 с с разбросом 50–100 %, `attempts` растёт, аренда снимается.
- **Фатальная** (`MESSAGE_TOO_LARGE`, `INVALID_RECORD`, неверный топик, нет прав): запись помечается
  `quarantined_at`, повторов нет. Классификация — `kit/bus.Fatal`.
- Бизнес-отказ (подарок нельзя выдать) — не ошибка доставки: это обычное событие `gift.rejected` в
  `billing.gift-results.v1`.
- Команда без `command_id` или не JSON (poison record) и тот же `command_id` с другим телом — в
  `billing.commands.v1.dlq` с причиной в заголовке `reason`. Это DLQ потребителя, а не outbox.

## Разбор карантина

```sql
-- под владельцем схемы; RLS outbox пускает только ретранслятор
BEGIN; SELECT set_config('plenka.relay','on',true);
SELECT seq, event_id, aggregate_id, aggregate_version, event_type, attempts, last_error, quarantined_at
FROM outbox WHERE quarantined_at IS NOT NULL AND sent_at IS NULL ORDER BY seq;
-- кого держит карантин: более поздние версии тех же агрегатов
SELECT q.aggregate_id, count(*) AS held FROM outbox q JOIN outbox later
  ON later.aggregate_id = q.aggregate_id AND later.aggregate_version > q.aggregate_version AND later.sent_at IS NULL
WHERE q.quarantined_at IS NOT NULL GROUP BY 1;
COMMIT;
```

Решение (одно на запись) выполняет `outbox-relay -resolve` под ролью владельца схемы. Это один SQL-запрос
`kit/outbox.ResolveSQL`: изменение строки outbox и запись в журнал `outbox_repairs` идут вместе или не идут
вовсе. В журнал попадают тикет, причина карантина (`last_error` на момент решения), старое тело целиком (jsonb,
без обрезки) и новое тело для fix. Журнал — отдельная таблица: ретранслятор после успешной отправки обнуляет
`last_error` в outbox (`markPublished`), а `outbox_repairs` он не трогает. Это проверяет тест
`kit/outbox TestFixKeepsOldBodyAfterPublish`.

1. **replay** — причина устранена (подняли `max.message.bytes`, создали топик, выдали права):
   `outbox-relay -resolve replay -event <event_id> -ticket <тикет>`.
   Запись возвращается в очередь как есть (`quarantined_at = NULL`, `attempts = 0`). Ретранслятор отправит её и
   затем следующие версии агрегата по порядку.
2. **fix** — тело события ошибочно (баг сериализации):
   `outbox-relay -resolve fix -event <event_id> -ticket <тикет> -body fixed.json`.
   Брокер сообщение не принял, получатели его не видели, поэтому `event_id` и версия агрегата те же, меняется
   только тело. Новую строку той же версии не пустит `UNIQUE (aggregate_id, aggregate_version, event_type)`.
   Исправленный конверт готовит исправленная версия сервиса (тот же код сериализации), а не человек руками;
   конверт с другим `id` запрос не примет.
3. **skip** — событие сознательно не отправляется:
   `outbox-relay -resolve skip -event <event_id> -ticket <тикет>`.
   Ставится `sent_at`, в `last_error` — `skip: <тикет>`, и это значение уже никто не сотрёт: ретранслятор
   отправленные записи не трогает. Перед skip проверить влияние на порядок: у получателя образуется дыра в версиях
   агрегата. Для `billing.orders.v1` это допустимо — событие несёт снимок заказа целиком, следующая версия
   восстановит состояние. Для потребителей, которые требуют версию «ровно +1», skip запрещён без их обновления.

История решений по событию:

```sql
SELECT action, ticket, reason, decided_at, length(old_body::text) AS old_len, new_body IS NOT NULL AS fixed
FROM outbox_repairs WHERE event_id = '…' ORDER BY id;
```

Удалять строки outbox нельзя: по ним разбирают инцидент.
