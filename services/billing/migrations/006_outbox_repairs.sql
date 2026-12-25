-- ПКП-6, регламент карантина outbox: журнал решений дежурного (replay, fix,
-- skip). Отдельная таблица, потому что ретранслятор после отправки обнуляет
-- last_error в outbox — причина карантина, тикет и старое тело события
-- хранятся здесь целиком. Пишет kit/outbox.Relay.Resolve (outbox-relay
-- -resolve), роль данных к журналу доступа не имеет (migrations.Deny).
CREATE TABLE outbox_repairs (
    id          bigserial PRIMARY KEY,
    event_id    uuid NOT NULL,
    action      text NOT NULL CHECK (action IN ('replay', 'fix', 'skip')),
    ticket      text NOT NULL CHECK (ticket <> ''),
    reason      text,
    old_body    jsonb NOT NULL,
    new_body    jsonb,
    decided_at  timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK ((action = 'fix') = (new_body IS NOT NULL))
);
CREATE INDEX outbox_repairs_event ON outbox_repairs (event_id);
