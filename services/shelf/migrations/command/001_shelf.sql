-- Сервис команд «Полок»: первичные данные. Собственная база (command-db),
-- сервис запросов сюда не ходит. Арендатор — зритель (plenka.user_id),
-- как в playback (РХД ПР-2).
CREATE TABLE shelves (
    tenant_id   uuid NOT NULL,
    id          uuid NOT NULL,
    name        text NOT NULL CHECK (char_length(name) BETWEEN 1 AND 80),
    max_planned int  NOT NULL CHECK (max_planned BETWEEN 1 AND 100),
    created_at  timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, id)
);

CREATE TABLE items (
    id         uuid PRIMARY KEY,
    tenant_id  uuid NOT NULL,
    shelf_id   uuid NOT NULL,
    title_id   uuid NOT NULL,
    title_name text NOT NULL,
    priority   smallint CHECK (priority BETWEEN 1 AND 5),
    status     text NOT NULL CHECK (status IN ('planned', 'watched')),
    version    bigint NOT NULL CHECK (version > 0),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    -- составной внешний ключ: пункт может лежать только на полке своего зрителя
    CONSTRAINT items_shelf_fk FOREIGN KEY (tenant_id, shelf_id) REFERENCES shelves (tenant_id, id),
    CONSTRAINT items_title_once UNIQUE (tenant_id, shelf_id, title_id)
);
CREATE INDEX items_planned ON items (tenant_id, shelf_id) WHERE status = 'planned';

-- Журнал команд (идемпотентность): тип операции, хеш параметров и ответ.
CREATE TABLE command_requests (
    tenant_id    uuid NOT NULL,
    key          text NOT NULL,
    operation    text NOT NULL,
    request_hash bytea NOT NULL,
    status_code  int NOT NULL,
    response     jsonb NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, key)
);

-- Изоляция зрителей: роль данных видит только строки текущего зрителя.
ALTER TABLE shelves ENABLE ROW LEVEL SECURITY;
ALTER TABLE shelves FORCE ROW LEVEL SECURITY;
ALTER TABLE items ENABLE ROW LEVEL SECURITY;
ALTER TABLE items FORCE ROW LEVEL SECURITY;
ALTER TABLE command_requests ENABLE ROW LEVEL SECURITY;
ALTER TABLE command_requests FORCE ROW LEVEL SECURITY;
CREATE POLICY shelves_tenant ON shelves USING (tenant_id = current_setting('plenka.user_id', true)::uuid)
    WITH CHECK (tenant_id = current_setting('plenka.user_id', true)::uuid);
CREATE POLICY items_tenant ON items USING (tenant_id = current_setting('plenka.user_id', true)::uuid)
    WITH CHECK (tenant_id = current_setting('plenka.user_id', true)::uuid);
CREATE POLICY requests_tenant ON command_requests USING (tenant_id = current_setting('plenka.user_id', true)::uuid)
    WITH CHECK (tenant_id = current_setting('plenka.user_id', true)::uuid);

-- Outbox (kit/outbox): пишет роль данных, читает и отмечает только ретранслятор.
CREATE TABLE outbox (
    seq               bigserial PRIMARY KEY,
    event_id          uuid NOT NULL UNIQUE,
    topic             text NOT NULL,
    msg_key           text NOT NULL,
    body              jsonb NOT NULL,
    aggregate_id      text NOT NULL,
    aggregate_version bigint NOT NULL,
    event_type        text NOT NULL,
    created_at        timestamptz NOT NULL DEFAULT clock_timestamp(),
    next_attempt_at   timestamptz NOT NULL DEFAULT clock_timestamp(),
    lease_owner       text,
    lease_until       timestamptz,
    attempts          int NOT NULL DEFAULT 0,
    last_error        text,
    quarantined_at    timestamptz,
    sent_at           timestamptz,
    UNIQUE (aggregate_id, aggregate_version, event_type)
);
CREATE INDEX outbox_ready ON outbox (next_attempt_at, seq) WHERE sent_at IS NULL AND quarantined_at IS NULL;
CREATE INDEX outbox_agg_pending ON outbox (aggregate_id, aggregate_version) WHERE sent_at IS NULL;
CREATE FUNCTION outbox_notify() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN PERFORM pg_notify('outbox', current_schema()); RETURN NULL; END $$;
CREATE TRIGGER outbox_notify AFTER INSERT ON outbox FOR EACH STATEMENT EXECUTE FUNCTION outbox_notify();
ALTER TABLE outbox ENABLE ROW LEVEL SECURITY;
ALTER TABLE outbox FORCE ROW LEVEL SECURITY;
CREATE POLICY outbox_append ON outbox FOR INSERT WITH CHECK (true);
CREATE POLICY outbox_relay ON outbox USING (current_setting('plenka.relay', true) = 'on')
    WITH CHECK (current_setting('plenka.relay', true) = 'on');
