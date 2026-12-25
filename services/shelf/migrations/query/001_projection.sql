-- Сервис запросов «Полок»: витрина для карточки, списка и сводки.
-- Собственная база (query-db); строки подключения к command-db здесь нет.
CREATE TABLE projection_meta (
    singleton  boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    generation text NOT NULL
);
INSERT INTO projection_meta VALUES (true, 'v1');

-- Только поля, нужные экрану: ни журнала команд, ни лимитов полки.
CREATE TABLE item_projection (
    generation text NOT NULL,
    tenant_id  uuid NOT NULL,
    item_id    uuid NOT NULL,
    shelf_id   uuid NOT NULL,
    title_id   uuid NOT NULL,
    title_name text NOT NULL,
    status     text NOT NULL,
    priority   smallint,
    version    bigint NOT NULL,
    changed_at timestamptz NOT NULL,
    PRIMARY KEY (generation, tenant_id, item_id)
);
-- список полки с фильтром по статусу и курсором по item_id:
-- первые четыре колонки — точное совпадение, item_id — порядок и отсечение «> after»
CREATE INDEX item_projection_list ON item_projection (generation, tenant_id, shelf_id, status, item_id);
-- список без фильтра статуса
CREATE INDEX item_projection_shelf ON item_projection (generation, tenant_id, shelf_id, item_id);

-- Inbox проектора: id события, хеш тела, версия, которую оно принесло.
CREATE TABLE inbox (
    event_id     uuid PRIMARY KEY,
    payload_hash bytea NOT NULL,
    item_id      uuid NOT NULL,
    version      bigint NOT NULL,
    topic        text NOT NULL,
    partition_id int NOT NULL,
    offset_id    bigint NOT NULL,
    handled_at   timestamptz NOT NULL DEFAULT clock_timestamp()
);

-- RLS: читатель видит только строки своего зрителя; проектор пишет всем.
ALTER TABLE item_projection ENABLE ROW LEVEL SECURITY;
ALTER TABLE item_projection FORCE ROW LEVEL SECURITY;
CREATE POLICY reader_tenant ON item_projection FOR SELECT
    USING (tenant_id = current_setting('plenka.user_id', true)::uuid);
CREATE POLICY projector_all ON item_projection
    USING (current_setting('plenka.projector', true) = 'on')
    WITH CHECK (current_setting('plenka.projector', true) = 'on');
