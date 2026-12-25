-- ПКП-6: порядок версий, повтор с паузой и карантин в outbox (общий
-- ретранслятор kit/outbox). Таблица уже есть с РХД ПР-4, поэтому только
-- ALTER: данные не теряем, старые строки заполняем из тела события.
ALTER TABLE outbox
    ADD COLUMN aggregate_id      text,
    ADD COLUMN aggregate_version bigint,
    ADD COLUMN event_type        text,
    ADD COLUMN next_attempt_at   timestamptz NOT NULL DEFAULT clock_timestamp(),
    ADD COLUMN quarantined_at    timestamptz;
UPDATE outbox SET aggregate_id = body->>'aggregate_id',
                  aggregate_version = (body->>'revision')::bigint,
                  event_type = body->>'type';
ALTER TABLE outbox
    ALTER COLUMN aggregate_id SET NOT NULL,
    ALTER COLUMN aggregate_version SET NOT NULL,
    ALTER COLUMN event_type SET NOT NULL,
    ALTER COLUMN created_at SET DEFAULT clock_timestamp(),
    ADD CONSTRAINT outbox_agg_version_uq UNIQUE (aggregate_id, aggregate_version, event_type);
DROP INDEX outbox_pending;
CREATE INDEX outbox_ready ON outbox (next_attempt_at, seq) WHERE sent_at IS NULL AND quarantined_at IS NULL;
CREATE INDEX outbox_agg_pending ON outbox (aggregate_id, aggregate_version) WHERE sent_at IS NULL;
