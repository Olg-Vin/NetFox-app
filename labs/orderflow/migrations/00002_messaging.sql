-- +goose Up
CREATE TABLE IF NOT EXISTS orders (
    id          text PRIMARY KEY,
    status      text NOT NULL,
    version     bigint NOT NULL,
    total_cents bigint NOT NULL CHECK (total_cents > 0),
    lines       jsonb NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE command_inbox (
    consumer_name text NOT NULL,
    message_id    text NOT NULL,
    payload_hash  bytea NOT NULL,
    topic         text NOT NULL,
    partition_id  integer NOT NULL,
    offset_id     bigint NOT NULL,
    processed_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer_name, message_id)
);

CREATE TABLE outbox_messages (
    id                text PRIMARY KEY,
    aggregate_id      text NOT NULL,
    aggregate_version bigint NOT NULL,
    topic             text NOT NULL,
    message_key       text NOT NULL,
    event_type        text NOT NULL,
    event_version     integer NOT NULL,
    payload           jsonb NOT NULL,
    headers           jsonb NOT NULL DEFAULT '{}'::jsonb,
    created_at        timestamptz NOT NULL DEFAULT now(),
    published_at      timestamptz,
    attempts          integer NOT NULL DEFAULT 0,
    next_attempt_at   timestamptz NOT NULL DEFAULT now(),
    locked_by         text,
    locked_until      timestamptz,
    last_error        text,
    UNIQUE (aggregate_id, aggregate_version, event_type)
);

CREATE INDEX outbox_ready_idx
    ON outbox_messages (next_attempt_at, created_at)
    WHERE published_at IS NULL;

-- +goose Down
DROP TABLE IF EXISTS outbox_messages;
DROP TABLE IF EXISTS command_inbox;
DROP TABLE IF EXISTS orders;
