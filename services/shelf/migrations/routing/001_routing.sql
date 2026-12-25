-- РХД-07: каталог топологии (управляющий слой) в прежней базе команд.
-- Только логические имена шардов: строки подключения и пароли — в
-- конфигурации сервиса, а не в общей таблице.
CREATE TABLE topology_meta (
    singleton  boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    version    bigint NOT NULL CHECK (version > 0),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
INSERT INTO topology_meta(singleton, version) VALUES (true, 1) ON CONFLICT (singleton) DO NOTHING;

CREATE TABLE physical_shards (
    shard_id        text PRIMARY KEY,
    enabled         boolean NOT NULL DEFAULT true,
    capacity_weight integer NOT NULL DEFAULT 1 CHECK (capacity_weight > 0)
);

CREATE TABLE bucket_placements (
    bucket_id integer PRIMARY KEY CHECK (bucket_id BETWEEN 0 AND 127),
    shard_id  text NOT NULL REFERENCES physical_shards (shard_id)
);

CREATE TABLE tenant_placements (
    tenant_id          uuid PRIMARY KEY,
    bucket_id          integer NOT NULL REFERENCES bucket_placements (bucket_id),
    dedicated_shard_id text REFERENCES physical_shards (shard_id),
    epoch              bigint NOT NULL DEFAULT 1 CHECK (epoch > 0),
    state              text NOT NULL DEFAULT 'active' CHECK (state IN ('active', 'moving', 'blocked')),
    CHECK (bucket_id BETWEEN 0 AND 127)
);

INSERT INTO physical_shards(shard_id) VALUES ('shard-a'), ('shard-b') ON CONFLICT DO NOTHING;
INSERT INTO bucket_placements(bucket_id, shard_id)
SELECT bucket, CASE WHEN bucket < 64 THEN 'shard-a' ELSE 'shard-b' END
FROM generate_series(0, 127) AS bucket
ON CONFLICT (bucket_id) DO NOTHING;
