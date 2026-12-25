-- РХД-07: только на шардах. Кто я (shard_id) и барьеры зрителей (fencing):
-- запись зрителю на этом шарде разрешена, только если барьер открыт и эпоха
-- совпадает с эпохой маршрута в снимке топологии.
CREATE TABLE local_shard_identity (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    shard_id  text NOT NULL
);
CREATE TABLE tenant_fences (
    tenant_id  uuid PRIMARY KEY,
    epoch      bigint NOT NULL CHECK (epoch > 0),
    writable   boolean NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
-- роль данных на стенде: только чтение этих таблиц (в тестах права выдаёт
-- pgkit.GrantApp с запретом записи)
DO $$ BEGIN
  IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'shelf_app') THEN
    EXECUTE format('GRANT SELECT ON %I.local_shard_identity, %I.tenant_fences TO shelf_app', current_schema(), current_schema());
  END IF;
END $$;
