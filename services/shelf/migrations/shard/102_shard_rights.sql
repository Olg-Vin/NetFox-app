-- Роль данных только читает имя шарда и барьеры. В 101 ей дали SELECT, но
-- права по умолчанию (pgkit.GrantApp) уже выдали и запись: барьер, который
-- можно открыть самому, ничего не защищает. Сервис проверяет это при
-- подключении шарда.
DO $$ BEGIN
  IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'shelf_app') THEN
    EXECUTE format('REVOKE INSERT, UPDATE, DELETE, TRUNCATE ON %I.local_shard_identity, %I.tenant_fences FROM shelf_app', current_schema(), current_schema());
  END IF;
END $$;
