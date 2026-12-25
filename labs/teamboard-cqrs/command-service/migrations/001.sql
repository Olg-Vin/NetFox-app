CREATE ROLE command_app LOGIN PASSWORD 'command_demo' NOSUPERUSER NOBYPASSRLS;
CREATE ROLE command_relay LOGIN PASSWORD 'relay_demo' NOSUPERUSER NOBYPASSRLS;
REVOKE ALL ON DATABASE commanddb FROM PUBLIC;
GRANT CONNECT ON DATABASE commanddb TO command_app,command_relay;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE TABLE control (singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton), paused boolean NOT NULL);
INSERT INTO control VALUES(true,false);
CREATE FUNCTION writes_paused() RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,public AS $$
DECLARE result boolean;
BEGIN
 SELECT paused INTO result FROM public.control WHERE singleton FOR SHARE;
 RETURN result;
END $$;
REVOKE ALL ON FUNCTION writes_paused() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION writes_paused() TO command_app;
CREATE TABLE tenants (id uuid PRIMARY KEY, name text NOT NULL);
CREATE TABLE projects (tenant_id uuid REFERENCES tenants(id), id uuid, name text NOT NULL, open_task_limit int NOT NULL CHECK(open_task_limit>0), PRIMARY KEY(tenant_id,id));
CREATE TABLE tasks (
 tenant_id uuid NOT NULL, id uuid NOT NULL, project_id uuid NOT NULL,
 title text NOT NULL CHECK(length(title) BETWEEN 1 AND 200), status text NOT NULL DEFAULT 'open' CHECK(status IN ('open','done')),
 priority smallint CHECK(priority BETWEEN 1 AND 5), version bigint NOT NULL DEFAULT 1 CHECK(version>0),
 updated_at timestamptz NOT NULL DEFAULT clock_timestamp(), PRIMARY KEY(tenant_id,id),
 FOREIGN KEY(tenant_id,project_id) REFERENCES projects(tenant_id,id)
);
CREATE INDEX open_tasks ON tasks(tenant_id,project_id) WHERE status='open';
CREATE TABLE command_requests (
 tenant_id uuid NOT NULL REFERENCES tenants(id), key text NOT NULL, operation text NOT NULL,
 request_hash text NOT NULL, response jsonb, completed_at timestamptz, PRIMARY KEY(tenant_id,key)
);
CREATE TABLE outbox_events (
 seq bigint GENERATED ALWAYS AS IDENTITY UNIQUE, tenant_id uuid NOT NULL REFERENCES tenants(id), event_id uuid NOT NULL,
 aggregate_id uuid NOT NULL, aggregate_version bigint NOT NULL, envelope jsonb NOT NULL,
 published_at timestamptz, created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(tenant_id,event_id), UNIQUE(tenant_id,aggregate_id,aggregate_version)
);
CREATE INDEX pending_events ON outbox_events(seq) WHERE published_at IS NULL;
CREATE TABLE legacy_archive(source_table text NOT NULL, row_data jsonb NOT NULL);
GRANT SELECT ON control TO command_app;
GRANT SELECT,INSERT,UPDATE ON projects,tasks,command_requests TO command_app;
GRANT SELECT,INSERT ON outbox_events TO command_app;
GRANT USAGE ON SEQUENCE outbox_events_seq_seq TO command_app;
GRANT SELECT ON outbox_events TO command_relay;
GRANT UPDATE(published_at) ON outbox_events TO command_relay;
DO $$ DECLARE t text; BEGIN
 FOREACH t IN ARRAY ARRAY['projects','tasks','command_requests','outbox_events'] LOOP
  EXECUTE format('ALTER TABLE %I ENABLE ROW LEVEL SECURITY',t);
  EXECUTE format('ALTER TABLE %I FORCE ROW LEVEL SECURITY',t);
  EXECUTE format('CREATE POLICY tenant ON %I TO command_app USING (tenant_id=nullif(current_setting(''app.tenant_id'',true),'''')::uuid) WITH CHECK (tenant_id=nullif(current_setting(''app.tenant_id'',true),'''')::uuid)',t);
 END LOOP;
END $$;
CREATE POLICY relay ON outbox_events TO command_relay USING(true) WITH CHECK(true);
INSERT INTO tenants VALUES ('10000000-0000-0000-0000-000000000001','Alpha'),('20000000-0000-0000-0000-000000000002','Beta');
INSERT INTO projects VALUES
 ('10000000-0000-0000-0000-000000000001','11000000-0000-0000-0000-000000000001','Alpha',1000),
 ('20000000-0000-0000-0000-000000000002','22000000-0000-0000-0000-000000000002','Beta',1000);
