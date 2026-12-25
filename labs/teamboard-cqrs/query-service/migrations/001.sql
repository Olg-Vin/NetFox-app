CREATE ROLE query_reader LOGIN PASSWORD 'reader_demo' NOSUPERUSER NOBYPASSRLS;
CREATE ROLE query_projector LOGIN PASSWORD 'projector_demo' NOSUPERUSER NOBYPASSRLS;
REVOKE ALL ON DATABASE querydb FROM PUBLIC;
GRANT CONNECT ON DATABASE querydb TO query_reader,query_projector;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE TABLE active_projection(singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton), generation text NOT NULL CHECK(generation IN ('v1','v2')));
INSERT INTO active_projection VALUES(true,'v1');
CREATE TABLE generations(generation text PRIMARY KEY CHECK(generation IN ('v1','v2')), snapshot_id text NOT NULL, boundary bigint NOT NULL CHECK(boundary>=0));
INSERT INTO generations VALUES('v1','initial',0);
CREATE TABLE progress(generation text REFERENCES generations(generation), partition int NOT NULL CHECK(partition=0), next_offset bigint NOT NULL CHECK(next_offset>=0), PRIMARY KEY(generation,partition));
INSERT INTO progress VALUES('v1',0,0);
CREATE TABLE task_projection(
 generation text NOT NULL REFERENCES generations(generation), tenant_id uuid NOT NULL, task_id uuid NOT NULL,
 project_id uuid NOT NULL, title text NOT NULL, status text NOT NULL CHECK(status IN ('open','done')),
 priority smallint CHECK(priority BETWEEN 1 AND 5), version bigint NOT NULL CHECK(version>0), baseline bigint NOT NULL DEFAULT 0,
 PRIMARY KEY(generation,tenant_id,task_id)
);
CREATE INDEX task_list ON task_projection(generation,tenant_id,project_id,status,task_id);
CREATE TABLE inbox(
 generation text NOT NULL REFERENCES generations(generation), tenant_id uuid NOT NULL, event_id uuid NOT NULL,
 task_id uuid NOT NULL, version bigint NOT NULL, digest text NOT NULL,
 PRIMARY KEY(generation,tenant_id,event_id), UNIQUE(generation,tenant_id,task_id,version)
);
CREATE TABLE failures(generation text NOT NULL, partition int NOT NULL, offset_no bigint NOT NULL, reason text NOT NULL, raw bytea NOT NULL, PRIMARY KEY(generation,partition,offset_no));
GRANT SELECT ON active_projection,task_projection TO query_reader;
GRANT SELECT ON generations TO query_projector;
GRANT SELECT,INSERT,UPDATE ON task_projection,inbox,progress,failures TO query_projector;
ALTER TABLE task_projection ENABLE ROW LEVEL SECURITY;
ALTER TABLE task_projection FORCE ROW LEVEL SECURITY;
CREATE POLICY reader ON task_projection TO query_reader USING(tenant_id=nullif(current_setting('app.tenant_id',true),'')::uuid);
CREATE POLICY projector ON task_projection TO query_projector USING(true) WITH CHECK(true);
