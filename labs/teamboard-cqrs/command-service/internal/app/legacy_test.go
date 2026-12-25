package app

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/url"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestLegacyImport(t *testing.T) {
	dsn := os.Getenv("TEST_ADMIN_URL")
	if dsn == "" {
		t.Skip("set TEST_ADMIN_URL for isolated legacy databases")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	root, err := Pool(ctx, dsn, "postgres")
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	makeDB := func(prefix string) (*pgxpool.Pool, string) {
		name := prefix + strings.ReplaceAll(uuid.NewString(), "-", "")
		if _, err := root.Exec(ctx, "create database "+pgx.Identifier{name}.Sanitize()); err != nil {
			t.Fatal(err)
		}
		parsed, err := url.Parse(dsn)
		if err != nil {
			t.Fatal(err)
		}
		parsed.Path = "/" + name
		db, err := Pool(ctx, parsed.String(), "postgres")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(db.Close)
		t.Logf("retained test database %s", name)
		return db, parsed.String()
	}
	source, sourceDSN := makeDB("legacy_")
	target, targetDSN := makeDB("import_")
	migration, err := os.ReadFile("../../migrations/001.sql")
	if err != nil {
		t.Fatal(err)
	}
	var lines []string
	for _, line := range strings.Split(string(migration), "\n") {
		if !strings.HasPrefix(line, "CREATE ROLE ") {
			lines = append(lines, line)
		}
	}
	targetURL, _ := url.Parse(targetDSN)
	sql := strings.ReplaceAll(strings.Join(lines, "\n"), "commanddb", strings.TrimPrefix(targetURL.Path, "/"))
	if _, err = target.Exec(ctx, sql); err != nil {
		t.Fatal(err)
	}
	if _, err = source.Exec(ctx, `create table tenants(id uuid primary key,name text,created_at timestamptz default now());
 create table projects(tenant_id uuid,id uuid,name text,open_task_limit int,created_at timestamptz default now());
 create table tasks(tenant_id uuid,id uuid,project_id uuid,title text,status text,priority smallint,version bigint,created_at timestamptz default now(),updated_at timestamptz default now());
 create table command_requests(tenant_id uuid,key text,operation text,request_hash text,response jsonb,created_at timestamptz default now(),completed_at timestamptz default now());
 create table outbox_events(tenant_id uuid,event_id uuid,event_type text,schema_version int,aggregate_type text,aggregate_id uuid,aggregate_version bigint,occurred_at timestamptz,payload jsonb,created_at timestamptz default now(),published_at timestamptz,locked_by text,attempts int default 0);`); err != nil {
		t.Fatal(err)
	}
	project, oldTask, eventTask := uuid.New(), uuid.New(), uuid.New()
	if _, err = source.Exec(ctx, "insert into tenants(id,name) values($1,'Alpha')", alpha); err != nil {
		t.Fatal(err)
	}
	if _, err = source.Exec(ctx, "insert into projects(tenant_id,id,name,open_task_limit) values($1,$2,'legacy',10)", alpha, project); err != nil {
		t.Fatal(err)
	}
	if _, err = source.Exec(ctx, "insert into tasks(tenant_id,id,project_id,title,status,priority,version) values($1,$2,$4,'legacy done','done',5,7),($1,$3,$4,'legacy event','open',2,1)", alpha, oldTask, eventTask, project); err != nil {
		t.Fatal(err)
	}
	request := struct {
		TaskID    uuid.UUID `json:"task_id"`
		ProjectID uuid.UUID `json:"project_id"`
		Title     string    `json:"title"`
	}{eventTask, project, "legacy event"}
	raw, _ := json.Marshal(request)
	sum := sha256.Sum256(raw)
	response, _ := json.Marshal(map[string]any{"task_id": eventTask, "status": "open"})
	key := uuid.NewString()
	if _, err = source.Exec(ctx, "insert into command_requests(tenant_id,key,operation,request_hash,response) values($1,$2,'create_task',$3,$4)", alpha, key, hex.EncodeToString(sum[:]), response); err != nil {
		t.Fatal(err)
	}
	payload, _ := json.Marshal(map[string]any{"project_id": project, "title": "legacy event", "status": "open", "priority": 2})
	eventID := uuid.New()
	if _, err = source.Exec(ctx, "insert into outbox_events(tenant_id,event_id,event_type,schema_version,aggregate_type,aggregate_id,aggregate_version,occurred_at,payload,published_at) values($1,$2,'task.created',1,'task',$3,1,now(),$4,now())", alpha, eventID, eventTask, payload); err != nil {
		t.Fatal(err)
	}
	if err = Admin(ctx, target, "freeze", ""); err != nil {
		t.Fatal(err)
	}
	readJSON := func(db *pgxpool.Pool, sql string, args ...any) any {
		t.Helper()
		var raw []byte
		if err := db.QueryRow(ctx, sql, args...).Scan(&raw); err != nil {
			t.Fatal(err)
		}
		var result any
		if err := json.Unmarshal(raw, &result); err != nil {
			t.Fatal(err)
		}
		return result
	}
	// Снимок всех исходных строк включает и поля, не нужные рабочей модели.
	sourceRows := make(map[string]any)
	for _, table := range []string{"tenants", "projects", "tasks", "command_requests", "outbox_events"} {
		sourceRows[table] = readJSON(source, "select jsonb_agg(to_jsonb(t) order by to_jsonb(t)::text) from "+table+" t")
	}
	if err = ImportLegacy(ctx, target, sourceDSN); err != nil {
		t.Fatal(err)
	}
	for table, want := range sourceRows {
		got := readJSON(target, "select jsonb_agg(row_data order by row_data::text) from legacy_archive where source_table=$1", table)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("archive %s: got=%v want=%v", table, got, want)
		}
		if got := readJSON(source, "select jsonb_agg(to_jsonb(t) order by to_jsonb(t)::text) from "+table+" t"); !reflect.DeepEqual(got, want) {
			t.Fatalf("source changed: %s", table)
		}
	}
	taskRows := "select jsonb_agg(to_jsonb(t) order by id) from (select tenant_id,id,project_id,title,status,priority,version,updated_at from tasks) t"
	if got, want := readJSON(target, taskRows), readJSON(source, taskRows); !reflect.DeepEqual(got, want) {
		t.Fatalf("imported task fields: got=%v want=%v", got, want)
	}
	commandRows := "select jsonb_agg(to_jsonb(t) order by key) from (select tenant_id,key,operation,request_hash,response,completed_at from command_requests) t"
	if got, want := readJSON(target, commandRows), readJSON(source, commandRows); !reflect.DeepEqual(got, want) {
		t.Fatalf("imported command fields: got=%v want=%v", got, want)
	}
	wantEnvelope := readJSON(source, "select to_jsonb(t) from (select tenant_id,event_id,event_type,schema_version,aggregate_type,aggregate_id,aggregate_version,occurred_at,payload from outbox_events where event_id=$1) t", eventID)
	if got := readJSON(target, "select envelope from outbox_events where event_id=$1", eventID); !reflect.DeepEqual(got, wantEnvelope) {
		t.Fatalf("imported envelope: got=%v want=%v", got, wantEnvelope)
	}
	var n int
	if err = target.QueryRow(ctx, "select count(*) from tasks").Scan(&n); err != nil || n != 2 {
		t.Fatal(n, err)
	}
	if err = target.QueryRow(ctx, "select count(*) from outbox_events where event_id=$1 and published_at is null", eventID).Scan(&n); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	if err = source.QueryRow(ctx, "select count(*) from outbox_events where published_at is not null").Scan(&n); err != nil || n != 1 {
		t.Fatal("source changed", n, err)
	}
	if err = target.QueryRow(ctx, "select count(*) from legacy_archive").Scan(&n); err != nil || n != 6 {
		t.Fatal("archive", n, err)
	}
	if err = Admin(ctx, target, "resume", ""); err != nil {
		t.Fatal(err)
	}
	appURL, _ := url.Parse(targetDSN)
	appURL.User = url.UserPassword("command_app", "command_demo")
	runtime, err := Pool(ctx, appURL.String(), "command_app")
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.Close()
	result, err := (Commands{DB: runtime}).Execute(ctx, alpha, key, "create_task", Request{TaskID: eventTask, ProjectID: project, Title: "legacy event"})
	if err != nil || result.TaskID != eventTask || result.Status != "open" || result.Version != 0 {
		t.Fatalf("legacy idempotency: %+v %v", result, err)
	}
	if err = target.QueryRow(ctx, "select count(*) from tasks").Scan(&n); err != nil || n != 2 {
		t.Fatal("repeated effect", n, err)
	}
}
