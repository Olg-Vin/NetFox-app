package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
)

const alpha = "10000000-0000-0000-0000-000000000001"
const project = "11000000-0000-0000-0000-000000000001"
const cmdDSN = "postgres://postgres:command_admin_demo@localhost:55471/commanddb?sslmode=disable"
const readDSN = "postgres://postgres:query_admin_demo@localhost:55472/querydb?sslmode=disable"
const topic = "rhd07.task-events.v1"

func TestSystem(t *testing.T) {
	if os.Getenv("RUN_INTEGRATION") != "1" {
		t.Skip("RUN_INTEGRATION=1 runs real Docker failure drills")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	root, err := filepath.Abs("..")
	if err != nil {
		t.Fatal(err)
	}
	command, err := pgxpool.New(ctx, cmdDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer command.Close()
	query, err := pgxpool.New(ctx, readDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer query.Close()
	run := func(dir string, env []string, name string, args ...string) (string, error) {
		c := exec.CommandContext(ctx, name, args...)
		c.Dir = dir
		c.Env = append(os.Environ(), env...)
		raw, err := c.CombinedOutput()
		return string(raw), err
	}
	admin := func(service, mode, target, file string) error {
		dsn := cmdDSN
		if service == "query-service" {
			dsn = readDSN
		}
		args := []string{"run", "./cmd/server", "-mode", mode}
		if target != "" {
			args = append(args, "-target", target)
		}
		if file != "" {
			args = append(args, "-file", file)
		}
		out, err := run(filepath.Join(root, service), []string{"DATABASE_URL=" + dsn, "KAFKA_BROKERS=localhost:59072"}, "go", args...)
		t.Log(strings.TrimSpace(out))
		if err != nil {
			return fmt.Errorf("%w: %s", err, out)
		}
		return err
	}
	docker := func(args ...string) string {
		t.Helper()
		out, err := run(root, nil, "docker", args...)
		if err != nil {
			t.Fatalf("docker %v: %v\n%s", args, err, out)
		}
		return strings.TrimSpace(out)
	}
	compose := func(args ...string) string { return docker(append([]string{"compose"}, args...)...) }
	call := func(method, path, token, key string, body any) (int, []byte) {
		raw, _ := json.Marshal(body)
		req, err := http.NewRequestWithContext(ctx, method, path, bytes.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Idempotency-Key", key)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Tenant-ID", "20000000-0000-0000-0000-000000000002")
		client := http.Client{Timeout: 7 * time.Second}
		response, err := client.Do(req)
		if err != nil {
			return 0, []byte(err.Error())
		}
		defer response.Body.Close()
		data, _ := io.ReadAll(io.LimitReader(response.Body, 1<<20))
		return response.StatusCode, data
	}
	expect := func(want int, method, path, token, key string, body any) []byte {
		t.Helper()
		status, raw := call(method, path, token, key, body)
		if status != want {
			t.Fatalf("%s %s: got %d want %d %s", method, path, status, want, raw)
		}
		return raw
	}
	until := func(name string, fn func() bool) {
		t.Helper()
		deadline := time.Now().Add(35 * time.Second)
		for time.Now().Before(deadline) {
			if fn() {
				return
			}
			time.Sleep(150 * time.Millisecond)
		}
		t.Fatal("timeout: " + name)
	}
	readTask := func(id string) map[string]any {
		status, raw := call("GET", "http://localhost:58072/tasks/"+id, "alpha-secret", "", nil)
		var v map[string]any
		if status == 200 {
			_ = json.Unmarshal(raw, &v)
		}
		return v
	}
	create := func(id, key, title string) {
		expect(201, "POST", "http://localhost:58071/tasks", "alpha-secret", key, map[string]any{"task_id": id, "project_id": project, "title": title})
	}
	until("services ready", func() bool {
		a, _ := call("GET", "http://localhost:58071/healthz", "", "", nil)
		b, _ := call("GET", "http://localhost:58072/healthz", "", "", nil)
		return a == 200 && b == 200
	})
	// Повторяемость без очистки данных и volumes: строим проверенный базовый v1.
	if err = admin("command-service", "freeze", "", ""); err != nil {
		t.Fatal(err)
	}
	until("initial drain", func() bool {
		var n int
		e := command.QueryRow(ctx, "select count(*) from outbox_events where published_at is null").Scan(&n)
		return e == nil && n == 0
	})
	initial := filepath.Join(t.TempDir(), "initial.jsonl")
	if err = admin("command-service", "export", "", initial); err != nil {
		t.Fatal(err)
	}
	var active string
	if err = query.QueryRow(ctx, "select generation from active_projection").Scan(&active); err != nil {
		t.Fatal(err)
	}
	if active == "v1" {
		for _, mode := range []string{"rebuild", "switch"} {
			if err = admin("query-service", mode, "v2", initial); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, mode := range []string{"rebuild", "switch"} {
		if err = admin("query-service", mode, "v1", initial); err != nil {
			t.Fatal(err)
		}
	}
	if err = admin("command-service", "resume", "", ""); err != nil {
		t.Fatal(err)
	}
	id, key := uuid.NewString(), uuid.NewString()
	create(id, key, "first")
	create(id, key, "first")
	expect(409, "POST", "http://localhost:58071/tasks", "alpha-secret", key, map[string]any{"task_id": id, "project_id": project, "title": "different"})
	expect(401, "GET", "http://localhost:58072/tasks/"+id, "unknown", "", nil)
	until("first projection", func() bool { return readTask(id)["version"] == float64(1) })
	if readTask(id)["priority"] != float64(3) {
		t.Fatal("missing priority must mean 3 at the HTTP boundary")
	}
	expect(404, "GET", "http://localhost:58072/tasks/"+id, "beta-secret", "", nil)
	expect(201, "POST", "http://localhost:58071/tasks", "beta-secret", uuid.NewString(), map[string]any{"task_id": id, "project_id": "22000000-0000-0000-0000-000000000002", "title": "beta"})
	expect(200, "POST", "http://localhost:58071/tasks/"+id+"/complete", "alpha-secret", uuid.NewString(), map[string]int{"expected_version": 1})
	until("complete projected", func() bool { return readTask(id)["version"] == float64(2) })
	pageProject := uuid.NewString()
	if _, err = command.Exec(ctx, "insert into projects values($1,$2,'pagination fixture',10)", alpha, pageProject); err != nil {
		t.Fatal(err)
	}
	var wantIDs []string
	for range 5 {
		task := uuid.NewString()
		wantIDs = append(wantIDs, task)
		expect(201, "POST", "http://localhost:58071/tasks", "alpha-secret", uuid.NewString(), map[string]any{"task_id": task, "project_id": pageProject, "title": "page"})
	}
	sort.Strings(wantIDs)
	for _, task := range wantIDs {
		until("pagination fixture projected", func() bool { return readTask(task)["version"] == float64(1) })
	}
	type listPage struct {
		Tasks []struct {
			TaskID string `json:"task_id"`
		} `json:"tasks"`
		Next string `json:"next_after"`
	}
	after := ""
	var gotIDs []string
	for _, wantCount := range []int{2, 2, 1, 0} {
		raw := expect(200, "GET", "http://localhost:58072/projects/"+pageProject+"/tasks?status=open&limit=2&after="+after, "alpha-secret", "", nil)
		var page listPage
		if err := json.Unmarshal(raw, &page); err != nil || len(page.Tasks) != wantCount {
			t.Fatalf("page after %s: got %s want %d rows: %v", after, raw, wantCount, err)
		}
		for _, task := range page.Tasks {
			gotIDs = append(gotIDs, task.TaskID)
			after = task.TaskID
		}
		if (wantCount == 2 && page.Next != after) || (wantCount < 2 && page.Next != "") {
			t.Fatalf("wrong next cursor: %+v", page)
		}
	}
	if !reflect.DeepEqual(gotIDs, wantIDs) {
		t.Fatalf("pagination missing/repeated/unordered rows: got=%v want=%v", gotIDs, wantIDs)
	}
	t.Log("HTTP: create/complete/get/list, stable page, duplicate, conflicting key, two tenants passed")
	compose("stop", "redpanda")
	outageID := uuid.NewString()
	create(outageID, uuid.NewString(), "broker offline")
	compose("restart", "command-service")
	until("command restart without broker", func() bool { s, _ := call("GET", "http://localhost:58071/healthz", "", "", nil); return s == 200 })
	create(uuid.NewString(), uuid.NewString(), "restart offline")
	compose("start", "redpanda")
	until("outbox recovery", func() bool { return readTask(outageID)["version"] == float64(1) })
	compose("stop", "query-db")
	queryOutage := uuid.NewString()
	create(queryOutage, uuid.NewString(), "query DB offline")
	expect(503, "GET", "http://localhost:58072/tasks/"+id, "alpha-secret", "", nil)
	compose("start", "query-db")
	until("query DB recovery", func() bool { return readTask(queryOutage)["version"] == float64(1) })
	compose("stop", "command-service")
	expect(200, "GET", "http://localhost:58072/tasks/"+id, "alpha-secret", "", nil)
	compose("start", "command-service")
	until("command restart", func() bool { s, _ := call("GET", "http://localhost:58071/healthz", "", "", nil); return s == 200 })
	t.Log("real outages: broker, restart with broker down, query DB, command process passed")
	eventOffset := func(eventID string) int64 {
		t.Helper()
		reader, err := kgo.NewClient(kgo.SeedBrokers("localhost:59072"), kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {0: kgo.NewOffset().AtStart()}}))
		if err != nil {
			t.Fatal(err)
		}
		defer reader.Close()
		work, stop := context.WithTimeout(ctx, 15*time.Second)
		defer stop()
		for work.Err() == nil {
			fetches := reader.PollRecords(work, 100)
			for _, record := range fetches.Records() {
				var event struct {
					EventID string `json:"event_id"`
				}
				if json.Unmarshal(record.Value, &event) == nil && event.EventID == eventID {
					return record.Offset
				}
			}
		}
		t.Fatalf("event %s not found in broker", eventID)
		return 0
	}
	// Два настоящих процесса погибают в точно заданных точках, не mock callbacks.
	for _, phase := range []string{"BEFORE", "AFTER"} {
		compose("stop", "query-service")
		task := uuid.NewString()
		create(task, uuid.NewString(), "crash "+phase)
		var eventID string
		if err = command.QueryRow(ctx, "select event_id from outbox_events where tenant_id=$1 and aggregate_id=$2", alpha, task).Scan(&eventID); err != nil {
			t.Fatal(err)
		}
		name := "rhd07-crash-" + strings.ToLower(phase) + "-" + strings.ReplaceAll(uuid.NewString(), "-", "")
		compose("run", "-d", "--no-deps", "--name", name, "-e", "TEST_CRASH=enabled", "-e", "FAIL_"+phase+"_COMMIT_EVENT_ID="+eventID, "query-service")
		until("crash "+phase, func() bool { return docker("inspect", "--format", "{{.State.Running}}", name) == "false" })
		exit := docker("inspect", "--format", "{{.State.ExitCode}}", name)
		want := "86"
		if phase == "AFTER" {
			want = "87"
		}
		if exit != want {
			t.Fatalf("crash exit %s want %s", exit, want)
		}
		var count int
		if err = query.QueryRow(ctx, "select count(*) from task_projection where generation='v1' and task_id=$1", task).Scan(&count); err != nil {
			t.Fatal(err)
		}
		if (phase == "BEFORE" && count != 0) || (phase == "AFTER" && count != 1) {
			t.Fatalf("crash %s rows=%d", phase, count)
		}
		offset := eventOffset(eventID)
		var checkpoint int64
		if err = query.QueryRow(ctx, "select next_offset from progress where generation='v1'").Scan(&checkpoint); err != nil {
			t.Fatal(err)
		}
		if (phase == "BEFORE" && checkpoint > offset) || (phase == "AFTER" && checkpoint != offset+1) {
			t.Fatalf("crash %s checkpoint=%d event offset=%d", phase, checkpoint, offset)
		}
		if err = query.QueryRow(ctx, "select count(*) from inbox where generation='v1' and event_id=$1", eventID).Scan(&count); err != nil || (phase == "BEFORE" && count != 0) || (phase == "AFTER" && count != 1) {
			t.Fatalf("crash %s inbox=%d: %v", phase, count, err)
		}
		docker("rm", name)
		compose("start", "query-service")
		until("checkpoint recovery "+phase, func() bool { return readTask(task)["version"] == float64(1) })
		tailTask := uuid.NewString()
		create(tailTask, uuid.NewString(), "after crash "+phase)
		until("next record after restart "+phase, func() bool { return readTask(tailTask)["version"] == float64(1) })
		if err = query.QueryRow(ctx, "select next_offset from progress where generation='v1'").Scan(&checkpoint); err != nil || checkpoint <= offset+1 {
			t.Fatalf("restart did not advance after crash event: %d %v", checkpoint, err)
		}
		if err = query.QueryRow(ctx, "select count(*) from inbox where generation='v1' and event_id=$1", eventID).Scan(&count); err != nil || count != 1 {
			t.Fatalf("inbox %d %v", count, err)
		}
	}
	t.Log("crash before SQL commit rolls back; crash after commit resumes from durable SQL checkpoint and processes the next record")
	producer, err := kgo.NewClient(kgo.SeedBrokers("localhost:59072"), kgo.RecordDeliveryTimeout(5*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	publish := func(key string, raw []byte) *kgo.Record {
		r := &kgo.Record{Topic: topic, Key: []byte(key), Value: raw}
		if err := producer.ProduceSync(ctx, r).FirstErr(); err != nil {
			t.Fatal(err)
		}
		return r
	}
	var event []byte
	if err = command.QueryRow(ctx, "select envelope from outbox_events where tenant_id=$1 and aggregate_id=$2 and aggregate_version=1", alpha, id).Scan(&event); err != nil {
		t.Fatal(err)
	}
	duplicate := publish(alpha+":"+id, event)
	until("old duplicate acknowledged", func() bool {
		var next int64
		e := query.QueryRow(ctx, "select next_offset from progress where generation='v1'").Scan(&next)
		return e == nil && next > duplicate.Offset
	})
	t.Log("old event_id delivered through real broker after aggregate version 2 remains harmless")
	// Старые данные не имеют события. Их допустимо восстановить только из владельца.
	old := uuid.NewString()
	if _, err = command.Exec(ctx, "insert into tasks(tenant_id,id,project_id,title,status,priority,version) values($1,$2,$3,'pre-outbox','open',5,1)", alpha, old, project); err != nil {
		t.Fatal(err)
	}
	expect(404, "GET", "http://localhost:58072/tasks/"+old, "alpha-secret", "", nil)
	if _, err = query.Exec(ctx, "update task_projection set title='CORRUPTED' where generation='v1' and tenant_id=$1 and task_id=$2", alpha, id); err != nil {
		t.Fatal(err)
	}
	poison := publish("poison", []byte("not-json"))
	until("poison recorded", func() bool {
		var n int
		e := query.QueryRow(ctx, "select count(*) from failures where generation='v1' and offset_no=$1", poison.Offset).Scan(&n)
		return e == nil && n == 1
	})
	var next int64
	if err = query.QueryRow(ctx, "select next_offset from progress where generation='v1'").Scan(&next); err != nil || next != poison.Offset {
		t.Fatalf("poison advanced %d %v", next, err)
	}
	if err = admin("command-service", "freeze", "", ""); err != nil {
		t.Fatal(err)
	}
	expect(503, "POST", "http://localhost:58071/tasks", "alpha-secret", uuid.NewString(), map[string]any{"task_id": uuid.NewString(), "project_id": project, "title": "frozen"})
	until("drain outbox", func() bool {
		var n int
		e := command.QueryRow(ctx, "select count(*) from outbox_events where published_at is null").Scan(&n)
		return e == nil && n == 0
	})
	file := filepath.Join(t.TempDir(), "snapshot.jsonl")
	if err = admin("command-service", "export", "", file); err != nil {
		t.Fatal(err)
	}
	if err = admin("query-service", "reconcile", "v1", file); err == nil {
		t.Fatal("corruption not detected")
	}
	broken := filepath.Join(t.TempDir(), "broken.jsonl")
	data, e := os.ReadFile(file)
	if e != nil {
		t.Fatal(e)
	}
	data = bytes.Replace(data, []byte("pre-outbox"), []byte("bad-outbox"), 1)
	if e = os.WriteFile(broken, data, 0600); e != nil {
		t.Fatal(e)
	}
	compose("stop", "query-service")
	generationState := func(target string) map[string]string {
		t.Helper()
		state := make(map[string]string)
		for _, table := range []string{"task_projection", "inbox", "progress", "generations", "failures"} {
			var raw string
			if err := query.QueryRow(ctx, "select coalesce(jsonb_agg(to_jsonb(t) order by to_jsonb(t)::text),'[]'::jsonb)::text from "+table+" t where generation=$1", target).Scan(&raw); err != nil {
				t.Fatal(err)
			}
			state[table] = raw
		}
		return state
	}
	before := generationState("v2")
	if err = admin("query-service", "rebuild", "v2", broken); err == nil || !strings.Contains(err.Error(), "snapshot checksum mismatch") {
		t.Fatalf("expected checksum rejection: %v", err)
	}
	if after := generationState("v2"); !reflect.DeepEqual(after, before) {
		t.Fatalf("failed rebuild changed inactive generation: before=%v after=%v", before, after)
	}
	if err = admin("query-service", "rebuild", "v2", file); err != nil {
		t.Fatal(err)
	}
	if err = admin("query-service", "reconcile", "v2", file); err != nil {
		t.Fatal(err)
	}
	assertRejectedSwitch := func(reason string) {
		t.Helper()
		if err := admin("query-service", "switch", "v2", file); err == nil || !strings.Contains(err.Error(), reason) {
			t.Fatalf("expected switch rejection %q: %v", reason, err)
		}
		var active string
		if err := query.QueryRow(ctx, "select generation from active_projection").Scan(&active); err != nil || active != "v1" {
			t.Fatalf("rejected switch changed active projection: %s %v", active, err)
		}
	}
	// Содержимое верно, но только SQL-прогресс отличается от снимка.
	if _, err = query.Exec(ctx, "update progress set next_offset=next_offset+1 where generation='v2'"); err != nil {
		t.Fatal(err)
	}
	assertRejectedSwitch("not at snapshot boundary")
	if _, err = query.Exec(ctx, "update progress set next_offset=next_offset-1 where generation='v2'"); err != nil {
		t.Fatal(err)
	}
	// Теперь содержимое и прогресс верны, но журнал продвинут дубликатом.
	publish(alpha+":"+id, event)
	assertRejectedSwitch("journal advanced")
	// Новая граница включает дубликат и не меняет бизнес-состояние.
	file = filepath.Join(t.TempDir(), "fresh-boundary.jsonl")
	if err = admin("command-service", "export", "", file); err != nil {
		t.Fatal(err)
	}
	if err = admin("query-service", "rebuild", "v2", file); err != nil {
		t.Fatal(err)
	}
	if err = admin("query-service", "switch", "v2", file); err != nil {
		t.Fatal(err)
	}
	compose("start", "query-service")
	until("query restarted after switch", func() bool { return readTask(old)["version"] == float64(1) })
	expect(200, "GET", "http://localhost:58072/tasks/"+old, "alpha-secret", "", nil)
	if readTask(old)["priority"] != float64(5) || readTask(id)["priority"] != float64(3) {
		t.Fatal("snapshot changed explicit/default HTTP priority")
	}
	if readTask(id)["title"] != "first" {
		t.Fatal("corruption remained")
	}
	if err = admin("query-service", "switch", "v1", file); err == nil {
		t.Fatal("unsafe rollback allowed")
	}
	if err = admin("query-service", "resume", "v1", file); err == nil {
		t.Fatal("invalid admin operation accepted")
	}
	if err = admin("command-service", "resume", "", ""); err != nil {
		t.Fatal(err)
	}
	fresh := uuid.NewString()
	create(fresh, uuid.NewString(), "after switch")
	until("v2 live tail", func() bool { return readTask(fresh)["version"] == float64(1) })
	late := publish(alpha+":"+id, event)
	until("snapshot baseline duplicate", func() bool {
		var progress int64
		e := query.QueryRow(ctx, "select next_offset from progress where generation='v2'").Scan(&progress)
		return e == nil && progress > late.Offset
	})
	if readTask(id)["version"] != float64(2) {
		t.Fatal("snapshot duplicate rolled state back")
	}
	t.Log("bootstrap pre-outbox data, poison checkpoint, full-field corruption detection, v2 rebuild/switch/tail, unsafe rollback rejection passed")
	// Сначала настоящая Kafka-запись версии 2, затем 1: ключ не чинит outbox.
	gapID, gapEvent := uuid.NewString(), uuid.NewString()
	bad := map[string]any{"event_id": gapEvent, "event_type": "task.completed", "schema_version": 1, "tenant_id": alpha, "aggregate_type": "task", "aggregate_id": gapID, "aggregate_version": 2, "occurred_at": time.Now().UTC(), "payload": map[string]string{"status": "done"}}
	gapRaw, _ := json.Marshal(bad)
	gap := publish(alpha+":"+gapID, gapRaw)
	bad["event_id"] = uuid.NewString()
	bad["event_type"] = "task.created"
	bad["aggregate_version"] = 1
	bad["payload"] = map[string]string{"project_id": project, "title": "injected out of order", "status": "open"}
	createRaw, _ := json.Marshal(bad)
	publish(alpha+":"+gapID, createRaw)
	until("real broker gap", func() bool {
		var n int
		e := query.QueryRow(ctx, "select count(*) from failures where generation='v2' and offset_no=$1", gap.Offset).Scan(&n)
		return e == nil && n == 1
	})
	if err = query.QueryRow(ctx, "select next_offset from progress where generation='v2'").Scan(&next); err != nil || next != gap.Offset {
		t.Fatalf("gap advanced %d %v", next, err)
	}
	var marked int
	if err = query.QueryRow(ctx, "select count(*) from inbox where generation='v2' and event_id=$1", gapEvent).Scan(&marked); err != nil || marked != 0 {
		t.Fatalf("gap marked processed %d %v", marked, err)
	}
	if err = admin("command-service", "freeze", "", ""); err != nil {
		t.Fatal(err)
	}
	last := filepath.Join(t.TempDir(), "after-gap.jsonl")
	if err = admin("command-service", "export", "", last); err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"rebuild", "reconcile", "switch"} {
		if err = admin("query-service", mode, "v1", last); err != nil {
			t.Fatal(err)
		}
	}
	if err = admin("command-service", "resume", "", ""); err != nil {
		t.Fatal(err)
	}
	t.Log("real broker version 2 before 1: no inbox/checkpoint advance; owner snapshot repairs without accepting injected state")
	for _, bad := range []string{"postgres://query_reader:reader_demo@localhost:55471/commanddb?sslmode=disable", "postgres://command_app:command_demo@localhost:55472/querydb?sslmode=disable"} {
		p, e := pgxpool.New(ctx, bad)
		if e == nil {
			e = p.Ping(ctx)
			p.Close()
		}
		if e == nil {
			t.Fatal("foreign DB access allowed")
		}
	}
	start := time.Now()
	compose("stop", "command-service", "query-service")
	elapsed := time.Since(start)
	if elapsed > 15*time.Second {
		t.Fatalf("shutdown took %v", elapsed)
	}
	assertStoppedCleanly := func() {
		t.Helper()
		for _, service := range []string{"command-service", "query-service"} {
			container := compose("ps", "-aq", service)
			state := docker("inspect", "--format", "{{.State.Running}} {{.State.ExitCode}} {{.State.OOMKilled}}", container)
			if state != "false 0 false" {
				t.Fatalf("%s did not stop cleanly: %s", service, state)
			}
		}
	}
	assertStoppedCleanly()
	t.Logf("shutdown both services: %v; cross-database credentials rejected", elapsed)
	compose("start", "command-service", "query-service")
	until("services restarted for blocked shutdown", func() bool { s, _ := call("GET", "http://localhost:58071/healthz", "", "", nil); return s == 200 })
	// Подтверждаем отмену настоящего ожидания SQL, а не только скорость docker stop.
	lock, err := query.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback(ctx)
	if _, err = lock.Exec(ctx, "select pg_advisory_xact_lock(7102)"); err != nil {
		t.Fatal(err)
	}
	create(uuid.NewString(), uuid.NewString(), "blocked projector shutdown")
	until("projector waiting for SQL lock", func() bool {
		var count int
		err := query.QueryRow(ctx, "select count(*) from pg_stat_activity where usename='query_projector' and wait_event_type='Lock' and query like '%pg_advisory_xact_lock(7102)%'").Scan(&count)
		return err == nil && count > 0
	})
	compose("stop", "redpanda")
	create(uuid.NewString(), uuid.NewString(), "relay shutdown with broker unavailable")
	commandLock, err := command.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer commandLock.Rollback(ctx)
	if _, err = commandLock.Exec(ctx, "select id from projects where tenant_id=$1 and id=$2 for update", alpha, project); err != nil {
		t.Fatal(err)
	}
	requestDone := make(chan int, 1)
	go func() {
		status, _ := call("POST", "http://localhost:58071/tasks", "alpha-secret", uuid.NewString(), map[string]any{"task_id": uuid.NewString(), "project_id": project, "title": "blocked HTTP shutdown"})
		requestDone <- status
	}()
	until("HTTP command waiting for SQL lock", func() bool {
		var count int
		err := command.QueryRow(ctx, "select count(*) from pg_stat_activity where usename='command_app' and wait_event_type='Lock' and query like 'select open_task_limit%'").Scan(&count)
		return err == nil && count > 0
	})
	start = time.Now()
	compose("stop", "command-service", "query-service")
	if elapsed = time.Since(start); elapsed > 15*time.Second {
		t.Fatalf("blocked shutdown took %v", elapsed)
	}
	assertStoppedCleanly()
	if status := <-requestDone; status != 503 {
		t.Fatalf("in-flight SQL request did not finish with 503: %d", status)
	}
	if err = lock.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if err = commandLock.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	t.Logf("clean exit codes with blocked SQL, in-flight HTTP and unavailable broker: %v", elapsed)
	compose("start", "redpanda", "command-service", "query-service")
	fmt.Println("SYSTEM VERIFIED")
}
