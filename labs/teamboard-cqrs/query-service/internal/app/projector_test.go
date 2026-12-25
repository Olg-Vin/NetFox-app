package app

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
)

func sample() Envelope {
	payload, _ := json.Marshal(Created{ProjectID: uuid.New(), Title: "task", Status: "open"})
	return Envelope{uuid.New(), "task.created", 1, uuid.New(), "task", uuid.New(), 1, time.Now().UTC(), payload}
}
func encoded(t *testing.T, e Envelope) []byte {
	t.Helper()
	raw, err := json.Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}
func fixture(t *testing.T) (context.Context, Projector) {
	t.Helper()
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("real PostgreSQL: set TEST_DATABASE_URL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	pool, err := Pool(ctx, dsn, "query_projector")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	var id string
	if err = pool.QueryRow(ctx, "select snapshot_id from generations where generation='v1'").Scan(&id); err != nil {
		t.Fatal(err)
	}
	return ctx, Projector{DB: pool, Generation: "v1", SnapshotID: id}
}
func TestDecode(t *testing.T) {
	good := sample()
	bad := good
	bad.SchemaVersion = 99
	for _, tc := range []struct {
		name string
		raw  []byte
		ok   bool
	}{
		{"valid", encoded(t, good), true}, {"poison", []byte("bad"), false}, {"unknown-version", encoded(t, bad), false}, {"missing", []byte(`{}`), false},
		{"unknown-field", append(append([]byte{}, encoded(t, good)[:len(encoded(t, good))-1]...), []byte(`,"future":true}`)...), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := Decode(tc.raw)
			if (err == nil) != tc.ok {
				t.Fatal(err)
			}
		})
	}
}

func TestContractExamples(t *testing.T) {
	for _, name := range []string{"task-created.json", "task-completed.json"} {
		raw, err := os.ReadFile("../../../contracts/examples/" + name)
		if errors.Is(err, os.ErrNotExist) {
			t.Skip("examples are outside the independently built service module")
		}
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err = Decode(raw); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
}
func TestFirstInsertConcurrentDuplicate(t *testing.T) {
	ctx, p := fixture(t)
	raw := encoded(t, sample())
	start := make(chan struct{})
	var wg sync.WaitGroup
	type result struct {
		applied bool
		err     error
	}
	results := make(chan result, 2)
	for range 2 {
		wg.Add(1)
		go func() { defer wg.Done(); <-start; a, e := p.Apply(ctx, raw, -1); results <- result{a, e} }()
	}
	close(start)
	wg.Wait()
	close(results)
	applied := 0
	for r := range results {
		if r.err != nil {
			t.Fatal(r.err)
		}
		if r.applied {
			applied++
		}
	}
	if applied != 1 {
		t.Fatalf("applied=%d", applied)
	}
}
func TestGapDuplicateAndRollback(t *testing.T) {
	ctx, p := fixture(t)
	created := sample()
	complete := created
	complete.EventID = uuid.New()
	complete.EventType = "task.completed"
	complete.AggregateVersion = 2
	complete.Payload = []byte(`{"status":"done"}`)
	if _, err := p.Apply(ctx, encoded(t, complete), -1); !errors.Is(err, ErrGap) {
		t.Fatalf("gap: %v", err)
	}
	var n int
	if err := p.DB.QueryRow(ctx, "select count(*) from inbox where event_id=$1", complete.EventID).Scan(&n); err != nil || n != 0 {
		t.Fatalf("gap marked processed %d %v", n, err)
	}
	forced := errors.New("crash before commit")
	p.BeforeCommit = func() error { return forced }
	if _, err := p.Apply(ctx, encoded(t, created), -1); !errors.Is(err, forced) {
		t.Fatal(err)
	}
	if err := p.DB.QueryRow(ctx, "select count(*) from task_projection where task_id=$1", created.AggregateID).Scan(&n); err != nil || n != 0 {
		t.Fatal("partial projection", n, err)
	}
	p.BeforeCommit = nil
	for _, e := range []Envelope{created, complete, created, complete} {
		if _, err := p.Apply(ctx, encoded(t, e), -1); err != nil {
			t.Fatal(err)
		}
	}
	changed := created
	changed.Payload = []byte(`{"project_id":"11000000-0000-0000-0000-000000000001","title":"tampered","status":"open"}`)
	if _, err := p.Apply(ctx, encoded(t, changed), -1); !errors.Is(err, ErrGap) {
		t.Fatalf("event identity mutation: %v", err)
	}
	old := created
	old.EventID = uuid.New()
	if _, err := p.Apply(ctx, encoded(t, old), -1); !errors.Is(err, ErrGap) {
		t.Fatalf("unknown stale identity: %v", err)
	}
}

func TestConcurrentFirstDifferentIdentity(t *testing.T) {
	ctx, p := fixture(t)
	first := sample()
	second := first
	second.EventID = uuid.New()
	start := make(chan struct{})
	results := make(chan error, 2)
	for _, e := range []Envelope{first, second} {
		raw := encoded(t, e)
		go func() { <-start; _, err := p.Apply(ctx, raw, -1); results <- err }()
	}
	close(start)
	success, conflict := 0, 0
	for range 2 {
		err := <-results
		if err == nil {
			success++
		} else if errors.Is(err, ErrGap) {
			conflict++
		} else {
			t.Fatal(err)
		}
	}
	if success != 1 || conflict != 1 {
		t.Fatalf("success=%d conflict=%d", success, conflict)
	}
}

func TestReaderPrivileges(t *testing.T) {
	ctx, p := fixture(t)
	e := sample()
	if _, err := p.Apply(ctx, encoded(t, e), -1); err != nil {
		t.Fatal(err)
	}
	u, err := url.Parse(os.Getenv("TEST_DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	u.User = url.UserPassword("query_reader", "reader_demo")
	reader, err := Pool(ctx, u.String(), "query_reader")
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	tx, err := reader.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer Rollback(tx)
	var count int
	if err = tx.QueryRow(ctx, "select count(*) from task_projection where task_id=$1", e.AggregateID).Scan(&count); err != nil || count != 0 {
		t.Fatal("missing context leaked rows", count, err)
	}
	if _, err = tx.Exec(ctx, "select set_config('app.tenant_id',$1,true)", uuid.NewString()); err != nil {
		t.Fatal(err)
	}
	if err = tx.QueryRow(ctx, "select count(*) from task_projection where task_id=$1", e.AggregateID).Scan(&count); err != nil || count != 0 {
		t.Fatal("other tenant leaked rows", count, err)
	}
	if _, err = tx.Exec(ctx, "select set_config('app.tenant_id',$1,true)", e.TenantID.String()); err != nil {
		t.Fatal(err)
	}
	if err = tx.QueryRow(ctx, "select count(*) from task_projection where task_id=$1", e.AggregateID).Scan(&count); err != nil || count != 1 {
		t.Fatal("own row missing", count, err)
	}
	if _, err = tx.Exec(ctx, "update task_projection set title='forbidden' where task_id=$1", e.AggregateID); err == nil {
		t.Fatal("reader could mutate projection")
	}
}
