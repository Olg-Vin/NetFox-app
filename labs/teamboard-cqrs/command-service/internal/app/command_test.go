package app

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

var alpha = uuid.MustParse("10000000-0000-0000-0000-000000000001")

func fixture(t *testing.T) (context.Context, *pgxpool.Pool, Request) {
	t.Helper()
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("real PostgreSQL: set TEST_DATABASE_URL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	pool, err := Pool(ctx, dsn, "command_app")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	req := Request{TaskID: uuid.New(), ProjectID: uuid.New(), Title: "test"}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer Rollback(tx)
	if _, err = tx.Exec(ctx, "select set_config('app.tenant_id',$1,true)", alpha.String()); err != nil {
		t.Fatal(err)
	}
	if _, err = tx.Exec(ctx, "insert into projects values($1,$2,'test',1)", alpha, req.ProjectID); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	return ctx, pool, req
}
func TestInvalidRequest(t *testing.T) {
	_, err := (Commands{}).Execute(context.Background(), uuid.Nil, "", "bad", Request{})
	if err == nil {
		t.Fatal("accepted invalid request")
	}
}
func TestInvalidTitleHTTP(t *testing.T) {
	// DB намеренно отсутствует: неверный ввод должен отклоняться до любого SQL.
	handler := (Commands{}).Handler(map[string]uuid.UUID{"alpha-secret": alpha})
	for _, title := range []string{`"\u0000"`, `" "`, `""`} {
		req := httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(`{"task_id":"`+uuid.NewString()+`","project_id":"`+uuid.NewString()+`","title":`+title+`}`))
		req.Header.Set("Authorization", "Bearer alpha-secret")
		req.Header.Set("Idempotency-Key", "invalid-title")
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, req)
		if response.Code != http.StatusBadRequest {
			t.Fatalf("title %s: status=%d body=%s", title, response.Code, response.Body)
		}
	}
}
func TestConcurrentDuplicateAndCapacity(t *testing.T) {
	ctx, pool, req := fixture(t)
	service := Commands{DB: pool}
	key := uuid.NewString()
	results := make(chan error, 2)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			r, e := service.Execute(ctx, alpha, key, "create_task", req)
			if e == nil && (r.TaskID != req.TaskID || r.Version != 1) {
				e = errors.New("wrong response")
			}
			results <- e
		}()
	}
	close(start)
	wg.Wait()
	close(results)
	for err := range results {
		if err != nil {
			t.Fatal(err)
		}
	}
	changed := req
	changed.Title = "other"
	if _, err := service.Execute(ctx, alpha, key, "create_task", changed); !errors.Is(err, ErrConflict) {
		t.Fatalf("same key: %v", err)
	}
	changed.TaskID = uuid.New()
	if _, err := service.Execute(ctx, alpha, uuid.NewString(), "create_task", changed); !errors.Is(err, ErrCapacity) {
		t.Fatalf("capacity: %v", err)
	}
	done, err := service.Execute(ctx, alpha, uuid.NewString(), "complete_task", Request{TaskID: req.TaskID, ExpectedVersion: 1})
	if err != nil || done.Version != 2 || done.Status != "done" {
		t.Fatalf("complete %+v %v", done, err)
	}
	if _, err := service.Execute(ctx, alpha, uuid.NewString(), "complete_task", Request{TaskID: req.TaskID, ExpectedVersion: 1}); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
}
func TestConcurrentInvariant(t *testing.T) {
	ctx, pool, req := fixture(t)
	service := Commands{DB: pool}
	results := make(chan error, 2)
	start := make(chan struct{})
	for range 2 {
		go func() {
			<-start
			r := req
			r.TaskID = uuid.New()
			_, err := service.Execute(ctx, alpha, uuid.NewString(), "create_task", r)
			results <- err
		}()
	}
	close(start)
	successes, limits := 0, 0
	for range 2 {
		err := <-results
		if err == nil {
			successes++
		} else if errors.Is(err, ErrCapacity) {
			limits++
		} else {
			t.Fatal(err)
		}
	}
	if successes != 1 || limits != 1 {
		t.Fatalf("success=%d limit=%d", successes, limits)
	}
}
func TestRollbackAndRLS(t *testing.T) {
	ctx, pool, req := fixture(t)
	forced := errors.New("before commit")
	s := Commands{DB: pool, BeforeCommit: func() error { return forced }}
	key := uuid.NewString()
	if _, err := s.Execute(ctx, alpha, key, "create_task", req); !errors.Is(err, forced) {
		t.Fatal(err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer Rollback(tx)
	if _, err = tx.Exec(ctx, "select set_config('app.tenant_id',$1,true)", alpha.String()); err != nil {
		t.Fatal(err)
	}
	var n int
	if err = tx.QueryRow(ctx, "select (select count(*) from tasks where id=$1)+(select count(*) from command_requests where key=$2)+(select count(*) from outbox_events where aggregate_id=$1)", req.TaskID, key).Scan(&n); err != nil || n != 0 {
		t.Fatalf("partial effect %d %v", n, err)
	}
	Rollback(tx)
	s.BeforeCommit = nil
	if _, err = s.Execute(ctx, alpha, key, "create_task", req); err != nil {
		t.Fatal(err)
	}
	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer Rollback(tx)
	if _, err = tx.Exec(ctx, "select set_config('app.tenant_id','20000000-0000-0000-0000-000000000002',true)"); err != nil {
		t.Fatal(err)
	}
	if err = tx.QueryRow(ctx, "select count(*) from tasks where id=$1", req.TaskID).Scan(&n); err != nil || n != 0 {
		t.Fatalf("tenant leak %d %v", n, err)
	}
	if _, err = tx.Exec(ctx, "insert into projects values($1,$2,'forbidden',1)", alpha, uuid.New()); err == nil {
		t.Fatal("RLS allowed other tenant insert")
	}
}
