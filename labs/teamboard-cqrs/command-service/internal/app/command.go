package app

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
)

var ErrConflict = errors.New("command conflict")
var ErrPaused = errors.New("writes paused")
var ErrCapacity = errors.New("open task limit or pending outbox limit")
var ErrInvalid = errors.New("invalid command")

type Request struct {
	TaskID          uuid.UUID `json:"task_id"`
	ProjectID       uuid.UUID `json:"project_id"`
	Title           string    `json:"title"`
	ExpectedVersion int64     `json:"expected_version"`
}
type Response struct {
	TaskID  uuid.UUID `json:"task_id"`
	Status  string    `json:"status"`
	Version int64     `json:"version,omitempty"`
}
type Commands struct {
	DB *pgxpool.Pool
	// Используется только тестом: ошибка после SQL-записей проверяет настоящий rollback.
	BeforeCommit func() error
}

func (s Commands) Execute(ctx context.Context, tenant uuid.UUID, key, op string, r Request) (Response, error) {
	if tenant == uuid.Nil || key == "" || len(key) > 200 || r.TaskID == uuid.Nil {
		return Response{}, ErrInvalid
	}
	if op == "create_task" && (r.ProjectID == uuid.Nil || strings.TrimSpace(r.Title) == "" || strings.ContainsRune(r.Title, '\x00') || len([]rune(r.Title)) > 200 || r.ExpectedVersion != 0) {
		return Response{}, ErrInvalid
	}
	if op == "complete_task" && (r.ExpectedVersion < 1 || r.ProjectID != uuid.Nil || r.Title != "") {
		return Response{}, ErrInvalid
	}
	if op != "create_task" && op != "complete_task" {
		return Response{}, ErrInvalid
	}
	var payload any = r
	if op == "create_task" {
		// Точно тот же порядок и набор полей, что hashCreateTask работы 4.
		payload = struct {
			TaskID    uuid.UUID `json:"task_id"`
			ProjectID uuid.UUID `json:"project_id"`
			Title     string    `json:"title"`
		}{r.TaskID, r.ProjectID, r.Title}
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return Response{}, err
	}
	sum := sha256.Sum256(raw)
	hash := hex.EncodeToString(sum[:])
	for attempt := 0; attempt < 5; attempt++ {
		response, err := s.attempt(ctx, tenant, key, op, hash, r)
		var pgerr *pgconn.PgError
		if !errors.As(err, &pgerr) || (pgerr.Code != "40001" && pgerr.Code != "40P01") {
			return response, err
		}
		if err = Wait(ctx, time.Duration(attempt+1)*20*time.Millisecond); err != nil {
			return Response{}, err
		}
	}
	return Response{}, errors.New("transaction retry budget exhausted")
}
func (s Commands) attempt(ctx context.Context, tenant uuid.UUID, key, op, hash string, r Request) (Response, error) {
	tx, err := s.DB.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.Serializable})
	if err != nil {
		return Response{}, err
	}
	defer Rollback(tx)
	if _, err = tx.Exec(ctx, "select set_config('app.tenant_id',$1,true)", tenant.String()); err != nil {
		return Response{}, err
	}
	if _, err = tx.Exec(ctx, "select pg_advisory_xact_lock_shared(7100)"); err != nil {
		return Response{}, err
	}
	var paused bool
	if err = tx.QueryRow(ctx, "select writes_paused()").Scan(&paused); err != nil {
		return Response{}, err
	}
	if paused {
		return Response{}, ErrPaused
	}
	tag, err := tx.Exec(ctx, "insert into command_requests(tenant_id,key,operation,request_hash) values($1,$2,$3,$4) on conflict do nothing", tenant, key, op, hash)
	if err != nil {
		return Response{}, err
	}
	var response Response
	if tag.RowsAffected() == 0 {
		var gotOp, gotHash string
		var saved []byte
		if err = tx.QueryRow(ctx, "select operation,request_hash,response from command_requests where tenant_id=$1 and key=$2", tenant, key).Scan(&gotOp, &gotHash, &saved); err != nil {
			return Response{}, err
		}
		if gotOp != op || gotHash != hash {
			return Response{}, ErrConflict
		}
		if err = json.Unmarshal(saved, &response); err != nil {
			return Response{}, err
		}
		return response, tx.Commit(ctx)
	}
	// Ограничение на арендатора сохраняется и при недоступном брокере.
	var pending int
	if err = tx.QueryRow(ctx, "select count(*) from outbox_events where tenant_id=$1 and published_at is null", tenant).Scan(&pending); err != nil {
		return Response{}, err
	}
	if pending >= 10000 {
		return Response{}, ErrCapacity
	}
	var state State
	state.TenantID = tenant
	state.TaskID = r.TaskID
	eventType := "task.created"
	if op == "create_task" {
		var limit, count int
		if err = tx.QueryRow(ctx, "select open_task_limit from projects where tenant_id=$1 and id=$2 for update", tenant, r.ProjectID).Scan(&limit); err != nil {
			return Response{}, err
		}
		if err = tx.QueryRow(ctx, "select count(*) from tasks where tenant_id=$1 and project_id=$2 and status='open'", tenant, r.ProjectID).Scan(&count); err != nil {
			return Response{}, err
		}
		if count >= limit {
			return Response{}, ErrCapacity
		}
		if _, err = tx.Exec(ctx, "insert into tasks(tenant_id,id,project_id,title) values($1,$2,$3,$4)", tenant, r.TaskID, r.ProjectID, r.Title); err != nil {
			return Response{}, err
		}
		state.ProjectID = r.ProjectID
		state.Title = r.Title
		state.Status = "open"
		state.Version = 1
	} else {
		err = tx.QueryRow(ctx, `update tasks set status='done',version=version+1,updated_at=clock_timestamp()
   where tenant_id=$1 and id=$2 and status='open' and version=$3
   returning project_id,title,status,priority,version`, tenant, r.TaskID, r.ExpectedVersion).Scan(&state.ProjectID, &state.Title, &state.Status, &state.Priority, &state.Version)
		if errors.Is(err, pgx.ErrNoRows) {
			return Response{}, ErrConflict
		}
		if err != nil {
			return Response{}, err
		}
		eventType = "task.completed"
	}
	var eventPayload []byte
	if eventType == "task.created" {
		eventPayload, err = json.Marshal(struct {
			ProjectID uuid.UUID `json:"project_id"`
			Title     string    `json:"title"`
			Status    string    `json:"status"`
			Priority  *int16    `json:"priority,omitempty"`
		}{state.ProjectID, state.Title, state.Status, state.Priority})
	} else {
		eventPayload = []byte(`{"status":"done"}`)
	}
	if err != nil {
		return Response{}, err
	}
	event := Envelope{uuid.New(), eventType, 1, tenant, "task", r.TaskID, state.Version, time.Now().UTC(), eventPayload}
	envelope, err := json.Marshal(event)
	if err != nil {
		return Response{}, err
	}
	if _, err = tx.Exec(ctx, "insert into outbox_events(tenant_id,event_id,aggregate_id,aggregate_version,envelope) values($1,$2,$3,$4,$5)", tenant, event.EventID, r.TaskID, state.Version, envelope); err != nil {
		return Response{}, err
	}
	response = Response{r.TaskID, state.Status, state.Version}
	saved, err := json.Marshal(response)
	if err != nil {
		return Response{}, err
	}
	if _, err = tx.Exec(ctx, "update command_requests set response=$3,completed_at=clock_timestamp() where tenant_id=$1 and key=$2", tenant, key, saved); err != nil {
		return Response{}, err
	}
	if s.BeforeCommit != nil {
		if err = s.BeforeCommit(); err != nil {
			return Response{}, err
		}
	}
	return response, tx.Commit(ctx)
}
func (s Commands) Handler(tokens map[string]uuid.UUID) http.Handler {
	slots := make(chan struct{}, 32)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" {
			JSON(w, 200, map[string]string{"status": "alive"})
			return
		}
		tenant, ok := Authenticate(tokens, r)
		if !ok {
			Error(w, 401, "invalid bearer token")
			return
		}
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		default:
			Error(w, 503, "busy")
			return
		}
		if r.Method != "POST" {
			Error(w, 405, "POST required")
			return
		}
		op := "create_task"
		var req Request
		if r.URL.Path != "/tasks" {
			parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
			if len(parts) != 3 || parts[0] != "tasks" || parts[2] != "complete" {
				Error(w, 404, "route not found")
				return
			}
			id, err := uuid.Parse(parts[1])
			if err != nil {
				Error(w, 400, "task id")
				return
			}
			req.TaskID = id
			op = "complete_task"
		}
		pathID := req.TaskID
		d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8192))
		d.DisallowUnknownFields()
		if err := d.Decode(&req); err != nil {
			Error(w, 400, "invalid JSON")
			return
		}
		if err := d.Decode(new(any)); err != io.EOF {
			Error(w, 400, "one JSON object required")
			return
		}
		if op == "complete_task" {
			if req.TaskID != pathID {
				Error(w, 400, "path/body mismatch")
				return
			}
		}
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		result, err := s.Execute(ctx, tenant, r.Header.Get("Idempotency-Key"), op, req)
		if err != nil {
			code := 503
			if errors.Is(err, ErrInvalid) {
				code = 400
			}
			var pgerr *pgconn.PgError
			if errors.Is(err, ErrConflict) || errors.Is(err, ErrCapacity) || (errors.As(err, &pgerr) && pgerr.Code == "23505") {
				code = 409
			}
			if errors.Is(err, pgx.ErrNoRows) {
				code = 404
			}
			log.Printf("command: %v", err)
			Error(w, code, http.StatusText(code))
			return
		}
		status := 200
		if op == "create_task" {
			status = 201
		}
		JSON(w, status, result)
	})
}

// Session lock не истекает посреди публикации. При потере соединения старая
// публикация может завершиться поздно: это только дубликат, который распознает inbox.
func Relay(ctx context.Context, pool *pgxpool.Pool) {
	for ctx.Err() == nil {
		if err := relaySession(ctx, pool); err != nil && ctx.Err() == nil {
			log.Printf("relay retry: %v", err)
		}
		_ = Wait(ctx, time.Second)
	}
}
func relaySession(ctx context.Context, pool *pgxpool.Pool) error {
	work, cancel := context.WithTimeout(ctx, 5*time.Second)
	conn, err := pool.Acquire(work)
	cancel()
	if err != nil {
		return err
	}
	// Закрытие выделенного соединения освобождает advisory lock даже при ошибке сети.
	defer func() {
		c := conn.Hijack()
		closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = c.Close(closeCtx)
	}()
	work, cancel = context.WithTimeout(ctx, 5*time.Second)
	var leader bool
	err = conn.QueryRow(work, "select pg_try_advisory_lock(7101)").Scan(&leader)
	cancel()
	if err != nil {
		return err
	}
	if !leader {
		return nil
	}
	producer, err := Producer()
	if err != nil {
		return err
	}
	defer producer.Close()
	for ctx.Err() == nil {
		work, cancel = context.WithTimeout(ctx, 5*time.Second)
		var seq int64
		var raw []byte
		err = conn.QueryRow(work, "select seq,envelope from outbox_events where published_at is null order by seq limit 1").Scan(&seq, &raw)
		cancel()
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		var event Envelope
		if err = json.Unmarshal(raw, &event); err != nil {
			return err
		}
		record := &kgo.Record{Topic: Topic, Key: []byte(event.TenantID.String() + ":" + event.AggregateID.String()), Value: raw}
		work, cancel = context.WithTimeout(ctx, 5*time.Second)
		err = producer.ProduceSync(work, record).FirstErr()
		cancel()
		if err != nil {
			return err
		}
		work, cancel = context.WithTimeout(ctx, 5*time.Second)
		_, err = conn.Exec(work, "update outbox_events set published_at=clock_timestamp() where seq=$1", seq)
		cancel()
		if err != nil {
			return fmt.Errorf("mark publication: %w", err)
		}
	}
	return ctx.Err()
}
