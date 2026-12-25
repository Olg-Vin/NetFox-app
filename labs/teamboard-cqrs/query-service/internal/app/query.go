package app

import (
	"context"
	"errors"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Queries struct{ DB *pgxpool.Pool }

func (q Queries) Handler(tokens map[string]uuid.UUID) http.Handler {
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
		if r.Method != "GET" {
			Error(w, 405, "GET required")
			return
		}
		parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
		if len(parts) < 2 {
			Error(w, 404, "not found")
			return
		}
		id, err := uuid.Parse(parts[1])
		if err != nil {
			Error(w, 400, "invalid id")
			return
		}
		if len(parts) == 3 && parts[0] == "projects" && parts[2] == "summary" {
			ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
			defer cancel()
			sum, err := q.Summary(ctx, tenant, id)
			if err != nil {
				log.Print(err)
				Error(w, 503, "query database unavailable")
				return
			}
			JSON(w, 200, sum)
			return
		}
		isList := len(parts) == 3 && parts[0] == "projects" && parts[2] == "tasks"
		if !isList && !(len(parts) == 2 && parts[0] == "tasks") {
			Error(w, 404, "not found")
			return
		}
		limit := 50
		after := uuid.Nil
		status := r.URL.Query().Get("status")
		if v := r.URL.Query().Get("limit"); v != "" {
			limit, err = strconv.Atoi(v)
			if err != nil || limit < 1 || limit > 100 {
				Error(w, 400, "limit 1..100")
				return
			}
		}
		if v := r.URL.Query().Get("after"); v != "" {
			after, err = uuid.Parse(v)
			if err != nil {
				Error(w, 400, "invalid cursor")
				return
			}
		}
		if status != "" && status != "open" && status != "done" {
			Error(w, 400, "status open/done")
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		tx, err := q.DB.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
		if err != nil {
			Error(w, 503, "query database unavailable")
			return
		}
		defer Rollback(tx)
		if _, err = tx.Exec(ctx, "select set_config('app.tenant_id',$1,true)", tenant.String()); err != nil {
			Error(w, 503, "query database unavailable")
			return
		}
		var generation string
		if err = tx.QueryRow(ctx, "select generation from active_projection").Scan(&generation); err != nil {
			Error(w, 503, "query database unavailable")
			return
		}
		// NULL сохраняется в проекции для точной сверки; HTTP возвращает эффективное значение.
		sql := "select tenant_id,task_id,project_id,title,status,coalesce(priority,3)::smallint,version from task_projection where generation=$1 and tenant_id=$2"
		args := []any{generation, tenant, id}
		if !isList {
			sql += " and task_id=$3"
		} else {
			sql += " and project_id=$3 and ($4='' or status=$4) and task_id>$5 order by task_id limit $6"
			args = append(args, status, after, limit)
		}
		rows, err := tx.Query(ctx, sql, args...)
		if err != nil {
			log.Print(err)
			Error(w, 503, "query failed")
			return
		}
		result := make([]State, 0, limit)
		for rows.Next() {
			var s State
			if err = rows.Scan(&s.TenantID, &s.TaskID, &s.ProjectID, &s.Title, &s.Status, &s.Priority, &s.Version); err != nil {
				break
			}
			result = append(result, s)
		}
		rows.Close()
		if err == nil {
			err = rows.Err()
		}
		if err == nil {
			err = tx.Commit(ctx)
		}
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			log.Print(err)
			Error(w, 503, "query failed")
			return
		}
		if !isList {
			if len(result) == 0 {
				Error(w, 404, "not projected or not found")
				return
			}
			JSON(w, 200, result[0])
			return
		}
		next := ""
		if len(result) == limit {
			next = result[len(result)-1].TaskID.String()
		}
		JSON(w, 200, struct {
			Tasks      []State `json:"tasks"`
			Next       string  `json:"next_after,omitempty"`
			Generation string  `json:"projection"`
		}{result, next, generation})
	})
}

// ProjectSummary — сводка по проекту (РХД-06, вариант Б): два счётчика из
// проекции и флаг has_open. Флаг считается в Go из уже прочитанного Open —
// без второго SQL-запроса и без загрузки карточек.
type ProjectSummary struct {
	Open    int64 `json:"open"`
	Done    int64 `json:"done"`
	HasOpen bool  `json:"has_open"`
}

// Summary — один SQL с FILTER по активному поколению проекции, под
// контекстом арендатора (RLS) в транзакции только для чтения.
func (q Queries) Summary(ctx context.Context, tenant, project uuid.UUID) (ProjectSummary, error) {
	var s ProjectSummary
	tx, err := q.DB.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return s, err
	}
	defer Rollback(tx)
	if _, err = tx.Exec(ctx, "select set_config('app.tenant_id',$1,true)", tenant.String()); err != nil {
		return s, err
	}
	err = tx.QueryRow(ctx, `select count(*) filter (where status='open'), count(*) filter (where status='done')
		from task_projection
		where generation=(select generation from active_projection) and tenant_id=$1 and project_id=$2`,
		tenant, project).Scan(&s.Open, &s.Done)
	if err != nil {
		return s, err
	}
	s.HasOpen = s.Open > 0
	return s, tx.Commit(ctx)
}
