// Package queryhttp — HTTP-адаптер сервиса запросов.
package queryhttp

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strconv"

	"github.com/google/uuid"

	"plenka/shelf/internal/httpkit"
	"plenka/shelf/internal/query"
)

type Queries interface {
	Get(context.Context, uuid.UUID, uuid.UUID, int64) (query.Card, error)
	List(context.Context, uuid.UUID, uuid.UUID, string, uuid.UUID, int) (query.Page, error)
	Summary(context.Context, uuid.UUID, uuid.UUID) (query.Summary, error)
}

func Handler(q Queries, log *slog.Logger) http.Handler {
	m := http.NewServeMux()
	m.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { httpkit.JSON(w, 200, map[string]string{"status": "ok"}) })
	m.HandleFunc("GET /v1/items/{item}", func(w http.ResponseWriter, r *http.Request) {
		tenant, item, ok := ids(w, r, "item")
		if !ok {
			return
		}
		// min_version: целое > 0, ровно один раз. 0, пусто, минус, повтор
		// параметра, число вне int64 — 400: «нет фильтра» и «явный 0» не путаем.
		var min int64
		if values, has := r.URL.Query()["min_version"]; has {
			v, err := strconv.ParseInt(values[0], 10, 64)
			if len(values) != 1 || err != nil || v < 1 {
				respond(w, log, nil, query.ErrInvalid)
				return
			}
			min = v
		}
		c, err := q.Get(r.Context(), tenant, item, min)
		respond(w, log, c, err)
	})
	m.HandleFunc("GET /v1/shelves/{shelf}/items", func(w http.ResponseWriter, r *http.Request) {
		tenant, sh, ok := ids(w, r, "shelf")
		if !ok {
			return
		}
		qs := r.URL.Query()
		if qs.Has("min_version") { // версия имеет смысл только у одной карточки
			respond(w, log, nil, query.ErrInvalid)
			return
		}
		limit := query.DefaultLimit
		if values, has := qs["limit"]; has {
			v, err := strconv.Atoi(values[0])
			if len(values) != 1 || err != nil {
				respond(w, log, nil, query.ErrInvalid)
				return
			}
			limit = v
		}
		var after uuid.UUID
		if a := qs.Get("after"); a != "" {
			var err error
			if after, err = uuid.Parse(a); err != nil {
				respond(w, log, nil, query.ErrInvalid)
				return
			}
		}
		p, err := q.List(r.Context(), tenant, sh, qs.Get("status"), after, limit)
		respond(w, log, p, err)
	})
	m.HandleFunc("GET /v1/shelves/{shelf}/summary", func(w http.ResponseWriter, r *http.Request) {
		tenant, sh, ok := ids(w, r, "shelf")
		if !ok {
			return
		}
		s, err := q.Summary(r.Context(), tenant, sh)
		respond(w, log, s, err)
	})
	return m
}

func ids(w http.ResponseWriter, r *http.Request, name string) (uuid.UUID, uuid.UUID, bool) {
	tenant, err := httpkit.Tenant(r)
	if err != nil {
		httpkit.JSON(w, http.StatusUnauthorized, map[string]string{"code": "unauthenticated"})
		return uuid.Nil, uuid.Nil, false
	}
	id, err := uuid.Parse(r.PathValue(name))
	if err != nil {
		httpkit.JSON(w, http.StatusBadRequest, map[string]string{"code": "invalid_query"})
		return uuid.Nil, uuid.Nil, false
	}
	return tenant, id, true
}

func respond(w http.ResponseWriter, log *slog.Logger, v any, err error) {
	if err == nil {
		httpkit.JSON(w, http.StatusOK, v)
		return
	}
	var pending *query.NotReady
	if errors.As(err, &pending) {
		w.Header().Set("Retry-After", "1")
		w.Header().Set("Cache-Control", "no-store") // временный ответ не кэшируется
		httpkit.JSON(w, http.StatusConflict, map[string]any{"code": "projection_not_ready",
			"current_version": pending.Current, "required_version": pending.Required})
		return
	}
	status, code := http.StatusServiceUnavailable, "unavailable"
	switch {
	case errors.Is(err, query.ErrNotFound):
		status, code = http.StatusNotFound, "not_found"
	case errors.Is(err, query.ErrInvalid):
		status, code = http.StatusBadRequest, "invalid_query"
	}
	if status == http.StatusServiceUnavailable {
		log.Error("query failed", "err", err)
	}
	httpkit.JSON(w, status, map[string]string{"code": code})
}
