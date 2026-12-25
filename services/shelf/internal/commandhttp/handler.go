// Package commandhttp — HTTP-адаптер сервиса команд.
package commandhttp

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"

	"github.com/google/uuid"

	"plenka/shelf/internal/command"
	"plenka/shelf/internal/httpkit"
	"plenka/shelf/internal/shelf"
)

// Commands — то, что адаптеру нужно от прикладного слоя.
type Commands interface {
	CreateShelf(context.Context, uuid.UUID, string, shelf.NewShelf) (command.Result, error)
	AddItem(context.Context, uuid.UUID, string, shelf.NewItem) (command.Result, error)
	MarkWatched(context.Context, uuid.UUID, string, command.MarkWatched) (command.Result, error)
}

func Handler(c Commands, log *slog.Logger) http.Handler {
	m := http.NewServeMux()
	m.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { httpkit.JSON(w, 200, map[string]string{"status": "ok"}) })
	m.HandleFunc("POST /v1/shelves", func(w http.ResponseWriter, r *http.Request) {
		var in struct {
			ShelfID    uuid.UUID `json:"shelf_id"`
			Name       string    `json:"name"`
			MaxPlanned int       `json:"max_planned"`
		}
		do(w, r, log, &in, func(t uuid.UUID, key string) (command.Result, error) {
			return c.CreateShelf(r.Context(), t, key, shelf.NewShelf{ID: in.ShelfID, Name: in.Name, MaxPlanned: in.MaxPlanned})
		})
	})
	m.HandleFunc("POST /v1/shelves/{shelf}/items", func(w http.ResponseWriter, r *http.Request) {
		var in struct {
			ItemID    uuid.UUID `json:"item_id"`
			TitleID   uuid.UUID `json:"title_id"`
			TitleName string    `json:"title_name"`
			Priority  int       `json:"priority"`
		}
		do(w, r, log, &in, func(t uuid.UUID, key string) (command.Result, error) {
			sh, err := uuid.Parse(r.PathValue("shelf"))
			if err != nil {
				return command.Result{}, shelf.ErrInvalid
			}
			return c.AddItem(r.Context(), t, key, shelf.NewItem{ID: in.ItemID, ShelfID: sh, TitleID: in.TitleID, TitleName: in.TitleName, Priority: in.Priority})
		})
	})
	m.HandleFunc("POST /v1/items/{item}/watched", func(w http.ResponseWriter, r *http.Request) {
		var in struct {
			ExpectedVersion int64 `json:"expected_version"`
		}
		do(w, r, log, &in, func(t uuid.UUID, key string) (command.Result, error) {
			id, err := uuid.Parse(r.PathValue("item"))
			if err != nil {
				return command.Result{}, shelf.ErrInvalid
			}
			return c.MarkWatched(r.Context(), t, key, command.MarkWatched{ItemID: id, ExpectedVersion: in.ExpectedVersion})
		})
	})
	return m
}

func do(w http.ResponseWriter, r *http.Request, log *slog.Logger, in any, fn func(uuid.UUID, string) (command.Result, error)) {
	tenant, err := httpkit.Tenant(r)
	if err != nil {
		httpkit.JSON(w, http.StatusUnauthorized, map[string]string{"code": "unauthenticated"})
		return
	}
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(in); err != nil {
		httpkit.JSON(w, http.StatusBadRequest, map[string]string{"code": "invalid_body"})
		return
	}
	res, err := fn(tenant, r.Header.Get("Idempotency-Key"))
	if err == nil {
		code := http.StatusOK
		if res.Outcome == command.Created {
			code = http.StatusCreated
		}
		httpkit.JSON(w, code, res.Receipt)
		return
	}
	status, code := http.StatusServiceUnavailable, "unavailable"
	switch {
	case errors.Is(err, shelf.ErrInvalid):
		status, code = http.StatusBadRequest, "invalid_command"
	case errors.Is(err, shelf.ErrNotFound):
		status, code = http.StatusNotFound, "not_found"
	case errors.Is(err, shelf.ErrPlannedLimit):
		status, code = http.StatusConflict, "planned_limit"
	case errors.Is(err, shelf.ErrAlreadyOnShelf):
		status, code = http.StatusConflict, "already_exists"
	case errors.Is(err, shelf.ErrStaleVersion):
		status, code = http.StatusConflict, "version_conflict"
	case errors.Is(err, command.ErrKeyReused):
		status, code = http.StatusConflict, "command_conflict"
	case errors.Is(err, command.ErrTenantNotPlaced):
		status, code = http.StatusForbidden, "tenant_not_placed"
	case errors.Is(err, command.ErrTenantMoving):
		w.Header().Set("Retry-After", "1")
		code = "tenant_moving" // барьер закрыт или снимок устарел — повторить позже
	case errors.Is(err, command.ErrShardUnavailable):
		w.Header().Set("Retry-After", "2")
		code = "shard_unavailable" // шард не подключён, другие работают
	case errors.Is(err, command.ErrShardBusy):
		w.Header().Set("Retry-After", "2")
		code = "shard_busy" // все места этого шарда заняты
	case errors.Is(err, command.ErrBusy):
		w.Header().Set("Retry-After", "1")
		code = "contention"
	}
	if status >= 500 {
		log.Error("command failed", "path", r.URL.Path, "err", err)
	}
	httpkit.JSON(w, status, map[string]string{"code": code})
}
