package commandhttp

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"

	"plenka/kit/principal"
	"plenka/shelf/internal/command"
	"plenka/shelf/internal/shelf"
)

// fail — прикладной слой, который возвращает заданную ошибку маршрута.
type fail struct{ err error }

func (f fail) CreateShelf(context.Context, uuid.UUID, string, shelf.NewShelf) (command.Result, error) {
	return command.Result{}, f.err
}
func (f fail) AddItem(context.Context, uuid.UUID, string, shelf.NewItem) (command.Result, error) {
	return command.Result{}, f.err
}
func (f fail) MarkWatched(context.Context, uuid.UUID, string, command.MarkWatched) (command.Result, error) {
	return command.Result{}, f.err
}

// РХД-07: ошибки маршрута в HTTP. Зрителя нет в каталоге — 403
// tenant_not_placed без Retry-After (повтор не поможет). Барьер закрыт,
// эпоха устарела или снимок ещё не загружен — 503 tenant_moving с
// Retry-After: 1 (клиент повторит, когда переезд закончится).
func TestRoutingErrors(t *testing.T) {
	for _, tt := range []struct {
		err    error
		status int
		body   string
		retry  string
	}{
		{fmt.Errorf("tenant 0c…: %w", command.ErrTenantNotPlaced), 403, `{"code":"tenant_not_placed"}`, ""},
		{fmt.Errorf("route epoch=1 shard epoch=1 writable=false: %w", command.ErrTenantMoving), 503, `{"code":"tenant_moving"}`, "1"},
		{fmt.Errorf("route epoch=1 shard epoch=2 writable=true: %w", command.ErrTenantMoving), 503, `{"code":"tenant_moving"}`, "1"},
		{fmt.Errorf("topology is not loaded: %w", command.ErrTenantMoving), 503, `{"code":"tenant_moving"}`, "1"},
		{fmt.Errorf("shard is not attached: %w", command.ErrShardUnavailable), 503, `{"code":"shard_unavailable"}`, "2"},
		{fmt.Errorf("no free slots: %w", command.ErrShardBusy), 503, `{"code":"shard_busy"}`, "2"},
	} {
		w := httptest.NewRecorder()
		r := httptest.NewRequest("POST", "/v1/shelves", strings.NewReader(`{"shelf_id":"`+uuid.NewString()+`","name":"Вечер","max_planned":3}`))
		r = r.WithContext(principal.With(r.Context(), principal.Principal{UserID: uuid.NewString(), Role: principal.Viewer}))
		Handler(fail{tt.err}, slog.New(slog.NewTextHandler(io.Discard, nil))).ServeHTTP(w, r)
		got := strings.TrimSpace(w.Body.String())
		t.Logf("%-55s → %d %s Retry-After=%q", tt.err, w.Code, got, w.Header().Get("Retry-After"))
		if w.Code != tt.status || got != tt.body || w.Header().Get("Retry-After") != tt.retry {
			t.Fatalf("got %d %s retry=%q", w.Code, got, w.Header().Get("Retry-After"))
		}
	}
}
