package queryhttp

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"

	"plenka/kit/principal"
	"plenka/shelf/internal/query"
)

type stub struct{ min int64 }

func (s *stub) Get(_ context.Context, _, _ uuid.UUID, min int64) (query.Card, error) {
	s.min = min
	if min > 1 {
		return query.Card{}, &query.NotReady{Current: 1, Required: min}
	}
	return query.Card{Version: 1}, nil
}
func (*stub) List(context.Context, uuid.UUID, uuid.UUID, string, uuid.UUID, int) (query.Page, error) {
	return query.Page{Items: []query.Card{}}, nil
}
func (*stub) Summary(context.Context, uuid.UUID, uuid.UUID) (query.Summary, error) {
	return query.Summary{}, nil
}

func TestHTTPContract(t *testing.T) {
	item, shelf := uuid.NewString(), uuid.NewString()
	for _, tt := range []struct {
		path   string
		status int
	}{
		{"/v1/items/" + item, 200}, {"/v1/items/" + item + "?min_version=1", 200},
		{"/v1/items/" + item + "?min_version=2", 409},
		{"/v1/items/" + item + "?min_version=0", 400}, {"/v1/items/" + item + "?min_version=-1", 400},
		{"/v1/items/" + item + "?min_version=", 400}, {"/v1/items/" + item + "?min_version=1&min_version=2", 400},
		{"/v1/items/" + item + "?min_version=99999999999999999999", 400},
		{"/v1/shelves/" + shelf + "/items?min_version=1", 400}, {"/v1/shelves/" + shelf + "/items?limit=2", 200},
		{"/v1/items/not-a-uuid", 400},
	} {
		t.Run(tt.path, func(t *testing.T) {
			s := &stub{}
			w := httptest.NewRecorder()
			r := httptest.NewRequest("GET", tt.path, nil)
			r = r.WithContext(principal.With(r.Context(), principal.Principal{UserID: uuid.NewString(), Role: principal.Viewer}))
			Handler(s, slog.New(slog.NewTextHandler(io.Discard, nil))).ServeHTTP(w, r)
			if w.Code != tt.status {
				t.Fatalf("%d %s", w.Code, w.Body.String())
			}
			if tt.status == http.StatusConflict {
				if w.Header().Get("Retry-After") != "1" || w.Header().Get("Cache-Control") != "no-store" {
					t.Fatalf("headers %v", w.Header())
				}
				if w.Body.String() != `{"code":"projection_not_ready","current_version":1,"required_version":2}`+"\n" {
					t.Fatalf("body %s", w.Body.String())
				}
			} else if w.Header().Get("Cache-Control") != "" {
				t.Fatal("only projection_not_ready is no-store")
			}
		})
	}
	// без подписанной личности — 401
	w := httptest.NewRecorder()
	Handler(&stub{}, slog.New(slog.NewTextHandler(io.Discard, nil))).ServeHTTP(w, httptest.NewRequest("GET", "/v1/items/"+item, nil))
	if w.Code != http.StatusUnauthorized {
		t.Fatal(w.Code)
	}
}

// errStub — витрина, которая отвечает заданной ошибкой.
type errStub struct{ err error }

func (s errStub) Get(context.Context, uuid.UUID, uuid.UUID, int64) (query.Card, error) {
	return query.Card{}, s.err
}
func (s errStub) List(context.Context, uuid.UUID, uuid.UUID, string, uuid.UUID, int) (query.Page, error) {
	return query.Page{}, s.err
}
func (s errStub) Summary(context.Context, uuid.UUID, uuid.UUID) (query.Summary, error) {
	return query.Summary{}, s.err
}

// Остальные строки таблицы ответов ПКП-7: пункта нет, пункта ещё нет при
// min_version (current_version 0), база чтения недоступна.
func TestHTTPErrors(t *testing.T) {
	item := uuid.NewString()
	for _, tt := range []struct {
		path   string
		err    error
		status int
		body   string
	}{
		{"/v1/items/" + item, query.ErrNotFound, 404, `{"code":"not_found"}`},
		{"/v1/items/" + item + "?min_version=3", &query.NotReady{Current: 0, Required: 3}, 409,
			`{"code":"projection_not_ready","current_version":0,"required_version":3}`},
		{"/v1/items/" + item, errors.New("dial tcp query-db:5432: connect: connection refused"), 503, `{"code":"unavailable"}`},
	} {
		w := httptest.NewRecorder()
		r := httptest.NewRequest("GET", tt.path, nil)
		r = r.WithContext(principal.With(r.Context(), principal.Principal{UserID: uuid.NewString(), Role: principal.Viewer}))
		Handler(errStub{tt.err}, slog.New(slog.NewTextHandler(io.Discard, nil))).ServeHTTP(w, r)
		got := strings.TrimSpace(w.Body.String())
		t.Logf("%-45.45s → %d %s", tt.err, w.Code, got)
		if w.Code != tt.status || got != tt.body {
			t.Fatalf("got %d %s", w.Code, got)
		}
	}
}
