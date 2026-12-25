package query

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
)

// Фейк витрины: никакой базы, только то, что нужно проверить.
type reader struct {
	card Card
	err  error
	seen context.Context
	hits int
}

func (r *reader) Find(ctx context.Context, _, _ uuid.UUID) (Card, error) {
	r.seen, r.hits = ctx, r.hits+1
	return r.card, r.err
}
func (r *reader) List(context.Context, uuid.UUID, uuid.UUID, string, uuid.UUID, int) (Page, error) {
	r.hits++
	return Page{}, r.err
}
func (r *reader) Counts(context.Context, uuid.UUID, uuid.UUID) (int64, int64, error) {
	r.hits++
	return 2, 3, r.err
}

var tenant, item = uuid.New(), uuid.New()

func TestMinimumVersion(t *testing.T) {
	dbErr := errors.New("db unavailable")
	for _, tt := range []struct {
		name                 string
		current, min         int64
		err                  error
		pending              bool
		wantCurrent, wantReq int64
	}{
		{name: "fresh", current: 2, min: 2},
		{name: "ahead-of-min", current: 4, min: 2}, // нижняя граница, не равенство
		{name: "stale", current: 1, min: 2, pending: true, wantCurrent: 1, wantReq: 2},
		{name: "absent-after-write", min: 1, err: ErrNotFound, pending: true, wantCurrent: 0, wantReq: 1},
		{name: "absent-no-min", err: ErrNotFound},
		{name: "db-failure-is-not-lag", min: 1, err: dbErr},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := &reader{card: Card{Version: tt.current}, err: tt.err}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			got, err := (Service{Reader: r}).Get(ctx, tenant, item, tt.min)
			var pending *NotReady
			if errors.As(err, &pending) != tt.pending {
				t.Fatalf("got %v", err)
			}
			if tt.pending && (pending.Current != tt.wantCurrent || pending.Required != tt.wantReq) {
				t.Fatalf("NotReady %+v", pending)
			}
			if !tt.pending && !errors.Is(err, tt.err) {
				t.Fatalf("got %v want %v", err, tt.err)
			}
			if tt.err == nil && !tt.pending && got.Version != tt.current {
				t.Fatalf("version %d", got.Version)
			}
			if r.seen != ctx {
				t.Fatal("context replaced")
			}
		})
	}
}

// Неверные параметры отклоняются до обращения к витрине.
func TestInvalidQueriesDoNotTouchReader(t *testing.T) {
	r := &reader{}
	s := Service{Reader: r}
	ctx := context.Background()
	shelf := uuid.New()
	for name, err := range map[string]error{
		"min<0":     func() error { _, e := s.Get(ctx, tenant, item, -1); return e }(),
		"no tenant": func() error { _, e := s.Get(ctx, uuid.Nil, item, 0); return e }(),
		"limit 0":   func() error { _, e := s.List(ctx, tenant, shelf, "", uuid.Nil, 0); return e }(),
		"limit 101": func() error { _, e := s.List(ctx, tenant, shelf, "", uuid.Nil, 101); return e }(),
		"status":    func() error { _, e := s.List(ctx, tenant, shelf, "done", uuid.Nil, 10); return e }(),
	} {
		if !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if r.hits != 0 {
		t.Fatalf("reader called %d times", r.hits)
	}
	sum, _ := s.Summary(ctx, tenant, shelf)
	if sum != (Summary{Planned: 2, Watched: 3, HasOpen: true}) {
		t.Fatalf("%+v", sum)
	}
}
