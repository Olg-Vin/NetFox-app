package command

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"

	"plenka/shelf/internal/shelf"
)

// Фейк хранилища: считает вызовы. Неверная команда не должна до него дойти.
type writer struct{ calls int }

func (w *writer) CreateShelf(context.Context, uuid.UUID, string, shelf.NewShelf) (Result, error) {
	w.calls++
	return Result{Outcome: Created}, nil
}
func (w *writer) AddItem(context.Context, uuid.UUID, string, shelf.NewItem) (Result, error) {
	w.calls++
	return Result{Outcome: Created}, nil
}
func (w *writer) MarkWatched(context.Context, uuid.UUID, string, MarkWatched) (Result, error) {
	w.calls++
	return Result{Outcome: Done}, nil
}

func TestValidationBeforeStorage(t *testing.T) {
	w := &writer{}
	s := Service{Writer: w}
	ctx := context.Background()
	t1, id := uuid.New(), uuid.New()
	bad := []error{
		func() error {
			_, e := s.AddItem(ctx, t1, "short", shelf.NewItem{ID: id, ShelfID: id, TitleID: id, TitleName: "x"})
			return e
		}(),
		func() error {
			_, e := s.AddItem(ctx, uuid.Nil, "key-12345", shelf.NewItem{ID: id, ShelfID: id, TitleID: id, TitleName: "x"})
			return e
		}(),
		func() error {
			_, e := s.AddItem(ctx, t1, "key-12345", shelf.NewItem{ID: id, ShelfID: id, TitleID: id, TitleName: " "})
			return e
		}(),
		func() error {
			_, e := s.AddItem(ctx, t1, "key-12345", shelf.NewItem{ID: id, ShelfID: id, TitleID: id, TitleName: "x", Priority: 6})
			return e
		}(),
		func() error {
			_, e := s.MarkWatched(ctx, t1, "key-12345", MarkWatched{ItemID: id, ExpectedVersion: 0})
			return e
		}(),
		func() error {
			_, e := s.CreateShelf(ctx, t1, "key-12345", shelf.NewShelf{ID: id, Name: "x", MaxPlanned: 101})
			return e
		}(),
	}
	for i, err := range bad {
		if !errors.Is(err, shelf.ErrInvalid) {
			t.Errorf("case %d: %v", i, err)
		}
	}
	if w.calls != 0 {
		t.Fatalf("storage called %d times", w.calls)
	}
	if r, err := s.MarkWatched(ctx, t1, "key-12345", MarkWatched{ItemID: id, ExpectedVersion: 1}); err != nil || r.Outcome != Done || w.calls != 1 {
		t.Fatal(r, err)
	}
}
