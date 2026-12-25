// Package query — прикладной слой чтения. Не воссоздаёт доменные объекты
// записи и не проверяет бизнес-правила: только отдаёт витрину.
package query

import (
	"context"
	"errors"

	"github.com/google/uuid"
)

var (
	ErrNotFound = errors.New("item view not found")
	ErrInvalid  = errors.New("invalid query")
)

// Card — карточка пункта полки (DTO чтения, не агрегат записи).
type Card struct {
	ItemID    uuid.UUID `json:"item_id"`
	ShelfID   uuid.UUID `json:"shelf_id"`
	TitleID   uuid.UUID `json:"title_id"`
	TitleName string    `json:"title_name"`
	Status    string    `json:"status"`
	Priority  int16     `json:"priority"`
	Version   int64     `json:"version"`
}

// Page — страница списка с курсором.
type Page struct {
	Items      []Card `json:"items"`
	NextAfter  string `json:"next_after,omitempty"`
	Projection string `json:"projection"` // активное поколение витрины
}

// Summary — сводка полки. HasOpen (РХД-06, вариант Б) считается в Go по уже
// прочитанному Planned, без второго запроса.
type Summary struct {
	Planned int64 `json:"planned"`
	Watched int64 `json:"watched"`
	HasOpen bool  `json:"has_open"`
}

// Reader — порт витрины чтения.
type Reader interface {
	Find(ctx context.Context, tenant, item uuid.UUID) (Card, error)
	List(ctx context.Context, tenant, shelf uuid.UUID, status string, after uuid.UUID, limit int) (Page, error)
	Counts(ctx context.Context, tenant, shelf uuid.UUID) (planned, watched int64, err error)
}

// NotReady — витрина ещё не догнала нужную версию (ПКП-7). Поля, а не
// текст: HTTP-адаптер кладёт их в ответ, тесты проверяют числа.
type NotReady struct{ Current, Required int64 }

func (e *NotReady) Error() string { return "projection_not_ready" }

const (
	DefaultLimit = 20
	MaxLimit     = 100
)

type Service struct{ Reader Reader }

// Get — карточка. min = 0 — без требования к версии: то, что лежит в
// витрине сейчас. min > 0 — карточка не старее min (read-your-own-writes):
// витрина отстаёт — NotReady, карточки ещё нет — NotReady с Current = 0.
// Ошибка базы пробрасывается как есть: авария не маскируется под отставание.
func (s Service) Get(ctx context.Context, tenant, item uuid.UUID, min int64) (Card, error) {
	if tenant == uuid.Nil || item == uuid.Nil || min < 0 {
		return Card{}, ErrInvalid
	}
	c, err := s.Reader.Find(ctx, tenant, item)
	if errors.Is(err, ErrNotFound) && min > 0 {
		return Card{}, &NotReady{Required: min}
	}
	if err != nil {
		return Card{}, err
	}
	if c.Version < min {
		return Card{}, &NotReady{Current: c.Version, Required: min}
	}
	return c, nil
}

func (s Service) List(ctx context.Context, tenant, shelf uuid.UUID, status string, after uuid.UUID, limit int) (Page, error) {
	if tenant == uuid.Nil || shelf == uuid.Nil || limit < 1 || limit > MaxLimit ||
		(status != "" && status != "planned" && status != "watched") {
		return Page{}, ErrInvalid
	}
	return s.Reader.List(ctx, tenant, shelf, status, after, limit)
}

func (s Service) Summary(ctx context.Context, tenant, shelf uuid.UUID) (Summary, error) {
	if tenant == uuid.Nil || shelf == uuid.Nil {
		return Summary{}, ErrInvalid
	}
	planned, watched, err := s.Reader.Counts(ctx, tenant, shelf)
	if err != nil {
		return Summary{}, err
	}
	return Summary{Planned: planned, Watched: watched, HasOpen: planned > 0}, nil
}
