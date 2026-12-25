// Package shelf — доменная модель записи «Полок» зрителя (РХД-06, ПКП-7).
//
// Полка — подборка фильмов, которую зритель собирает «на вечер»: «Немое
// кино на выходные», «Посмотреть с мамой». На полке фильм сначала
// запланирован (planned), потом отмечен просмотренным (watched).
//
// Инварианты живут только здесь и в транзакции сервиса команд:
//   - на полке не больше MaxPlanned запланированных фильмов;
//   - один фильм на одной полке — один раз;
//   - отметить просмотренным можно только запланированный пункт и только
//     той версии, которую видел клиент (оптимистическая блокировка).
//
// Сторона чтения эти правила не проверяет: она применяет уже случившиеся
// факты из событий.
package shelf

import (
	"errors"
	"strings"
	"unicode/utf8"

	"github.com/google/uuid"
)

var (
	ErrInvalid        = errors.New("invalid command")
	ErrNotFound       = errors.New("not found")
	ErrPlannedLimit   = errors.New("planned limit reached")
	ErrAlreadyOnShelf = errors.New("title already on shelf")
	ErrStaleVersion   = errors.New("item is not planned or version is stale")
)

const (
	Planned = "planned"
	Watched = "watched"
	// DefaultMaxPlanned — лимит запланированного на полке по умолчанию.
	DefaultMaxPlanned = 5
)

// NewShelf — проверка команды создания полки.
type NewShelf struct {
	ID         uuid.UUID
	Name       string
	MaxPlanned int
}

func (s *NewShelf) Validate() error {
	s.Name = strings.TrimSpace(s.Name)
	if s.ID == uuid.Nil || s.Name == "" || utf8.RuneCountInString(s.Name) > 80 {
		return ErrInvalid
	}
	if s.MaxPlanned == 0 {
		s.MaxPlanned = DefaultMaxPlanned
	}
	if s.MaxPlanned < 1 || s.MaxPlanned > 100 {
		return ErrInvalid
	}
	return nil
}

// NewItem — фильм, который зритель кладёт на полку.
type NewItem struct {
	ID        uuid.UUID
	ShelfID   uuid.UUID
	TitleID   uuid.UUID
	TitleName string
	Priority  int // 1 — смотреть первым … 5; 0 — не задан
}

func (i *NewItem) Validate() error {
	i.TitleName = strings.TrimSpace(i.TitleName)
	if i.ID == uuid.Nil || i.ShelfID == uuid.Nil || i.TitleID == uuid.Nil ||
		i.TitleName == "" || utf8.RuneCountInString(i.TitleName) > 200 || i.Priority < 0 || i.Priority > 5 {
		return ErrInvalid
	}
	return nil
}

// CanAdd — правило лимита: решение принимается по числу запланированных,
// прочитанному внутри той же транзакции, что и вставка.
func CanAdd(planned, maxPlanned int) error {
	if planned >= maxPlanned {
		return ErrPlannedLimit
	}
	return nil
}
