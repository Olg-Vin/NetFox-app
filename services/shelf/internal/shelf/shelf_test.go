package shelf

import (
	"errors"
	"strings"
	"testing"

	"github.com/google/uuid"
)

// Правила полки без базы: лимит и состав команд.
func TestShelfRules(t *testing.T) {
	if err := CanAdd(4, 5); err != nil {
		t.Errorf("4 из 5: %v", err)
	}
	for _, planned := range []int{5, 6} {
		if err := CanAdd(planned, 5); !errors.Is(err, ErrPlannedLimit) {
			t.Errorf("%d из 5: %v", planned, err)
		}
	}
	s := NewShelf{ID: uuid.New(), Name: "  Немое кино  "}
	if err := s.Validate(); err != nil || s.MaxPlanned != DefaultMaxPlanned || s.Name != "Немое кино" {
		t.Errorf("полка по умолчанию: %+v %v", s, err)
	}
	for _, bad := range []NewShelf{{Name: "x"}, {ID: uuid.New()}, {ID: uuid.New(), Name: strings.Repeat("я", 81)},
		{ID: uuid.New(), Name: "x", MaxPlanned: 101}, {ID: uuid.New(), Name: "x", MaxPlanned: -1}} {
		if err := bad.Validate(); !errors.Is(err, ErrInvalid) {
			t.Errorf("%+v: %v", bad, err)
		}
	}
}
