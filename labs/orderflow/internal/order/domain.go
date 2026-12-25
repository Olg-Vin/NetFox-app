// Package order — агрегат заказа.
package order

import (
	"errors"
	"math"
)

var ErrInvalid = errors.New("invalid order")

type Line struct {
	SKU       string `json:"sku"`
	Quantity  int64  `json:"quantity"`
	UnitCents int64  `json:"unit_cents"`
}

type Order struct {
	id      string
	status  string
	version int64
	lines   []Line
	total   int64
}

// New проверяет позиции и считает сумму на сервере: количество и цена
// положительные, SKU не повторяются, нет переполнения int64.
func New(id string, lines []Line) (Order, error) {
	if id == "" || len(id) > 80 || len(lines) == 0 {
		return Order{}, ErrInvalid
	}
	seen := map[string]bool{}
	var total int64
	for _, l := range lines {
		if l.SKU == "" || seen[l.SKU] || l.Quantity <= 0 || l.UnitCents <= 0 {
			return Order{}, ErrInvalid
		}
		seen[l.SKU] = true
		if l.Quantity > math.MaxInt64/l.UnitCents {
			return Order{}, ErrInvalid
		}
		sum := l.Quantity * l.UnitCents
		if total > math.MaxInt64-sum {
			return Order{}, ErrInvalid
		}
		total += sum
	}
	return Order{id: id, status: "PENDING", version: 1, lines: append([]Line(nil), lines...), total: total}, nil
}

func (o Order) ID() string        { return o.id }
func (o Order) Status() string    { return o.status }
func (o Order) Version() int64    { return o.version }
func (o Order) TotalCents() int64 { return o.total }
func (o Order) Lines() []Line     { return append([]Line(nil), o.lines...) }
