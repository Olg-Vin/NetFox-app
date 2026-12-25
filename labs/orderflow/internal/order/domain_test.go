package order

import (
	"math"
	"testing"
)

func TestNewValidatesAndTotals(t *testing.T) {
	o, err := New("ord-1", []Line{{"A", 2, 2500}, {"B", 1, 100}})
	if err != nil || o.TotalCents() != 5100 || o.Status() != "PENDING" || o.Version() != 1 {
		t.Fatalf("%+v %v", o, err)
	}
	bad := [][]Line{
		nil,
		{{"A", 0, 1}},
		{{"A", 1, -1}},
		{{"A", 1, 1}, {"A", 1, 1}},
		{{"A", math.MaxInt64, 2}},
		{{"A", 1, math.MaxInt64}, {"B", 1, 1}},
	}
	for i, l := range bad {
		if _, err := New("ord", l); err == nil {
			t.Fatalf("case %d must fail", i)
		}
	}
}
