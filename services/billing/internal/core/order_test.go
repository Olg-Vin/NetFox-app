package core

// Ограничения целостности и переходы заказа без базы, HTTP и Kafka.

import (
	"errors"
	"testing"

	"github.com/google/uuid"

	"plenka/kit/problem"
)

func newPurchase() Order {
	film := uuid.New()
	return Order{ID: uuid.New(), UserID: uuid.New(), Kind: KindPurchase, TitleID: &film, Amount: 29900, Status: Charging}
}

func TestOrderInvariants(t *testing.T) {
	film := uuid.New()
	for _, c := range []struct {
		name   string
		change func(*Order)
		ok     bool
	}{
		{"покупка фильма", func(*Order) {}, true},
		{"подписка", func(o *Order) { o.Kind, o.PlanID, o.TitleID = KindSubscription, "month", nil }, true},
		{"подарок", func(o *Order) { o.Kind, o.Amount, o.Status = KindGift, 0, Completed }, true},
		{"покупка без фильма", func(o *Order) { o.TitleID = nil }, false},
		{"и фильм, и тариф", func(o *Order) { o.PlanID = "month" }, false},
		{"подписка с фильмом", func(o *Order) { o.Kind, o.PlanID, o.TitleID = KindSubscription, "month", &film }, false},
		{"нулевая сумма", func(o *Order) { o.Amount = 0 }, false},
		{"отрицательная сумма", func(o *Order) { o.Amount = -1 }, false},
		{"платный подарок", func(o *Order) { o.Kind, o.Status = KindGift, Completed }, false},
		{"новый заказ сразу оплачен", func(o *Order) { o.Status = Completed }, false},
		{"без зрителя", func(o *Order) { o.UserID = uuid.Nil }, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			o := newPurchase()
			c.change(&o)
			err := o.Validate()
			if c.ok != (err == nil) || (err != nil && !errors.Is(err, ErrBrokenOrder)) {
				t.Fatalf("ok=%v, err=%v", c.ok, err)
			}
		})
	}
}

// Полная таблица 5×5: разрешены ровно шесть переходов, остальные 19 — нет.
func TestOrderMoves(t *testing.T) {
	all := []Status{Charging, Failed, Completed, Refunding, Refunded}
	want := map[[2]Status]bool{
		{Charging, Completed}: true, {Charging, Failed}: true, {Charging, Refunding}: true, {Charging, Refunded}: true,
		{Completed, Refunding}: true, {Refunding, Refunded}: true,
	}
	for _, from := range all {
		for _, to := range all {
			o := newPurchase()
			o.Status = from
			err := o.Move(to)
			if want[[2]Status{from, to}] != (err == nil) {
				t.Errorf("%s → %s: %v", from, to, err)
			}
			if err != nil && !problem.Is(err, "bad_state") {
				t.Errorf("%s → %s: код %v", from, to, err)
			}
		}
	}
	gift := newPurchase()
	gift.Kind, gift.Status = KindGift, Completed
	if err := gift.Move(Refunding); !problem.Is(err, "gift_not_refundable") {
		t.Errorf("подарок: %v", err)
	}
}
