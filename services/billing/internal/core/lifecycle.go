package core

import (
	"errors"
	"fmt"
	"slices"

	"github.com/google/uuid"

	"plenka/kit/problem"
)

// Агрегат — заказ. Внутри одной транзакции меняются только его поля и право,
// которое он выдаёт; каталог, просмотр и лента заказов узнают о заказе из
// события и отстают.

// ErrBrokenOrder — заказ нарушает ограничения целостности: ошибка кода, а не
// зрителя.
var ErrBrokenOrder = errors.New("broken order")

// moves — все разрешённые переходы заказа. Чего здесь нет, того не бывает:
// например, из failed и refunded выхода нет, а refunded нельзя получить из
// completed, минуя refunding (сначала забрать право, потом вернуть деньги).
var moves = map[Status][]Status{
	Charging:  {Completed, Failed, Refunding, Refunded},
	Completed: {Refunding},
	Refunding: {Refunded},
}

// CanMove — разрешён ли переход.
func CanMove(from, to Status) bool { return slices.Contains(moves[from], to) }

// Move — ошибка bad_state, если переход запрещён. Подарок не возвращается:
// денег за него не списывали.
func (o Order) Move(to Status) error {
	if o.Kind == KindGift && to == Refunding {
		return problem.Conflict("gift_not_refundable", "Подарок не возвращается: денег за него не списывали")
	}
	if !CanMove(o.Status, to) {
		return problem.Conflict("bad_state", fmt.Sprintf("Заказ в статусе %s нельзя перевести в %s", o.Status, to))
	}
	return nil
}

// Validate — ограничения целостности заказа, которые видны без базы:
//
//  1. предмет покупки ровно один: у подписки — тариф, у фильма — тайтл;
//  2. сумма положительная, у подарка — ноль;
//  3. новый заказ начинается с charging, подарок — сразу completed.
//
// Те же 1 и 2 повторены CHECK в таблице orders: база держит их и для кода,
// который пошёл мимо домена.
func (o Order) Validate() error {
	plan, title := o.PlanID != "", o.TitleID != nil && *o.TitleID != uuid.Nil
	switch {
	case o.ID == uuid.Nil || o.UserID == uuid.Nil:
		return fmt.Errorf("%w: нет заказа или зрителя", ErrBrokenOrder)
	case o.Kind == KindSubscription && (!plan || title):
		return fmt.Errorf("%w: подписке нужен тариф и не нужен фильм", ErrBrokenOrder)
	case (o.Kind == KindPurchase || o.Kind == KindGift) && (plan || !title):
		return fmt.Errorf("%w: покупке нужен фильм и не нужен тариф", ErrBrokenOrder)
	case o.Kind != KindSubscription && o.Kind != KindPurchase && o.Kind != KindGift:
		return fmt.Errorf("%w: неизвестный вид %q", ErrBrokenOrder, o.Kind)
	case o.Kind == KindGift && (o.Amount != 0 || o.Status != Completed):
		return fmt.Errorf("%w: подарок бесплатный и сразу выдан", ErrBrokenOrder)
	case o.Kind != KindGift && (o.Amount <= 0 || o.Status != Charging):
		return fmt.Errorf("%w: сумма %d, статус %s", ErrBrokenOrder, o.Amount, o.Status)
	}
	return nil
}
