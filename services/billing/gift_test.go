package billing_test

// ПКП-6: команда «подарить фильм» через Kafka — inbox с хешем тела, эффект
// и событие одной транзакцией, явный отказ в топик результатов.

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"plenka/billing/internal/core"
	"plenka/billing/internal/usecase"
	"plenka/contracts/events"
	"plenka/kit/bus"
	"plenka/kit/inbox"
	"plenka/kit/problem"
)

func giftRecord(t *testing.T, id string, user, title, reason string, offset int64) usecase.CommandRecord {
	t.Helper()
	payload, _ := json.Marshal(events.GiftGrant{UserID: user, TitleID: title, Reason: reason})
	raw, _ := json.Marshal(events.Command{CommandID: id, CommandType: events.CmdGrantGift, CommandVer: 1,
		AggregateID: user, CorrelationID: "support-1", IssuedAt: time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC), Payload: payload})
	cmd, err := usecase.ParseCommand(raw)
	if err != nil {
		t.Fatal(err)
	}
	return usecase.CommandRecord{Pos: inbox.Position{Topic: events.TopicBillingCommands, Partition: 1, Offset: offset}, Raw: raw, Command: cmd}
}

type giftCounts struct{ Inbox, Orders, Purchases, OrderEvents, Results int }

func (e *env) giftCounts(t *testing.T, user uuid.UUID) giftCounts {
	t.Helper()
	var c giftCounts
	ctx := context.Background()
	err := pgx.BeginFunc(ctx, e.owner, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT set_config('plenka.relay','on',true)`); err != nil {
			return err
		}
		return tx.QueryRow(ctx, `SELECT
			(SELECT count(*) FROM command_inbox),
			(SELECT count(*) FROM orders WHERE user_id=$1 AND kind='gift'),
			(SELECT count(*) FROM purchases WHERE user_id=$1),
			(SELECT count(*) FROM outbox WHERE topic=$2 AND body->>'type'='order.status_changed'),
			(SELECT count(*) FROM outbox WHERE topic=$3)`, user, events.TopicOrders, events.TopicGiftResults).
			Scan(&c.Inbox, &c.Orders, &c.Purchases, &c.OrderEvents, &c.Results)
	})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// Успех и повторная доставка: одна отметка inbox, один заказ-подарок, одно
// право на просмотр, одно событие — сколько бы раз команда ни пришла.
func TestGiftCommandAtomicAndRedelivered(t *testing.T) {
	e := setup(t)
	g := &usecase.Gifts{Store: e.store}
	ctx := context.Background()
	u := uuid.New()
	rec := giftRecord(t, "cmd-gift-1", u.String(), e.film.String(), "обращение 1042", 7)
	out, err := g.Handle(ctx, rec)
	if err != nil || out.OrderID == "" || out.Duplicate {
		t.Fatalf("first delivery: %+v %v", out, err)
	}
	first := e.giftCounts(t, u)
	t.Logf("после первой доставки: %+v", first)
	for off := int64(8); off <= 9; off++ {
		rec.Pos.Offset = off // повтор приходит под другим смещением
		again, err := g.Handle(ctx, rec)
		if err != nil || !again.Duplicate || again.OrderID != "" {
			t.Fatalf("redelivery at offset %d: %+v %v", off, again, err)
		}
	}
	after := e.giftCounts(t, u)
	t.Logf("после двух повторов: %+v", after)
	if first != (giftCounts{1, 1, 1, 1, 0}) || after != first {
		t.Fatalf("counts first=%+v after=%+v", first, after)
	}
	var offset int64
	if err := e.owner.QueryRow(ctx, `SELECT offset_id FROM command_inbox WHERE message_id='cmd-gift-1'`).Scan(&offset); err != nil || offset != 7 {
		t.Fatalf("inbox keeps first position: %d %v", offset, err)
	}
	d, _, _, _, _, _ := e.account.Check(ctx, u, e.film)
	if !d.Allowed || d.Via != "purchase" {
		t.Fatalf("gift opens the film: %+v", d)
	}
	ev := e.events(t, uuid.MustParse(out.OrderID))
	if len(ev) != 1 || ev[0].Status != "completed" || ev[0].Topic != events.TopicOrders {
		t.Fatalf("event %+v", ev)
	}
	var causation string
	_ = pgx.BeginFunc(ctx, e.owner, func(tx pgx.Tx) error {
		_, _ = tx.Exec(ctx, `SELECT set_config('plenka.relay','on',true)`)
		return tx.QueryRow(ctx, `SELECT body->>'causation_id' FROM outbox WHERE msg_key=$1`, out.OrderID).Scan(&causation)
	})
	if causation != "cmd-gift-1" {
		t.Fatalf("causation_id=%q", causation)
	}
}

// Тот же command_id с другим телом — нарушение контракта: ошибка Permanent
// (запись уйдёт в DLQ), ничего не записано.
func TestGiftCommandIDReusedWithOtherPayload(t *testing.T) {
	e := setup(t)
	g := &usecase.Gifts{Store: e.store}
	ctx := context.Background()
	u := uuid.New()
	if _, err := g.Handle(ctx, giftRecord(t, "cmd-gift-2", u.String(), e.film.String(), "обращение 1", 1)); err != nil {
		t.Fatal(err)
	}
	before := e.giftCounts(t, u)
	_, err := g.Handle(ctx, giftRecord(t, "cmd-gift-2", u.String(), e.film.String(), "обращение 2", 2))
	t.Logf("тот же id, другое тело: %v", err)
	if !errors.Is(err, inbox.ErrMessageIDReused) || !bus.IsPermanent(err) {
		t.Fatalf("want permanent ErrMessageIDReused, got %v", err)
	}
	if after := e.giftCounts(t, u); after != before {
		t.Fatalf("nothing must change: %+v -> %+v", before, after)
	}
}

// Две РАЗНЫЕ команды на один подарок (поддержка нажала дважды): inbox их не
// различит, вторую отсекает состояние — фильм уже у зрителя. Отказ — явный
// результат в billing.gift-results.v1 с ключом command_id.
func TestTwoCommandsSameGiftSecondRejected(t *testing.T) {
	e := setup(t)
	g := &usecase.Gifts{Store: e.store}
	ctx := context.Background()
	u := uuid.New()
	a, err := g.Handle(ctx, giftRecord(t, "cmd-click-1", u.String(), e.film.String(), "обращение 77", 1))
	if err != nil || a.OrderID == "" {
		t.Fatal(a, err)
	}
	b, err := g.Handle(ctx, giftRecord(t, "cmd-click-2", u.String(), e.film.String(), "обращение 77", 2))
	if err != nil || b.Rejected != "already_owned" {
		t.Fatalf("second click: %+v %v", b, err)
	}
	c := e.giftCounts(t, u)
	t.Logf("две команды на один подарок: %+v, отказ=%s", c, b.Rejected)
	if c != (giftCounts{2, 1, 1, 1, 1}) {
		t.Fatalf("counts %+v", c)
	}
	var key, reason, typ string
	_ = pgx.BeginFunc(ctx, e.owner, func(tx pgx.Tx) error {
		_, _ = tx.Exec(ctx, `SELECT set_config('plenka.relay','on',true)`)
		var data []byte
		err := tx.QueryRow(ctx, `SELECT msg_key, event_type, convert_from(decode(body->>'data','base64'),'UTF8')::jsonb->>'reason'
			FROM outbox WHERE topic=$1`, events.TopicGiftResults).Scan(&key, &typ, &data)
		reason = string(data)
		return err
	})
	if key != "cmd-click-2" || typ != events.GiftRejected || reason != "already_owned" {
		t.Fatalf("result key=%s type=%s reason=%s", key, typ, reason)
	}
}

// Отказы по правилу: сериал не дарится, неизвестный фильм, негодное тело.
// Заказов нет, у каждого отказа — своя отметка inbox и свой результат.
func TestGiftRejections(t *testing.T) {
	e := setup(t)
	g := &usecase.Gifts{Store: e.store}
	ctx := context.Background()
	u := uuid.New()
	cases := []struct{ id, title, user, want string }{
		{"cmd-series", e.series.String(), u.String(), "not_for_sale"},
		{"cmd-unknown", uuid.NewString(), u.String(), "title_not_found"},
		{"cmd-bad-user", e.film.String(), "abc", "invalid_command"},
	}
	for i, c := range cases {
		out, err := g.Handle(ctx, giftRecord(t, c.id, c.user, c.title, "x", int64(i)))
		t.Logf("%s → %+v", c.id, out)
		if err != nil || out.Rejected != c.want {
			t.Fatalf("%s: %+v %v", c.id, out, err)
		}
	}
	if c := e.giftCounts(t, u); c != (giftCounts{3, 0, 0, 0, 3}) {
		t.Fatalf("counts %+v", c)
	}
	// Конверт без command_id или не JSON — poison: в DLQ, до базы не доходит.
	for _, raw := range []string{`{gift`, `{"command_type":"gift.grant","command_version":1}`, `{"command_id":"x","command_type":"gift.revoke","command_version":1}`} {
		if _, err := usecase.ParseCommand([]byte(raw)); !bus.IsPermanent(err) {
			t.Fatalf("%s: %v", raw, err)
		}
	}
}

// Сбой при записи события откатывает всё, включая отметку inbox: повтор
// команды после устранения сбоя выполняется как первый.
func TestGiftRolledBackWhenOutboxFails(t *testing.T) {
	e := setup(t)
	g := &usecase.Gifts{Store: e.store}
	ctx := context.Background()
	for _, q := range []string{
		`CREATE FUNCTION outbox_down() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'outbox is down'; END $$`,
		`CREATE TRIGGER outbox_down BEFORE INSERT ON outbox FOR EACH ROW EXECUTE FUNCTION outbox_down()`,
	} {
		if _, err := e.owner.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	u := uuid.New()
	rec := giftRecord(t, "cmd-rollback", u.String(), e.film.String(), "x", 3)
	if _, err := g.Handle(ctx, rec); err == nil || !strings.Contains(err.Error(), "outbox is down") || bus.IsPermanent(err) {
		t.Fatalf("want transient failure, got %v", err)
	}
	if c := e.giftCounts(t, u); c != (giftCounts{}) {
		t.Fatalf("after rollback %+v", c)
	}
	if _, err := e.owner.Exec(ctx, `DROP TRIGGER outbox_down ON outbox`); err != nil {
		t.Fatal(err)
	}
	out, err := g.Handle(ctx, rec)
	if err != nil || out.Duplicate || out.OrderID == "" {
		t.Fatalf("retry after repair: %+v %v", out, err)
	}
}

// Одна команда у четырёх обработчиков одновременно (ребаланс): один эффект.
func TestGiftConcurrentDeliveryOneEffect(t *testing.T) {
	e := setup(t)
	g := &usecase.Gifts{Store: e.store}
	u := uuid.New()
	rec := giftRecord(t, "cmd-race", u.String(), e.film.String(), "x", 1)
	var wg sync.WaitGroup
	var mu sync.Mutex
	var granted, dups int
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			out, err := g.Handle(context.Background(), rec)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				t.Error(err)
			} else if out.Duplicate {
				dups++
			} else if out.OrderID != "" {
				granted++
			}
		}()
	}
	wg.Wait()
	t.Logf("четыре одновременные доставки: выдано %d, повторов %d", granted, dups)
	if granted != 1 || dups != 3 {
		t.Fatalf("granted=%d dups=%d", granted, dups)
	}
	if c := e.giftCounts(t, u); c != (giftCounts{1, 1, 1, 1, 0}) {
		t.Fatalf("counts %+v", c)
	}
}

// Подарок не возвращается: денег не было, возвращать нечего.
func TestGiftIsNotRefundable(t *testing.T) {
	e := setup(t)
	g := &usecase.Gifts{Store: e.store}
	u := uuid.New()
	out, err := g.Handle(context.Background(), giftRecord(t, "cmd-refund", u.String(), e.film.String(), "x", 1))
	if err != nil {
		t.Fatal(err)
	}
	_, err = e.saga.Refund(admin(), uuid.MustParse(out.OrderID), "")
	if !problem.Is(err, "gift_not_refundable") {
		t.Fatalf("refund of a gift: %v", err)
	}
	// И купить подаренный фильм нельзя.
	if _, _, err := e.buy(u, okCard, "k-after-gift"); !problem.Is(err, "already_owned") {
		t.Fatalf("buy after gift: %v", err)
	}
	var kind core.Kind
	if err := e.owner.QueryRow(context.Background(), `SELECT kind FROM orders WHERE id=$1`, out.OrderID).Scan(&kind); err != nil || kind != core.KindGift {
		t.Fatal(kind, err)
	}
}
