package outbox_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"github.com/jackc/pgx/v5"

	"plenka/contracts/events"
	"plenka/kit/outbox"
	"plenka/kit/pgtest"
)

// cutPub — брокер, которого застала остановка: ждёт отмены и отвечает так,
// как решит answer (err — ответа нет, delivered — запись при этом дошла).
type cutPub struct {
	started chan struct{}
	once    sync.Once
	got     []outbox.Message
	answer  func(i int) (delivered bool, err error)
}

func (p *cutPub) Publish(ctx context.Context, msgs []outbox.Message) []error {
	p.once.Do(func() { close(p.started) })
	<-ctx.Done()
	errs := make([]error, len(msgs))
	for i, m := range msgs {
		delivered, err := p.answer(i)
		if delivered {
			p.got = append(p.got, m)
		}
		errs[i] = err
	}
	return errs
}

var errNoAnswer = errors.New("no answer from broker")

// stopDuringPublish запускает ретранслятор и останавливает его посреди отправки.
func stopDuringPublish(t *testing.T, r *outbox.Relay, p *cutPub) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	finished := make(chan struct{})
	go func() { r.Run(ctx); close(finished) }()
	select {
	case <-p.started:
	case <-time.After(5 * time.Second):
		t.Fatal("публикация не началась")
	}
	cancel()
	select {
	case <-finished:
	case <-time.After(5 * time.Second):
		t.Fatal("ретранслятор не остановился")
	}
}

// Остановка посреди отправки: следующий экземпляр забирает события сразу, а не
// через срок аренды. Чужую аренду остановка не трогает.
func TestStopReleasesOwnLeases(t *testing.T) {
	db := fresh(t)
	ctx := context.Background()
	add(t, db, 4)
	if _, err := db.Exec(ctx, `UPDATE outbox SET lease_owner = 'other', lease_until = clock_timestamp() + interval '1 hour' WHERE seq = 4`); err != nil {
		t.Fatal(err)
	}
	stuck := &cutPub{started: make(chan struct{}), answer: func(int) (bool, error) { return false, errNoAnswer }}
	stopDuringPublish(t, &outbox.Relay{Pool: db, Pub: stuck, Log: quiet, Owner: "A"}, stuck)

	if n := scalar[int](t, db, `SELECT count(*) FROM outbox WHERE lease_owner = 'A'`); n != 0 {
		t.Fatalf("после остановки в аренде осталось %d", n)
	}
	if o := scalar[string](t, db, `SELECT lease_owner FROM outbox WHERE seq = 4`); o != "other" {
		t.Fatalf("чужая аренда снята: %q", o)
	}
	p := &pub{}
	n, err := (&outbox.Relay{Pool: db, Pub: p, Log: quiet, Owner: "B"}).Once(ctx)
	if err != nil || n != 3 || len(p.keys()) != 3 {
		t.Fatalf("новый экземпляр сразу после остановки: взял %d, отправил %d, err %v; ждали 3", n, len(p.keys()), err)
	}
}

// Гонка «отправлено, но не отмечено»: на первую запись брокер ответил, вторую
// принял, но ответить не успел, третья не дошла. Первая отмечена и больше не
// уходит, вторая уходит повторно с тем же id, получатель применяет её один раз.
func TestStopBetweenSendAndMark(t *testing.T) {
	db := pgtest.Fresh(t, "outbox_test", fstest.MapFS{"001.sql": {Data: []byte(outbox.Schema + outbox.InboxSchema)}})
	ctx := context.Background()
	add(t, db, 3)
	cut := &cutPub{started: make(chan struct{}), answer: func(i int) (bool, error) {
		return i < 2, []error{nil, errNoAnswer, errNoAnswer}[i]
	}}
	stopDuringPublish(t, &outbox.Relay{Pool: db, Pub: cut, Log: quiet, Owner: "A"}, cut)

	if n := scalar[int](t, db, `SELECT count(*) FROM outbox WHERE sent_at IS NOT NULL`); n != 1 {
		t.Fatalf("отмечено отправленными %d, ждали 1: ответ брокера пришёл до остановки", n)
	}
	p := &pub{}
	if n, err := (&outbox.Relay{Pool: db, Pub: p, Log: quiet, Owner: "B"}).Once(ctx); err != nil || n != 2 {
		t.Fatalf("после остановки взято %d, err %v; ждали 2", n, err)
	}
	if p.got[0].ID != cut.got[1].ID {
		t.Fatal("повтор ушёл с другим id: получатель примет его за новое событие")
	}
	applied := 0
	bodies := []string{string(cut.got[0].Value), string(cut.got[1].Value)}
	for _, b := range append(bodies, p.vals...) {
		var env events.Envelope
		if err := json.Unmarshal([]byte(b), &env); err != nil {
			t.Fatal(err)
		}
		if err := pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
			seen, err := outbox.Seen(ctx, tx, env)
			if err == nil && !seen {
				applied++
			}
			return err
		}); err != nil {
			t.Fatal(err)
		}
	}
	if applied != 3 {
		t.Fatalf("получатель применил %d событий из 4 доставок, ждали 3", applied)
	}
}
