package outbox_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

	"plenka/kit/outbox"
)

// Регламент, шаг fix: тело события в карантине заменено исправленным,
// событие опубликовано, markPublished обнулил last_error в outbox, а журнал
// outbox_repairs по-прежнему хранит тикет, причину карантина и старое тело
// целиком (длиннее 1000 символов — без обрезки).
func TestFixKeepsOldBodyAfterPublish(t *testing.T) {
	db := fresh(t)
	ctx := context.Background()
	long := strings.Repeat("ошибка сериализации ", 200) // ~4000 символов
	err := pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		_, err := outbox.Put(ctx, tx, outbox.Event{Topic: "t", Source: "test", Type: "order.status_changed",
			Aggregate: "order-7", Revision: 1, Data: map[string]string{"note": long}})
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	broken := true
	p := &pub{fail: func(outbox.Message) error {
		if broken {
			return fmt.Errorf("%w: MESSAGE_TOO_LARGE", outbox.ErrFatal)
		}
		return nil
	}}
	r := &outbox.Relay{Pool: db, Pub: p, Log: quiet, Owner: "A"}
	_, _ = r.Once(ctx)
	id := scalar[string](t, db, `SELECT event_id::text FROM outbox WHERE quarantined_at IS NOT NULL`)
	oldBody := scalar[string](t, db, `SELECT body::text FROM outbox WHERE event_id = $1`, id)

	// Исправленный конверт: тот же id, данные без лишнего текста.
	var env map[string]any
	if err := json.Unmarshal([]byte(oldBody), &env); err != nil {
		t.Fatal(err)
	}
	data, _ := json.Marshal(map[string]string{"note": "ok"})
	env["data"] = data // []byte — в конверте base64, как у Put
	fixed, _ := json.Marshal(env)

	// Тело с чужим id не принимается, журнал пуст.
	env["id"] = "00000000-0000-4000-8000-000000000000"
	alien, _ := json.Marshal(env)
	if err := r.Resolve(ctx, outbox.Decision{EventID: id, Action: "fix", Ticket: "PLK-7", Body: alien}); !errors.Is(err, outbox.ErrNotQuarantined) {
		t.Fatalf("alien id: %v", err)
	}
	if n := scalar[int](t, db, `SELECT count(*) FROM outbox_repairs`); n != 0 {
		t.Fatalf("journal after rejected fix: %d", n)
	}

	if err := r.Resolve(ctx, outbox.Decision{EventID: id, Action: "fix", Ticket: "PLK-7", Body: fixed}); err != nil {
		t.Fatal(err)
	}
	broken = false
	if n, err := r.Once(ctx); n != 1 || err != nil {
		t.Fatalf("publish after fix: n=%d err=%v", n, err)
	}
	if len(p.got) != 1 || p.got[0].ID != id || !strings.Contains(p.vals[0], base64.StdEncoding.EncodeToString(data)) {
		t.Fatalf("published %v %v", p.got, p.vals)
	}
	var sent, lastErrNull bool
	if err := db.QueryRow(ctx, `SELECT sent_at IS NOT NULL, last_error IS NULL FROM outbox WHERE event_id = $1`, id).Scan(&sent, &lastErrNull); err != nil {
		t.Fatal(err)
	}
	var ticket, reason string
	var sameOld, sameNew bool
	var oldLen int
	if err := db.QueryRow(ctx, `SELECT ticket, reason, old_body = $2::jsonb, new_body = $3::jsonb, length(old_body::text)
		FROM outbox_repairs WHERE event_id = $1 AND action = 'fix'`, id, oldBody, string(fixed)).
		Scan(&ticket, &reason, &sameOld, &sameNew, &oldLen); err != nil {
		t.Fatal(err)
	}
	t.Logf("outbox после отправки: sent=%v, last_error IS NULL=%v\noutbox_repairs: ticket=%s, reason=%q\nold_body: %d симв., совпадает со старым телом: %v; new_body совпадает: %v",
		sent, lastErrNull, ticket, reason, oldLen, sameOld, sameNew)
	if !sent || !lastErrNull || ticket != "PLK-7" || !strings.Contains(reason, "MESSAGE_TOO_LARGE") || !sameOld || !sameNew || oldLen <= 1000 {
		t.Fatal("fix journal lost data")
	}

	// Повторное решение по уже отправленной записи невозможно.
	if err := r.Resolve(ctx, outbox.Decision{EventID: id, Action: "replay", Ticket: "PLK-8"}); !errors.Is(err, outbox.ErrNotQuarantined) {
		t.Fatalf("resolve sent event: %v", err)
	}
}

// Шаги replay и skip: replay возвращает запись в очередь, skip закрывает её
// без отправки и отпускает следующие версии агрегата. Оба решения в журнале.
func TestReplayAndSkipAreJournaled(t *testing.T) {
	db := fresh(t)
	put(t, db, "order-1", 1)
	put(t, db, "order-2", 1)
	put(t, db, "order-2", 2)
	ctx := context.Background()
	broken := true
	p := &pub{fail: func(outbox.Message) error {
		if broken {
			return fmt.Errorf("%w: TOPIC_AUTHORIZATION_FAILED", outbox.ErrFatal)
		}
		return nil
	}}
	r := &outbox.Relay{Pool: db, Pub: p, Log: quiet, Owner: "A"}
	_, _ = r.Once(ctx)
	id1 := scalar[string](t, db, `SELECT event_id::text FROM outbox WHERE aggregate_id = 'order-1'`)
	id2 := scalar[string](t, db, `SELECT event_id::text FROM outbox WHERE aggregate_id = 'order-2' AND aggregate_version = 1`)
	broken = false
	if err := r.Resolve(ctx, outbox.Decision{EventID: id1, Action: "replay", Ticket: "PLK-1"}); err != nil {
		t.Fatal(err)
	}
	if err := r.Resolve(ctx, outbox.Decision{EventID: id2, Action: "skip", Ticket: "PLK-2"}); err != nil {
		t.Fatal(err)
	}
	for {
		if n, err := r.Once(ctx); err != nil {
			t.Fatal(err)
		} else if n == 0 {
			break
		}
	}
	var got []string
	for _, s := range p.got {
		got = append(got, s.Key+"/"+s.Type)
	}
	t.Logf("опубликовано: %v\nжурнал:\n%s", got,
		scalar[string](t, db, `SELECT string_agg(action || ' ' || ticket || ': ' || reason, E'\n' ORDER BY id) FROM outbox_repairs`))
	if fmt.Sprint(got) != "[order-1/v1 order-2/v2]" {
		t.Fatalf("published %v", got)
	}
	if e := scalar[string](t, db, `SELECT last_error FROM outbox WHERE event_id = $1`, id2); e != "skip: PLK-2" {
		t.Fatalf("skip last_error %q", e)
	}
	if n := scalar[int](t, db, `SELECT count(*) FROM outbox_repairs WHERE reason LIKE '%TOPIC_AUTHORIZATION_FAILED%'`); n != 2 {
		t.Fatalf("journal rows %d", n)
	}
}
