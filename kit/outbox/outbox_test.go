package outbox_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"plenka/kit/outbox"
	"plenka/kit/pgtest"
)

type sent struct{ ID, Key, Type string }

type pub struct {
	mu   sync.Mutex
	got  []sent
	vals []string // тела опубликованных сообщений
	fail func(m outbox.Message) error // nil — всё принято
}

func (p *pub) Publish(_ context.Context, msgs []outbox.Message) []error {
	p.mu.Lock()
	defer p.mu.Unlock()
	errs := make([]error, len(msgs))
	for i, m := range msgs {
		if p.fail != nil {
			if err := p.fail(m); err != nil {
				errs[i] = err
				continue
			}
		}
		p.got = append(p.got, sent{m.ID, m.Key, m.Headers["message-type"]})
		p.vals = append(p.vals, string(m.Value))
	}
	return errs
}

func (p *pub) keys() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []string
	for _, s := range p.got {
		out = append(out, s.Key)
	}
	return out
}

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

func fresh(t *testing.T) *pgxpool.Pool {
	return pgtest.Fresh(t, "outbox_test", fstest.MapFS{"001.sql": {Data: []byte(outbox.Schema + outbox.RepairSchema)}})
}

// put кладёт событие version агрегата agg отдельной транзакцией.
func put(t *testing.T, db *pgxpool.Pool, agg string, version int64) {
	t.Helper()
	ctx := context.Background()
	err := pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		_, err := outbox.Put(ctx, tx, outbox.Event{Topic: "t", Source: "test", Type: fmt.Sprintf("v%d", version),
			Aggregate: agg, Revision: version, Data: map[string]int64{"v": version}})
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
}

func add(t *testing.T, db *pgxpool.Pool, n int) {
	for i := 0; i < n; i++ {
		put(t, db, string(rune('a'+i%26)), int64(i))
	}
}

func scalar[T any](t *testing.T, db *pgxpool.Pool, q string, args ...any) T {
	t.Helper()
	var v T
	if err := db.QueryRow(context.Background(), q, args...).Scan(&v); err != nil {
		t.Fatal(err)
	}
	return v
}

// Ретранслятор «упал» после того, как взял записи в аренду: пока аренда не
// истекла, другой экземпляр их не трогает; после — забирает и доставляет.
func TestLeaseExpiryRedelivers(t *testing.T) {
	db := fresh(t)
	add(t, db, 3)
	ctx := context.Background()

	// A взял аренду и «завис»: публикация не вернулась до конца аренды.
	stuck := &pub{fail: func(outbox.Message) error { return errors.New("broker down") }}
	a := &outbox.Relay{Pool: db, Pub: stuck, Log: quiet, Owner: "A", Lease: 300 * time.Millisecond, MaxBackoff: time.Hour}
	if n, err := a.Once(ctx); n != 3 || err == nil {
		t.Fatalf("A fails to publish: n=%d err=%v", n, err)
	}
	healthy := &pub{}
	b := &outbox.Relay{Pool: db, Pub: healthy, Log: quiet, Owner: "B", Lease: time.Second}
	if n, _ := b.Once(ctx); n != 0 {
		t.Fatal("B must not take records that wait for their backoff")
	}
	// Срок следующей попытки наступает — B забирает.
	if _, err := db.Exec(ctx, `UPDATE outbox SET next_attempt_at = now()`); err != nil {
		t.Fatal(err)
	}
	if n, err := b.Once(ctx); n != 3 || err != nil {
		t.Fatalf("after backoff B delivers: n=%d err=%v", n, err)
	}
	if got := scalar[int](t, db, `SELECT count(*) FROM outbox WHERE sent_at IS NULL`); got != 0 {
		t.Fatalf("pending=%d", got)
	}
	if got := scalar[int](t, db, `SELECT max(attempts) FROM outbox`); got != 2 {
		t.Fatalf("attempts=%d", got)
	}
	if k := healthy.keys(); k[0] != "a" || k[2] != "c" {
		t.Fatalf("order by seq: %v", k)
	}
}

// Два экземпляра параллельно: каждое событие доставлено ровно одним.
func TestConcurrentRelaysDoNotDuplicate(t *testing.T) {
	db := fresh(t)
	add(t, db, 200)
	p := &pub{}
	var wg sync.WaitGroup
	for _, owner := range []string{"A", "B", "C"} {
		wg.Add(1)
		go func(o string) {
			defer wg.Done()
			r := &outbox.Relay{Pool: db, Pub: p, Log: quiet, Owner: o, Batch: 17}
			for {
				n, err := r.Once(context.Background())
				if err != nil {
					t.Error(err)
					return
				}
				if n == 0 && scalar[int](t, db, `SELECT count(*) FROM outbox WHERE sent_at IS NULL`) == 0 {
					return
				}
			}
		}(owner)
	}
	wg.Wait()
	if len(p.got) != 200 {
		t.Fatalf("published %d of 200", len(p.got))
	}
}

// ПКП-6, порядок: пока версия 1 агрегата не отправлена, версии 2 и 3 в
// аренду не берутся — даже если пачка большая.
func TestOrderingGuardTakesOneVersionPerAggregate(t *testing.T) {
	db := fresh(t)
	put(t, db, "film-1", 1)
	put(t, db, "film-1", 2)
	put(t, db, "film-1", 3)
	put(t, db, "film-2", 1)
	p := &pub{}
	r := &outbox.Relay{Pool: db, Pub: p, Log: quiet, Owner: "A", Batch: 50}
	ctx := context.Background()
	var rounds []string
	for {
		before := len(p.got)
		n, err := r.Once(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			break
		}
		round := ""
		for _, s := range p.got[before:] {
			round += s.Key + "/" + s.Type + " "
		}
		rounds = append(rounds, round)
	}
	t.Logf("пачки: %q", rounds)
	want := []string{"film-1/v1 film-2/v1 ", "film-1/v2 ", "film-1/v3 "}
	if fmt.Sprint(rounds) != fmt.Sprint(want) {
		t.Fatalf("rounds=%q want %q", rounds, want)
	}
}

// ПКП-6, повтор с паузой: временная ошибка снимает аренду, переносит срок
// следующей попытки и держит следующие версии того же агрегата.
func TestTransientFailureBacksOffAndBlocksLaterVersions(t *testing.T) {
	db := fresh(t)
	put(t, db, "order-1", 1)
	put(t, db, "order-1", 2)
	put(t, db, "order-2", 1)
	ctx := context.Background()
	down := true
	p := &pub{fail: func(m outbox.Message) error {
		if down && m.Key == "order-1" {
			return errors.New("kafka: connection refused")
		}
		return nil
	}}
	r := &outbox.Relay{Pool: db, Pub: p, Log: quiet, Owner: "A"}
	if n, err := r.Once(ctx); n != 2 || err == nil {
		t.Fatalf("first round n=%d err=%v", n, err)
	}
	var owner *string
	var delay float64
	var attempts int
	var lastErr string
	if err := db.QueryRow(ctx, `SELECT lease_owner, extract(epoch FROM next_attempt_at - clock_timestamp()), attempts, last_error
		FROM outbox WHERE aggregate_id='order-1' AND aggregate_version=1`).Scan(&owner, &delay, &attempts, &lastErr); err != nil {
		t.Fatal(err)
	}
	t.Logf("после сбоя: lease_owner=%v, пауза=%.2f с, attempts=%d, last_error=%q", owner, delay, attempts, lastErr)
	if owner != nil || delay < 0.4 || delay > 1.01 || attempts != 1 {
		t.Fatal("lease must be released and next attempt delayed by 0.5..1 s")
	}
	if n, _ := r.Once(ctx); n != 0 {
		t.Fatal("nothing is ready: v1 waits for backoff, v2 waits for v1")
	}
	down = false
	if _, err := db.Exec(ctx, `UPDATE outbox SET next_attempt_at = now() WHERE aggregate_id='order-1'`); err != nil {
		t.Fatal(err)
	}
	for {
		if n, err := r.Once(ctx); err != nil {
			t.Fatal(err)
		} else if n == 0 {
			break
		}
	}
	got := fmt.Sprint(p.got)
	t.Logf("порядок публикации: %s", got)
	if len(p.got) != 3 || p.got[1].Type != "v1" || p.got[2].Type != "v2" || p.got[1].Key != "order-1" {
		t.Fatalf("published %s", got)
	}
}

// ПКП-6, карантин: фатальная ошибка не повторяется бесконечно, запись уходит
// в карантин, следующие версии агрегата ждут, метрики это показывают.
// Повторная отправка после исправления (replay) доставляет всё по порядку.
func TestFatalErrorQuarantinesAndHoldsAggregate(t *testing.T) {
	db := fresh(t)
	put(t, db, "order-9", 1)
	put(t, db, "order-9", 2)
	put(t, db, "order-8", 1)
	ctx := context.Background()
	broken := true
	p := &pub{fail: func(m outbox.Message) error {
		if broken && m.Key == "order-9" {
			return fmt.Errorf("%w: MESSAGE_TOO_LARGE", outbox.ErrFatal)
		}
		return nil
	}}
	r := &outbox.Relay{Pool: db, Pub: p, Log: quiet, Owner: "A"}
	_, _ = r.Once(ctx)
	if n, _ := r.Once(ctx); n != 0 {
		t.Fatal("quarantined v1 must hold v2")
	}
	st, err := r.Stats(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("метрики: pending=%d quarantined=%d max_attempts=%d oldest_age=%s", st.Pending, st.Quarantined, st.MaxAttempts, st.OldestAge.Round(time.Millisecond))
	if st.Quarantined != 1 || st.Pending != 1 || st.MaxAttempts != 1 {
		t.Fatalf("stats %+v", st)
	}
	// Регламент: исправили причину — вернули запись в очередь.
	broken = false
	if _, err := db.Exec(ctx, `UPDATE outbox SET quarantined_at = NULL, next_attempt_at = now()
		WHERE aggregate_id = 'order-9' AND quarantined_at IS NOT NULL`); err != nil {
		t.Fatal(err)
	}
	for {
		if n, err := r.Once(ctx); err != nil {
			t.Fatal(err)
		} else if n == 0 {
			break
		}
	}
	if fmt.Sprint(p.keys()) != "[order-8 order-9 order-9]" || p.got[2].Type != "v2" {
		t.Fatalf("published %v", p.got)
	}
}

// ПКП-6, эксперимент B в миниатюре: брокер подтвердил, процесс упал до
// отметки sent_at. После истечения аренды другой экземпляр публикует то же
// событие с тем же event_id — это at-least-once, дубль отсекает inbox.
func TestCrashAfterPublishRepublishesSameEventID(t *testing.T) {
	db := fresh(t)
	put(t, db, "order-5", 1)
	ctx := context.Background()
	p := &pub{}
	crash := errors.New("process killed")
	a := &outbox.Relay{Pool: db, Pub: p, Log: quiet, Owner: "A", Lease: 300 * time.Millisecond,
		AfterPublish: func([]outbox.Message) { panic(crash) }}
	func() {
		defer func() {
			if recover() != crash {
				t.Fatal("expected crash")
			}
		}()
		_, _ = a.Once(ctx)
	}()
	if got := scalar[int](t, db, `SELECT count(*) FROM outbox WHERE sent_at IS NULL`); got != 1 {
		t.Fatal("not marked after crash")
	}
	b := &outbox.Relay{Pool: db, Pub: p, Log: quiet, Owner: "B"}
	if n, _ := b.Once(ctx); n != 0 {
		t.Fatal("lease of A still holds")
	}
	time.Sleep(350 * time.Millisecond)
	if n, err := b.Once(ctx); n != 1 || err != nil {
		t.Fatalf("B republishes: n=%d err=%v", n, err)
	}
	t.Logf("публикации: %v", p.got)
	if len(p.got) != 2 || p.got[0].ID != p.got[1].ID {
		t.Fatalf("same event id twice expected: %v", p.got)
	}
}
