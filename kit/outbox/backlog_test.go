package outbox_test

import (
	"context"
	"testing"
	"testing/fstest"
	"time"

	"plenka/kit/outbox"
	"plenka/kit/pgtest"
)

// Длинная очередь после простоя Kafka (опыт scripts/kp/02-relay-queue.sh).
// Статистика таблицы собрана, когда всё было отправлено: планировщик думает,
// что неотправленных строк нет. Захват обязан остаться дешёвым и тогда.
func TestClaimStaysCheapOnLongBacklog(t *testing.T) {
	db := pgtest.FreshPools(t, "outbox_backlog", fstest.MapFS{"001.sql": {Data: []byte(outbox.Schema)}}).Owner
	ctx := context.Background()
	const n = 4000
	for _, q := range []string{
		`ALTER TABLE outbox SET (autovacuum_enabled = off)`,
		`INSERT INTO outbox(event_id, topic, msg_key, body, aggregate_id, aggregate_version, event_type, sent_at)
			SELECT gen_random_uuid(), 't', 'old' || g, '{}', 'old' || g, 1, 'x', now() FROM generate_series(1, 4000) g`,
		`ANALYZE outbox`,
		`INSERT INTO outbox(event_id, topic, msg_key, body, aggregate_id, aggregate_version, event_type)
			SELECT gen_random_uuid(), 't', 'a' || g / 2, '{}', 'a' || g / 2, 1 + g % 2, 'x' FROM generate_series(0, 3999) g`,
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	p := &pub{}
	r := &outbox.Relay{Pool: db, Pub: p, Log: quiet}
	start := time.Now()
	batches := 0
	for {
		got, err := r.Once(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if got == 0 {
			break
		}
		batches++
	}
	took := time.Since(start)
	t.Logf("событий %d, пачек %d, всего %s, %.0f событий/с, на пачку %s", len(p.got), batches, took.Round(time.Millisecond),
		float64(len(p.got))/took.Seconds(), (took / time.Duration(batches)).Round(100*time.Microsecond))
	if len(p.got) != n {
		t.Fatalf("отправлено %d из %d", len(p.got), n)
	}
	if per := took / time.Duration(batches); per > 60*time.Millisecond {
		t.Fatalf("пачка из 50 событий в среднем %s — захват перебирает всю очередь", per)
	}
}
