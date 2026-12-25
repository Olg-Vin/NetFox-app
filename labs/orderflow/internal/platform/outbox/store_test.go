package outbox_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"sync"

	"example.com/orderflow/internal/platform/outbox"
	"example.com/orderflow/internal/testdb"
)

// Порядок версий: пока версия 1 агрегата не опубликована, версия 2 в аренду
// не берётся; MarkFailed снимает аренду и откладывает попытку.
func TestClaimKeepsAggregateOrder(t *testing.T) {
	ctx := context.Background()
	db := testdb.Open(t)
	agg := fmt.Sprintf("t-agg-%d", time.Now().UnixNano())
	for v := 1; v <= 2; v++ {
		if _, err := db.Exec(ctx, `INSERT INTO outbox_messages(id, aggregate_id, aggregate_version, topic, message_key, event_type, event_version, payload)
			VALUES ($1,$2,$3,'t',$2,'e',1,'{}')`, fmt.Sprintf("%s-v%d", agg, v), agg, v); err != nil {
			t.Fatal(err)
		}
	}
	s := outbox.NewStore(db)
	mine := func(ms []outbox.Message) []string {
		var out []string
		for _, m := range ms {
			if m.AggregateID == agg {
				out = append(out, m.ID)
			}
		}
		return out
	}
	got, err := s.Claim(ctx, "A", 50, 10*time.Second)
	if err != nil || fmt.Sprint(mine(got)) != fmt.Sprintf("[%s-v1]", agg) {
		t.Fatalf("first claim: %v %v", mine(got), err)
	}
	if err := s.MarkFailed(ctx, "A", agg+"-v1", "broker down", time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	got, _ = s.Claim(ctx, "B", 50, 10*time.Second)
	if len(mine(got)) != 0 {
		t.Fatalf("v1 waits for backoff, v2 waits for v1: %v", mine(got))
	}
	if _, err := db.Exec(ctx, `UPDATE outbox_messages SET next_attempt_at = now() WHERE id = $1`, agg+"-v1"); err != nil {
		t.Fatal(err)
	}
	got, _ = s.Claim(ctx, "B", 50, 10*time.Second)
	if err := s.MarkPublished(ctx, "B", agg+"-v1"); err != nil || len(mine(got)) != 1 {
		t.Fatal(err, mine(got))
	}
	if err := s.MarkPublished(ctx, "A", agg+"-v1"); err == nil {
		t.Fatal("lease owned by B: A must not mark")
	}
	got, _ = s.Claim(ctx, "B", 50, 10*time.Second)
	if fmt.Sprint(mine(got)) != fmt.Sprintf("[%s-v2]", agg) {
		t.Fatalf("now v2: %v", mine(got))
	}
	_ = s.MarkPublished(ctx, "B", agg+"-v2")
	var attempts int
	_ = db.QueryRow(ctx, `SELECT attempts FROM outbox_messages WHERE id=$1`, agg+"-v1").Scan(&attempts)
	t.Logf("порядок соблюдён: v1 после паузы, затем v2; попыток у v1 по журналу: %d", attempts)
}

// Два ретранслятора параллельно: 20 агрегатов по 3 версии. Каждая версия
// опубликована ровно один раз и у каждого агрегата — по порядку.
func TestTwoRelaysKeepOrder(t *testing.T) {
	ctx := context.Background()
	db := testdb.Open(t)
	run := fmt.Sprintf("t-par-%d", time.Now().UnixNano())
	for a := 0; a < 20; a++ {
		for v := 1; v <= 3; v++ {
			agg := fmt.Sprintf("%s-%02d", run, a)
			if _, err := db.Exec(ctx, `INSERT INTO outbox_messages(id, aggregate_id, aggregate_version, topic, message_key, event_type, event_version, payload)
				VALUES ($1,$2,$3,'t',$2,'e',1,'{}')`, fmt.Sprintf("%s-v%d", agg, v), agg, v); err != nil {
				t.Fatal(err)
			}
		}
	}
	s := outbox.NewStore(db)
	var mu sync.Mutex
	got := map[string][]int64{}
	var wg sync.WaitGroup
	for _, owner := range []string{"A", "B"} {
		wg.Add(1)
		go func(owner string) {
			defer wg.Done()
			for idle := 0; idle < 20; {
				ms, err := s.Claim(ctx, owner, 7, 10*time.Second)
				if err != nil {
					t.Error(err)
					return
				}
				mine := 0
				for _, m := range ms {
					if len(m.AggregateID) < len(run) || m.AggregateID[:len(run)] != run {
						continue // чужие строки (не этого теста) не трогаем
					}
					mine++
					mu.Lock()
					got[m.AggregateID] = append(got[m.AggregateID], m.Version) // «публикация»
					mu.Unlock()
					if err := s.MarkPublished(ctx, owner, m.ID); err != nil {
						t.Error(err)
					}
				}
				if mine == 0 {
					idle++
					time.Sleep(10 * time.Millisecond)
				}
			}
		}(owner)
	}
	wg.Wait()
	for agg, vs := range got {
		if fmt.Sprint(vs) != "[1 2 3]" {
			t.Fatalf("%s: %v", agg, vs)
		}
	}
	if len(got) != 20 {
		t.Fatalf("aggregates %d", len(got))
	}
	t.Logf("два ретранслятора: 20 агрегатов × 3 версии, у каждого порядок 1, 2, 3")
}
