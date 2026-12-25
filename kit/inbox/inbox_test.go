package inbox_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/fstest"

	"github.com/jackc/pgx/v5"

	"plenka/kit/inbox"
	"plenka/kit/pgtest"
)

func TestRegisterFirstDuplicateAndReuse(t *testing.T) {
	db := pgtest.Fresh(t, "inbox_test", fstest.MapFS{"001.sql": {Data: []byte(inbox.Schema)}})
	ctx := context.Background()
	reg := func(id string, body string, off int64) (bool, error) {
		var dup bool
		err := pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
			var err error
			dup, err = inbox.Register(ctx, tx, "gift-v1", id, inbox.Hash([]byte(body)), inbox.Position{Topic: "c", Partition: 0, Offset: off})
			return err
		})
		return dup, err
	}
	if dup, err := reg("cmd-1", `{"a":1}`, 10); dup || err != nil {
		t.Fatalf("first: dup=%v err=%v", dup, err)
	}
	// Повторная доставка — под другим смещением, но это та же команда.
	if dup, err := reg("cmd-1", `{"a":1}`, 11); !dup || err != nil {
		t.Fatalf("redelivery: dup=%v err=%v", dup, err)
	}
	if _, err := reg("cmd-1", `{"a":2}`, 12); !errors.Is(err, inbox.ErrMessageIDReused) {
		t.Fatalf("changed payload: err=%v", err)
	}
	var n int
	var off int64
	if err := db.QueryRow(ctx, `SELECT count(*), max(offset_id) FROM command_inbox`).Scan(&n, &off); err != nil {
		t.Fatal(err)
	}
	if n != 1 || off != 10 {
		t.Fatalf("rows=%d offset=%d: the first delivery position must stay", n, off)
	}
}

// Два обработчика одновременно получают одну команду (ребаланс группы):
// ровно один видит её новой.
func TestRegisterConcurrentExactlyOneFirst(t *testing.T) {
	db := pgtest.Fresh(t, "inbox_test", fstest.MapFS{"001.sql": {Data: []byte(inbox.Schema)}})
	ctx := context.Background()
	var mu sync.Mutex
	first := 0
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			err := pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
				dup, err := inbox.Register(ctx, tx, "gift-v1", "cmd-race", inbox.Hash([]byte("x")), inbox.Position{Offset: int64(i)})
				if err == nil && !dup {
					mu.Lock()
					first++
					mu.Unlock()
				}
				return err
			})
			if err != nil {
				t.Error(err)
			}
		}(i)
	}
	wg.Wait()
	if first != 1 {
		t.Fatalf("first=%d, want 1", first)
	}
}
