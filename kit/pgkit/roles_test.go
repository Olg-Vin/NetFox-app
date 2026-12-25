package pgkit_test

import (
	"context"
	"sync"
	"testing"
	"testing/fstest"

	"plenka/kit/pgkit"
	"plenka/kit/pgtest"
)

// Восемь копий сервиса стартуют одновременно и выдают права на одни таблицы.
// Без общей блокировки часть падала с «tuple concurrently updated» (XX000).
func TestGrantAppFromManyCopies(t *testing.T) {
	if !pgtest.Split() {
		t.Skip("нужен TEST_PG_APP_DSN")
	}
	pools := pgtest.FreshPools(t, "grant_test", fstest.MapFS{"001_t.sql": {Data: []byte(`CREATE TABLE a(id int); CREATE TABLE b(id int); CREATE TABLE c(id int);`)}})
	ctx := context.Background()
	var role string
	if err := pools.App.QueryRow(ctx, `SELECT current_user`).Scan(&role); err != nil {
		t.Fatal(err)
	}
	for round := 0; round < 20; round++ {
		var wg sync.WaitGroup
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := pgkit.GrantApp(ctx, pools.Owner, role); err != nil {
					t.Errorf("круг %d: %v", round, err)
				}
			}()
		}
		wg.Wait()
	}
}
