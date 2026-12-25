// shard-bench — замер причины шардирования (РХД-07): сколько команд
// «Полок» в секунду выдерживает один узел PostgreSQL и два шарда при
// одинаковом пределе CPU на узел.
//
//	shard-bench -mode one  — все 128 бакетов на shard-a
//	shard-bench -mode two  — бакеты 0–63 на shard-a, 64–127 на shard-b
//
// Нагрузка: -workers горутин в течение -duration; итерация — добавить фильм
// на полку зрителя и сразу отметить просмотренным (две команды, каждая —
// SERIALIZABLE-транзакция с журналом команд и outbox). Зрители — -tenants
// детерминированных UUID. Схема — bench в базе shardtest каждого шарда.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"plenka/kit/pgkit"
	"plenka/shelf/internal/command"
	"plenka/shelf/internal/commandpg"
	"plenka/shelf/internal/sharding"
	"plenka/shelf/internal/shelf"
	"plenka/shelf/migrations"
)

type mem struct{ s *sharding.Snapshot }

func (m mem) Load(context.Context) (*sharding.Snapshot, error) { return m.s, nil }

func schema(dsn string) string {
	u, _ := url.Parse(dsn)
	q := u.Query()
	q.Set("search_path", "bench")
	u.RawQuery = q.Encode()
	return u.String()
}

func main() {
	mode := flag.String("mode", "two", "one | two")
	workers := flag.Int("workers", 16, "горутин")
	tenants := flag.Int("tenants", 400, "зрителей")
	dur := flag.Duration("duration", 30*time.Second, "длительность")
	flag.Parse()
	ctx := context.Background()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	dsn := map[string][2]string{
		"shard-a": {os.Getenv("SHARD_A_DSN"), os.Getenv("SHARD_A_APP_DSN")},
		"shard-b": {os.Getenv("SHARD_B_DSN"), os.Getenv("SHARD_B_APP_DSN")},
	}
	app, owner := map[string]*pgxpool.Pool{}, map[string]*pgxpool.Pool{}
	for id, d := range dsn {
		adm, err := pgkit.Open(ctx, log, d[0], 2)
		must(err)
		_, err = adm.Exec(ctx, `DROP SCHEMA IF EXISTS bench CASCADE; CREATE SCHEMA bench`)
		must(err)
		adm.Close()
		pools, err := pgkit.OpenPools(ctx, log, schema(d[0]), schema(d[1]), int32(*workers), migrations.Command, migrations.CommandDeny...)
		must(err)
		must(pgkit.Migrate(ctx, pools.Owner, migrations.Shard))
		var role string
		must(pools.App.QueryRow(ctx, `SELECT current_user`).Scan(&role))
		must(pgkit.GrantApp(ctx, pools.Owner, role, migrations.ShardDeny...))
		app[id], owner[id] = pools.App, pools.Owner
	}
	snap := &sharding.Snapshot{Version: 1, Enabled: map[string]bool{"shard-a": true, "shard-b": true}, Tenants: map[uuid.UUID]sharding.TenantPlacement{}}
	for b := range snap.Buckets {
		snap.Buckets[b] = "shard-a"
		if *mode == "two" && b >= 64 {
			snap.Buckets[b] = "shard-b"
		}
	}
	ids := make([]uuid.UUID, *tenants)
	shelves := make([]uuid.UUID, *tenants)
	for i := range ids {
		ids[i] = uuid.NewSHA1(uuid.NameSpaceOID, []byte(fmt.Sprintf("plenka-viewer-%05d", i)))
		shelves[i] = uuid.NewSHA1(uuid.NameSpaceOID, []byte(fmt.Sprintf("plenka-shelf-%05d", i)))
		b := sharding.BucketFor(ids[i])
		snap.Tenants[ids[i]] = sharding.TenantPlacement{Bucket: b, Epoch: 1, State: "active"}
		_, err := owner[snap.Buckets[b]].Exec(ctx, `INSERT INTO tenant_fences(tenant_id, epoch, writable) VALUES ($1, 1, true)`, ids[i])
		must(err)
	}
	router := sharding.NewRouter(mem{snap}, app)
	must(router.Reload(ctx))
	svc := command.Service{Writer: commandpg.Store{Router: router}}
	for i := range ids {
		_, err := svc.CreateShelf(ctx, ids[i], "bench-shelf-"+shelves[i].String(), shelf.NewShelf{ID: shelves[i], Name: "Замер", MaxPlanned: 5})
		must(err)
	}
	wal := func() map[string]int64 {
		out := map[string]int64{}
		for id, p := range owner {
			var v int64
			must(p.QueryRow(ctx, `SELECT pg_current_wal_lsn() - '0/0'::pg_lsn`).Scan(&v))
			out[id] = v
		}
		return out
	}
	w0 := wal()
	var ok, failed atomic.Int64
	per := map[string]*atomic.Int64{"shard-a": {}, "shard-b": {}}
	var mu, errMu sync.Mutex
	errKinds := map[string]int{}
	var lat []time.Duration
	start := time.Now()
	var wg sync.WaitGroup
	for w := 0; w < *workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			var mine []time.Duration
			for i := w; time.Since(start) < *dur; i += *workers {
				k := i % len(ids)
				item := uuid.New()
				t0 := time.Now()
				_, err := svc.AddItem(ctx, ids[k], "a-"+item.String(), shelf.NewItem{ID: item, ShelfID: shelves[k], TitleID: uuid.New(), TitleName: "Фильм"})
				if err == nil {
					_, err = svc.MarkWatched(ctx, ids[k], "w-"+item.String(), command.MarkWatched{ItemID: item, ExpectedVersion: 1})
				}
				if err != nil {
					failed.Add(1)
					errMu.Lock()
					errKinds[err.Error()]++
					errMu.Unlock()
					continue
				}
				mine = append(mine, time.Since(t0))
				ok.Add(2)
				r, _ := router.RouteTenant(ids[k])
				per[r.ShardID].Add(2)
			}
			mu.Lock()
			lat = append(lat, mine...)
			mu.Unlock()
		}(w)
	}
	wg.Wait()
	el := time.Since(start).Seconds()
	w1 := wal()
	slices.Sort(lat)
	pct := func(p float64) float64 {
		if len(lat) == 0 {
			return 0
		}
		return float64(lat[int(p*float64(len(lat)-1))].Microseconds()) / 1000
	}
	walPerCmd := float64(w1["shard-a"]-w0["shard-a"]+w1["shard-b"]-w0["shard-b"]) / float64(max(ok.Load(), 1))
	fmt.Printf("mode=%s workers=%d tenants=%d: команд %d за %.1f с = %.0f команд/с (shard-a %d, shard-b %d); ошибок %d; пара команд p50=%.1f p95=%.1f p99=%.1f мс; WAL %.0f Б на команду\n",
		*mode, *workers, *tenants, ok.Load(), el, float64(ok.Load())/el, per["shard-a"].Load(), per["shard-b"].Load(), failed.Load(), pct(0.5), pct(0.95), pct(0.99), walPerCmd)
	for k, v := range errKinds {
		fmt.Printf("  ошибка ×%d: %.150s\n", v, k)
	}
}

func must(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "shard-bench:", err)
		os.Exit(1)
	}
}
