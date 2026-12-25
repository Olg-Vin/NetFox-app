// outbox-latency — замер задержки публикации outbox (ПКП-6, вариант B).
//
// Шлёт покупки фильма в billing по HTTP (POST /api/billing/checkout, как
// gateway: подписанная личность) с постоянной частотой, затем ждёт, пока
// ретранслятор отправит все события, и считает по базе задержку
// sent_at − created_at каждого события: от записи в outbox до отметки после
// подтверждения брокера. Отдельно меряет нагрузку простоя: сколько
// транзакций и байт WAL база получила за -idle, пока новых событий нет.
//
//	go run ./cmd/outbox-latency -label poll-250ms -rate 20 -duration 30s
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"plenka/kit/principal"
	"plenka/kit/principalhttp"
)

func main() {
	base := flag.String("base", "http://localhost:28083", "billing HTTP")
	key := flag.String("key", "lab6-internal-key", "INTERNAL_KEY")
	owner := flag.String("dsn", "", "владелец схемы billing (читает outbox)")
	admin := flag.String("admin", "", "суперпользователь (статистика базы)")
	label := flag.String("label", "", "подпись опыта")
	rate := flag.Int("rate", 20, "покупок в секунду")
	dur := flag.Duration("duration", 30*time.Second, "длительность нагрузки")
	idle := flag.Duration("idle", 20*time.Second, "окно замера простоя")
	flag.Parse()
	ctx := context.Background()
	db, err := pgxpool.New(ctx, *owner)
	must(err)
	defer db.Close()
	adm, err := pgxpool.New(ctx, *admin)
	must(err)
	defer adm.Close()

	// Фильм в реплике каталога (как после события title.published).
	film := uuid.New()
	_, err = db.Exec(ctx, `INSERT INTO title_replica(id, name, kind, status, in_subscription, price_kopecks, revision)
		VALUES ($1, 'Замер: Носферату', 'film', 'published', false, 19900, 1)`, film)
	must(err)

	// 1. Простой: нагрузка ретранслятора на базу без новых событий.
	time.Sleep(2 * time.Second)
	x0, w0 := dbStats(ctx, adm)
	time.Sleep(*idle)
	x1, w1 := dbStats(ctx, adm)
	idleTx := float64(x1-x0) / idle.Seconds()
	idleWal := float64(w1-w0) / idle.Seconds()

	// 2. Нагрузка: rate покупок в секунду, каждая — новый зритель.
	signer := principalhttp.Signer{Key: []byte(*key)}
	client := &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{Proxy: nil, MaxIdleConnsPerHost: 64}}
	start := time.Now()
	tick := time.NewTicker(time.Second / time.Duration(*rate))
	var wg sync.WaitGroup
	var ok, bad atomic.Int64
	for time.Since(start) < *dur {
		<-tick.C
		wg.Add(1)
		go func() {
			defer wg.Done()
			body, _ := json.Marshal(map[string]string{"kind": "purchase", "title_id": film.String(), "card_number": "4242 4242 4242 4242"})
			req, _ := http.NewRequest(http.MethodPost, *base+"/api/billing/checkout", bytes.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Idempotency-Key", uuid.NewString())
			signer.Stamp(req, principal.Principal{UserID: uuid.NewString(), Role: principal.Viewer})
			resp, err := client.Do(req)
			if err != nil || resp.StatusCode >= 300 {
				bad.Add(1)
				if resp != nil {
					resp.Body.Close()
				}
				return
			}
			resp.Body.Close()
			ok.Add(1)
		}()
	}
	tick.Stop()
	wg.Wait()
	end := time.Now()

	// 3. Дождаться отправки всех событий окна.
	deadline := time.Now().Add(2 * time.Minute)
	for {
		var pending int
		must(relayTx(ctx, db, func(tx pgx.Tx) error {
			return tx.QueryRow(ctx, `SELECT count(*) FROM outbox WHERE sent_at IS NULL`).Scan(&pending)
		}))
		if pending == 0 || time.Now().After(deadline) {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	var n int
	var p50, p95, p99, mx, avg float64
	must(relayTx(ctx, db, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, `SELECT count(*),
			percentile_cont(0.50) WITHIN GROUP (ORDER BY ms), percentile_cont(0.95) WITHIN GROUP (ORDER BY ms),
			percentile_cont(0.99) WITHIN GROUP (ORDER BY ms), max(ms), avg(ms)
			FROM (SELECT extract(epoch FROM sent_at - created_at) * 1000 AS ms FROM outbox
			      WHERE created_at BETWEEN $1 AND $2 AND sent_at IS NOT NULL) s`, start, end).
			Scan(&n, &p50, &p95, &p99, &mx, &avg)
	}))
	fmt.Printf("%-12s checkout ok=%d err=%d  events=%d  p50=%.1f p95=%.1f p99=%.1f max=%.1f avg=%.1f ms  idle: %.1f tx/s, %.0f B WAL/s\n",
		*label, ok.Load(), bad.Load(), n, p50, p95, p99, mx, avg, idleTx, idleWal)
}

func relayTx(ctx context.Context, db *pgxpool.Pool, fn func(pgx.Tx) error) error {
	return pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT set_config('plenka.relay','on',true)`); err != nil {
			return err
		}
		return fn(tx)
	})
}

// dbStats — зафиксированные транзакции базы и позиция WAL.
func dbStats(ctx context.Context, adm *pgxpool.Pool) (int64, int64) {
	var xact, wal int64
	must(adm.QueryRow(ctx, `SELECT xact_commit + xact_rollback FROM pg_stat_database WHERE datname = current_database()`).Scan(&xact))
	must(adm.QueryRow(ctx, `SELECT pg_current_wal_lsn() - '0/0'::pg_lsn`).Scan(&wal))
	return xact, wal
}

func must(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "outbox-latency:", err)
		os.Exit(1)
	}
}
