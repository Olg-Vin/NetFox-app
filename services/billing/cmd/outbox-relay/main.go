// outbox-relay — ретранслятор outbox billing отдельным процессом (ПКП-6).
//
//	OUTBOX_POLL=250ms   чистый опрос с этим интервалом; 0 — NOTIFY + страховочный опрос
//	CRASH_AFTER_PUBLISH=1  эксперимент B: выход с кодом 18 после подтверждения
//	                       брокера, но до отметки sent_at
//	OUTBOX_STATS_EVERY=1m  как часто писать метрики очереди в журнал (0 — не писать)
//	OUTBOX_LOG_PUBLISHED=1 писать в журнал каждую подтверждённую брокером запись
//	                       (event_id, партиция, смещение, попытка); 0 — не писать
//	-stats               напечатать метрики очереди и выйти
//	-resolve replay|fix|skip -event ID -ticket T [-body файл.json]
//	                     решение по записи в карантине (регламент
//	                     docs/runbooks/outbox-quarantine.md) и выйти
//
// SIGUSR1 — записать в журнал, сколько запросов захвата выполнено с запуска
// (scripts/outbox-idle.sh снимает это число в начале и в конце окна замера).
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"plenka/kit/bus"
	"plenka/kit/env"
	"plenka/kit/outbox"
	"plenka/kit/pgkit"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "outbox-relay:", err)
		os.Exit(1)
	}
}

func run() error {
	stats := flag.Bool("stats", false, "print queue metrics and exit")
	action := flag.String("resolve", "", "quarantine decision: replay, fix or skip")
	eventID := flag.String("event", "", "event_id of the quarantined record")
	ticket := flag.String("ticket", "", "ticket number for the decision journal")
	bodyFile := flag.String("body", "", "fixed event envelope (JSON file), only for fix")
	flag.Parse()
	var e env.Reader
	dsn := e.Must("DATABASE_URL") // роль-владелец схемы billing
	brokers := e.List("KAFKA_BROKERS", "localhost:9092")
	poll := e.Dur("OUTBOX_POLL", 0)
	lease := e.Dur("OUTBOX_LEASE", 30*time.Second)
	owner := e.Str("OUTBOX_OWNER", "")
	crash := e.Str("CRASH_AFTER_PUBLISH", "") == "1"
	statsEvery := e.Dur("OUTBOX_STATS_EVERY", time.Minute) // 0 — не писать метрики (замер простоя)
	logPublished := e.Str("OUTBOX_LOG_PUBLISHED", "1") != "0"
	if err := e.Err(); err != nil {
		return err
	}
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("svc", "billing-outbox-relay")
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	pool, err := pgkit.Open(ctx, log, dsn, 4)
	if err != nil {
		return err
	}
	defer pool.Close()
	prod, err := bus.NewProducer(brokers)
	if err != nil {
		return err
	}
	defer prod.Close()
	r := &outbox.Relay{Pool: pool, Pub: prod, Log: log, Owner: owner, Poll: poll, Lease: lease, StatsEvery: statsEvery,
		LogPublished: logPublished}
	if *action != "" {
		d := outbox.Decision{EventID: *eventID, Action: *action, Ticket: *ticket}
		if *bodyFile != "" {
			if d.Body, err = os.ReadFile(*bodyFile); err != nil {
				return err
			}
		}
		if err := r.Resolve(ctx, d); err != nil {
			return err
		}
		fmt.Printf("%s %s: done, see outbox_repairs\n", d.Action, d.EventID)
		return nil
	}
	if *stats {
		s, err := r.Stats(ctx)
		if err != nil {
			return err
		}
		fmt.Printf("pending=%d oldest_age=%s max_attempts=%d quarantined=%d\n", s.Pending, s.OldestAge.Round(time.Millisecond), s.MaxAttempts, s.Quarantined)
		return nil
	}
	if crash {
		r.AfterPublish = func(msgs []outbox.Message) {
			for _, m := range msgs {
				log.Warn("CRASH_AFTER_PUBLISH: broker acked, sent_at not written", "event_id", m.ID, "topic", m.Topic, "key", m.Key,
					"partition", m.Partition, "offset", m.Offset)
			}
			os.Exit(18)
		}
	}
	mode := "notify"
	if poll > 0 {
		mode = "poll " + poll.String()
	}
	log.Info("relay started", "mode", mode, "lease", lease.String())
	usr1 := make(chan os.Signal, 1)
	signal.Notify(usr1, syscall.SIGUSR1)
	go func() {
		for range usr1 {
			log.Info("relay claims", "claims", r.Claims())
		}
	}()
	r.Run(ctx)
	log.Info("relay stopped", "claims", r.Claims())
	return nil
}
