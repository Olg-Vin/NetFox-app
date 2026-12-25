// outbox-relay — Polling Publisher. Берёт пачки до 50 сообщений, публикует
// вне транзакции, отмечает; на пустой выборке ждёт 100 мс. Ошибка одного
// сообщения не останавливает процесс: счётчик попыток и пауза в базе.
// CRASH_AFTER_PUBLISH=1 — эксперимент B: выход с кодом 18 после ответа
// брокера, до MarkPublished.
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"

	"example.com/orderflow/internal/platform/outbox"
)

func main() {
	log := slog.New(slog.NewTextHandler(os.Stdout, nil))
	if err := run(log); err != nil {
		log.Error("relay stopped", "err", err)
		os.Exit(1)
	}
}

func getenv(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func run(log *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	pool, err := pgxpool.New(ctx, getenv("DATABASE_URL", "postgres://orderflow:orderflow-local@localhost:25433/orderflow?sslmode=disable"))
	if err != nil {
		return err
	}
	defer pool.Close()
	client, err := kgo.NewClient(kgo.SeedBrokers(getenv("KAFKA_BROKERS", "localhost:29092")), kgo.RequiredAcks(kgo.AllISRAcks()))
	if err != nil {
		return err
	}
	defer client.Close()
	store := outbox.NewStore(pool)
	var b [4]byte
	_, _ = rand.Read(b[:])
	owner := "relay-" + hex.EncodeToString(b[:])
	lease, _ := time.ParseDuration(getenv("OUTBOX_LEASE", "10s"))
	crash := os.Getenv("CRASH_AFTER_PUBLISH") == "1"
	log.Info("relay started", "owner", owner, "lease", lease.String(), "crash_after_publish", crash)
	for {
		messages, err := store.Claim(ctx, owner, 50, lease)
		if err != nil && ctx.Err() == nil {
			log.Warn("claim", "err", err)
		}
		for _, m := range messages {
			if err := publishOne(ctx, log, client, store, owner, m, crash); err != nil {
				log.Warn("publish", "event_id", m.ID, "err", err)
			}
		}
		if len(messages) > 0 {
			continue
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func publishOne(
	ctx context.Context,
	log *slog.Logger,
	client *kgo.Client,
	store *outbox.Store,
	owner string,
	message outbox.Message,
	crash bool,
) error {
	headers := make([]kgo.RecordHeader, 0, len(message.Headers))
	for key, value := range message.Headers {
		headers = append(headers, kgo.RecordHeader{Key: key, Value: []byte(value)})
	}
	rec := &kgo.Record{Topic: message.Topic, Key: []byte(message.Key), Value: message.Payload, Headers: headers}
	result := client.ProduceSync(ctx, rec)
	if err := result.FirstErr(); err != nil {
		delay := min(30*time.Second, time.Second<<min(message.Attempts, 5))
		if ferr := store.MarkFailed(ctx, owner, message.ID, err.Error(), time.Now().Add(delay)); ferr != nil {
			log.Error("mark failed", "event_id", message.ID, "publish_err", err, "db_err", ferr)
		}
		return fmt.Errorf("publish outbox %s: %w", message.ID, err)
	}
	log.Info("published", "event_id", message.ID, "topic", rec.Topic, "partition", rec.Partition, "offset", rec.Offset)
	if crash {
		log.Warn("CRASH_AFTER_PUBLISH: broker acked, MarkPublished not called", "event_id", message.ID)
		os.Exit(18)
	}
	return store.MarkPublished(ctx, owner, message.ID)
}
