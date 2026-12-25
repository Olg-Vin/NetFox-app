// order-command-worker — читает order.commands.v1, применяет команду
// транзакцией PostgreSQL (inbox + заказ + outbox) и только потом фиксирует
// смещение. CRASH_AFTER_DB_COMMIT=1 — эксперимент A: выход с кодом 17
// между коммитом в базу и фиксацией смещения.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"

	"example.com/orderflow/internal/messaging"
	"example.com/orderflow/internal/order"
	"example.com/orderflow/internal/platform/inbox"
)

func main() {
	log := slog.New(slog.NewTextHandler(os.Stdout, nil))
	if err := run(log); err != nil {
		log.Error("worker stopped", "err", err)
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
	client, err := kgo.NewClient(
		kgo.SeedBrokers(getenv("KAFKA_BROKERS", "localhost:29092")),
		kgo.ConsumerGroup("order-command-v1"),
		kgo.ConsumeTopics("order.commands.v1"),
		kgo.DisableAutoCommit(),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		return err
	}
	defer client.Close()
	handler := order.NewCommandHandler(pool)
	crash := os.Getenv("CRASH_AFTER_DB_COMMIT") == "1"
	log.Info("worker started", "group", "order-command-v1", "crash_after_db_commit", crash)
	for {
		fetches := client.PollFetches(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if errs := fetches.Errors(); len(errs) > 0 {
			log.Warn("fetch", "err", errs[0].Err)
			continue
		}
		for _, record := range fetches.Records() {
			if err := processWithRetry(ctx, log, client, handler, record); err != nil {
				return err
			}
			if crash {
				log.Warn("CRASH_AFTER_DB_COMMIT: exit before offset commit", "partition", record.Partition, "offset", record.Offset)
				os.Exit(17)
			}
			if err := client.CommitRecords(ctx, record); err != nil {
				return err
			}
			log.Info("offset committed", "partition", record.Partition, "offset", record.Offset)
		}
	}
}

// processWithRetry: ошибка базы — повтор той же записи (смещение стоит);
// битый конверт — poison record, его место в DLQ по транспортной политике
// (order.commands.v1.dlq), затем смещение фиксируется. То же — для
// command_id, повторённого с другим телом (нарушение контракта).
func processWithRetry(ctx context.Context, log *slog.Logger, client *kgo.Client, handler *order.CommandHandler, record *kgo.Record) error {
	for attempt := 1; ; attempt++ {
		dup, err := process(ctx, handler, record)
		if err == nil {
			log.Info("command handled", "partition", record.Partition, "offset", record.Offset, "key", string(record.Key), "duplicate", dup)
			return nil
		}
		_, poison := err.(poisonError)
		if poison || errors.Is(err, inbox.ErrMessageIDReused) {
			// Повтор не поможет: запись — в DLQ с причиной, затем смещение.
			dlq := &kgo.Record{Topic: record.Topic + ".dlq", Key: record.Key, Value: record.Value, Headers: []kgo.RecordHeader{
				{Key: "reason", Value: []byte(err.Error())},
				{Key: "source_partition", Value: []byte(fmt.Sprint(record.Partition))},
				{Key: "source_offset", Value: []byte(fmt.Sprint(record.Offset))}}}
			if perr := client.ProduceSync(ctx, dlq).FirstErr(); perr != nil {
				log.Error("dlq publish failed, retry", "err", perr)
				continue
			}
			log.Error("record sent to DLQ", "partition", record.Partition, "offset", record.Offset, "err", err)
			return nil
		}
		log.Warn("command retry", "attempt", attempt, "err", err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Duration(min(attempt, 5)) * time.Second):
		}
	}
}

type poisonError struct{ error }

func process(
	ctx context.Context,
	handler *order.CommandHandler,
	record *kgo.Record,
) (bool, error) {
	var command messaging.Command
	if err := json.Unmarshal(record.Value, &command); err != nil || command.CommandID == "" {
		return false, poisonError{fmt.Errorf("decode envelope: %v", err)}
	}
	return handler.HandleDup(ctx, order.CommandRecord{
		Topic: record.Topic, Partition: record.Partition, Offset: record.Offset,
		Raw: record.Value, Command: command,
	})
}
