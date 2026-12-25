// command-worker — потребитель команд billing.commands.v1 (ПКП-6).
//
// Транзакция в PostgreSQL (inbox + эффект + outbox) фиксируется раньше, чем
// смещение в Kafka. Если процесс упадёт между ними, команда придёт снова и
// inbox её отсечёт. Для эксперимента A: CRASH_AFTER_DB_COMMIT=1 завершает
// процесс с кодом 17 сразу после коммита первой команды, до CommitRecords.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/twmb/franz-go/pkg/kgo"

	"plenka/billing/internal/adapter/cmdbus"
	"plenka/billing/internal/adapter/pgsql"
	"plenka/billing/internal/usecase"
	"plenka/billing/migrations"
	"plenka/contracts/events"
	"plenka/kit/bus"
	"plenka/kit/env"
	"plenka/kit/pgkit"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "command-worker:", err)
		os.Exit(1)
	}
}

func run() error {
	var e env.Reader
	dsn := e.Must("DATABASE_URL")
	appDSN := e.Str("APP_DATABASE_URL", "")
	brokers := e.List("KAFKA_BROKERS", "localhost:9092")
	group := e.Str("COMMAND_GROUP", "billing-commands")
	crash := e.Str("CRASH_AFTER_DB_COMMIT", "") == "1"
	if err := e.Err(); err != nil {
		return err
	}
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("svc", "billing-command-worker")
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pools, err := pgkit.OpenPools(ctx, log, dsn, appDSN, 8, migrations.FS, migrations.Deny...)
	if err != nil {
		return err
	}
	defer pools.Close()
	bus.EnsureTopics(ctx, brokers, log, 3, events.TopicBillingCommands, events.TopicGiftResults, events.TopicOrders)
	dlq, err := bus.NewProducer(brokers)
	if err != nil {
		return err
	}
	defer dlq.Close()

	gifts := &usecase.Gifts{Store: pgsql.Store{DB: pools.App}}
	c := &bus.Consumer{Brokers: brokers, Group: group, Topics: []string{events.TopicBillingCommands},
		Raw: cmdbus.Handler(gifts, log), DLQ: dlq, Log: log}
	if crash {
		c.AfterHandled = func(rec *kgo.Record) {
			log.Warn("CRASH_AFTER_DB_COMMIT: exit before offset commit", "partition", rec.Partition, "offset", rec.Offset)
			os.Exit(17)
		}
	}
	log.Info("consuming", "topic", events.TopicBillingCommands, "group", group)
	return c.Run(ctx)
}
