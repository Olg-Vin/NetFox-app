// shelf-query — сервис запросов «Полок»: карточка, список, сводка из своей
// витрины (query-db) и проектор событий shelf.items.v1. Строки подключения
// к базе команд у него нет.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/twmb/franz-go/pkg/kgo"

	"plenka/kit/bus"
	"plenka/kit/env"
	"plenka/kit/pgkit"
	"plenka/kit/web"
	"plenka/shelf/internal/contract"
	"plenka/shelf/internal/httpkit"
	"plenka/shelf/internal/lifecycle"
	"plenka/shelf/internal/projection"
	"plenka/shelf/internal/query"
	"plenka/shelf/internal/queryhttp"
	"plenka/shelf/internal/querypg"
	"plenka/shelf/migrations"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "shelf-query:", err)
		os.Exit(1)
	}
}

func run() error {
	var e env.Reader
	addr := e.Str("HTTP_ADDR", ":8080")
	dsn := e.Must("PROJECTOR_DATABASE_URL") // владелец схемы чтения = проектор
	readerDSN := e.Must("DATABASE_URL")     // роль чтения: только SELECT
	key := e.Must("INTERNAL_KEY")
	brokers := e.List("KAFKA_BROKERS", "localhost:9092")
	group := e.Str("PROJECTOR_GROUP", "shelf-query")
	sd := web.ShutdownFrom(&e)
	if err := e.Err(); err != nil {
		return err
	}
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("svc", "shelf-query")
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	pools, err := pgkit.OpenPools(ctx, log, dsn, readerDSN, 8, migrations.Query, migrations.QueryDeny...)
	if err != nil {
		return err
	}
	defer pools.Close()
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumerGroup(group), kgo.ConsumeTopics(contract.Topic),
		kgo.DisableAutoCommit(), kgo.BlockRebalanceOnPoll(), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		return err
	}
	projector := projection.Projector{DB: pools.Owner, Log: log}
	service := query.Service{Reader: querypg.Store{DB: pools.App}}
	err = lifecycle.Serve(ctx, log, addr, httpkit.Secure([]byte(key), queryhttp.Handler(service, log)),
		&web.Health{Check: pools.App.Ping}, sd, func(ctx context.Context) { projector.Run(ctx, cl) })
	bus.CloseConsumer(cl, log)
	return err
}
