// shelf-command — сервис команд «Полок»: HTTP-команды, журнал команд,
// outbox и ретранслятор в shelf.items.v1. Своя база (command-db).
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"plenka/kit/bus"
	"plenka/kit/env"
	"plenka/kit/outbox"
	"plenka/kit/pgkit"
	"plenka/kit/web"
	"plenka/shelf/internal/command"
	"plenka/shelf/internal/commandhttp"
	"plenka/shelf/internal/commandpg"
	"plenka/shelf/internal/httpkit"
	"plenka/shelf/internal/lifecycle"
	"plenka/shelf/internal/sharding"
	"plenka/shelf/migrations"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "shelf-command:", err)
		os.Exit(1)
	}
}

func run() error {
	var e env.Reader
	addr := e.Str("HTTP_ADDR", ":8080")
	key := e.Must("INTERNAL_KEY")
	brokers := e.List("KAFKA_BROKERS", "localhost:9092")
	shards := e.List("SHARDS", "")
	sd := web.ShutdownFrom(&e)
	if err := e.Err(); err != nil {
		return err
	}
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("svc", "shelf-command")
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	prod, err := bus.NewProducer(brokers)
	if err != nil {
		return err
	}
	defer prod.Close()
	if len(shards) > 0 && shards[0] != "" {
		// Прежнюю базу команд сервис не мигрирует и прав в ней не выдаёт.
		// После переезда схема shelf в ней принадлежит postgres (shards.sh
		// step5b): сервис прежней версии, который вызвал бы GrantApp, не
		// стартует — у shelf_owner нет прав ни на таблицы, ни на CREATE.
		return runSharded(ctx, log, e, addr, key, shards, prod, sd)
	}
	dsn := e.Must("DATABASE_URL")           // владелец схемы: миграции и ретранслятор
	appDSN := e.Str("APP_DATABASE_URL", "") // роль данных для команд
	if err := e.Err(); err != nil {
		return err
	}
	pools, err := pgkit.OpenPools(ctx, log, dsn, appDSN, 8, migrations.Command, migrations.CommandDeny...)
	if err != nil {
		return err
	}
	defer pools.Close()
	service := command.Service{Writer: commandpg.Store{DB: pools.App}}
	relay := &outbox.Relay{Pool: pools.Owner, Pub: prod, Log: log, Poll: 100 * time.Millisecond, StatsEvery: time.Minute}
	// Топик shelf.items.v1 создаёт инфраструктура (topic-init), сервис его не создаёт.
	return lifecycle.Serve(ctx, log, addr, httpkit.Secure([]byte(key), commandhttp.Handler(service, log)),
		&web.Health{Check: pools.App.Ping}, sd, relay.Run)
}

// runSharded — РХД-07: данные зрителей на шардах, прежняя база — только
// каталог топологии. На каждый шард — пул роли данных для команд и пул
// владельца для своего ретранслятора. Схема шардов накатывается процедурой
// DDL (deploy/shelf/shards.sh, шаги 2–3), сервис её не мигрирует.
func runSharded(ctx context.Context, log *slog.Logger, e env.Reader, addr, key string, shards []string, prod *bus.Producer, sd web.Shutdown) error {
	catalogDSN := e.Must("CATALOG_DATABASE_URL")
	envName := func(id, suffix string) string {
		return "SHARD_" + strings.ToUpper(strings.ReplaceAll(id, "-", "_")) + suffix
	}
	app := map[string]*pgxpool.Pool{}
	att := &sharding.Attacher{Gates: sharding.NewGates(shards, sharding.PerShard), Log: log}
	for _, id := range shards {
		appDSN, ownerDSN := e.Must(envName(id, "_APP_DATABASE_URL")), e.Must(envName(id, "_DATABASE_URL"))
		if err := e.Err(); err != nil {
			return err
		}
		ap, err := pgkit.Lazy(ctx, appDSN, 8)
		if err != nil {
			return err
		}
		defer pgkit.CloseWithin(ap, 2*time.Second)
		op, err := pgkit.Lazy(ctx, ownerDSN, 2)
		if err != nil {
			return err
		}
		defer pgkit.CloseWithin(op, 2*time.Second)
		app[id] = ap
		att.Shards = append(att.Shards, sharding.Shard{ID: id, App: ap, Owner: op})
	}
	// Свой ретранслятор на шард: аренда, публикация и отметка — через один
	// пул. Берёт события только зрителей с открытым барьером на этом шарде.
	att.Work = func(ctx context.Context, s sharding.Shard) {
		relay := &outbox.Relay{Pool: s.Owner, Pub: prod, Log: log.With("shard_id", s.ID), Owner: s.ID + "-" + uuid.NewString()[:8],
			Poll: 100 * time.Millisecond, StatsEvery: time.Minute,
			Where: "AND EXISTS (SELECT 1 FROM tenant_fences f WHERE f.tenant_id = o.tenant_id AND f.writable)"}
		relay.Run(ctx)
	}
	// Хватает одного готового шарда. Остальные подключатся сами, до этого
	// команды их зрителей получают 503 shard_unavailable.
	if err := att.First(ctx, time.Minute); err != nil {
		return err
	}
	workers := []func(context.Context){att.Run}
	catalog, err := pgkit.Open(ctx, log, catalogDSN, 2)
	if err != nil {
		return err
	}
	defer catalog.Close()
	router := sharding.NewRouter(sharding.Catalog{DB: catalog}, app)
	if err := router.Reload(ctx); err != nil {
		return fmt.Errorf("load topology: %w", err)
	}
	log.Info("topology loaded", "version", router.Version(), "shards", shards)
	workers = append(workers, func(ctx context.Context) {
		// Снимок перечитывается раз в 10 с; новая версия пишется в журнал.
		t := time.NewTicker(10 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
			}
			before := router.Version()
			if err := router.Reload(ctx); err != nil {
				log.Error("topology reload", "err", err)
			} else if v := router.Version(); v != before {
				log.Info("topology loaded", "version", v, "shards", shards)
			}
		}
	})
	service := command.Service{Writer: commandpg.Store{Router: router, Gates: att.Gates}}
	h := httpkit.SecureN([]byte(key), commandhttp.Handler(service, log), sharding.InFlight(len(shards)))
	// Копия готова, если отвечает хотя бы один шард: падение одного закрывает
	// команды его зрителям, а не всем сразу.
	return lifecycle.Serve(ctx, log, addr, h, &web.Health{Check: att.Ready}, sd, workers...)
}
