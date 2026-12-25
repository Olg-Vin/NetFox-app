package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"example.com/teamboard/query-service/internal/app"
)

func main() {
	mode := flag.String("mode", "serve", "serve, rebuild, reconcile, switch")
	target := flag.String("target", "v2", "v1 or v2")
	file := flag.String("file", "snapshot.jsonl", "owner export")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, *mode, *target, *file); err != nil && ctx.Err() == nil {
		log.Print(err)
		os.Exit(1)
	}
}
func run(ctx context.Context, mode, target, file string) error {
	if mode != "serve" {
		ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
		defer cancel()
		db, err := app.Pool(ctx, os.Getenv("DATABASE_URL"), "postgres")
		if err != nil {
			return err
		}
		defer db.Close()
		return app.Admin(ctx, db, mode, target, file)
	}
	tokens, err := app.Tokens()
	if err != nil {
		return err
	}
	db, err := app.Pool(ctx, os.Getenv("DATABASE_URL"), "query_reader")
	if err != nil {
		return err
	}
	defer db.Close()
	projector, err := app.Pool(ctx, os.Getenv("PROJECTOR_DATABASE_URL"), "query_projector")
	if err != nil {
		return err
	}
	defer projector.Close()
	return app.Serve(ctx, (app.Queries{DB: db}).Handler(tokens), func(ctx context.Context) {
		var wg sync.WaitGroup
		for _, generation := range []string{"v1", "v2"} {
			wg.Add(1)
			go func() { defer wg.Done(); app.Consume(ctx, projector, generation) }()
		}
		wg.Wait()
	})
}
