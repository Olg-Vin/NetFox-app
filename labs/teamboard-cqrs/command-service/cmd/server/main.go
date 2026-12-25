package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"example.com/teamboard/command-service/internal/app"
)

func main() {
	mode := flag.String("mode", "serve", "serve, freeze, resume, export")
	file := flag.String("file", "snapshot.jsonl", "snapshot output")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, *mode, *file); err != nil && ctx.Err() == nil {
		log.Print(err)
		os.Exit(1)
	}
}
func run(ctx context.Context, mode, file string) error {
	if mode != "serve" {
		ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
		defer cancel()
		db, err := app.Pool(ctx, os.Getenv("DATABASE_URL"), "postgres")
		if err != nil {
			return err
		}
		defer db.Close()
		return app.Admin(ctx, db, mode, file)
	}
	tokens, err := app.Tokens()
	if err != nil {
		return err
	}
	db, err := app.Pool(ctx, os.Getenv("DATABASE_URL"), "command_app")
	if err != nil {
		return err
	}
	defer db.Close()
	relay, err := app.Pool(ctx, os.Getenv("RELAY_DATABASE_URL"), "command_relay")
	if err != nil {
		return err
	}
	defer relay.Close()
	return app.Serve(ctx, (app.Commands{DB: db}).Handler(tokens), func(ctx context.Context) { app.Relay(ctx, relay) })
}
