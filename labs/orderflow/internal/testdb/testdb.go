// Package testdb — подготовка базы для интеграционных тестов: если таблиц
// ещё нет, применяет раздел Up миграции migrations/00002_messaging.sql
// (то же, что goose up). Так тесты не зависят от ручного шага.
package testdb

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Open — пул к TEST_DATABASE_URL со схемой; без переменной тест пропускается.
func Open(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL не задан")
	}
	ctx := context.Background()
	db, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	// Пакеты тестов идут параллельно: схему создаёт один, остальные ждут
	// на рекомендательной блокировке и видят её готовой.
	conn, err := db.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock(6006)`); err != nil {
		t.Fatal(err)
	}
	defer conn.Exec(context.Background(), `SELECT pg_advisory_unlock(6006)`) //nolint:errcheck
	var ready bool
	if err := conn.QueryRow(ctx, `SELECT to_regclass('outbox_messages') IS NOT NULL`).Scan(&ready); err != nil {
		t.Fatal(err)
	}
	if !ready {
		_, file, _, _ := runtime.Caller(0)
		raw, err := os.ReadFile(filepath.Join(filepath.Dir(file), "..", "..", "migrations", "00002_messaging.sql"))
		if err != nil {
			t.Fatal(err)
		}
		up := strings.SplitN(strings.SplitN(string(raw), "-- +goose Down", 2)[0], "-- +goose Up", 2)[1]
		if _, err := conn.Exec(ctx, up); err != nil {
			t.Fatal(err)
		}
	}
	return db
}
