package sharding

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"plenka/kit/pgkit"
	"plenka/shelf/migrations"
)

const (
	checkTimeout = 3 * time.Second // срок одной проверки шарда
	retryEvery   = 2 * time.Second // пауза между попытками подключить шард
)

// ErrWrongShard — шард ответил, но это не то, что нужно: чужое имя, чужая
// схема, опасная роль. Ждать бесполезно, нужна правка настроек.
var ErrWrongShard = errors.New("shard failed checks")

// Shard — один узел с данными зрителей. Пулы могут быть ещё не подключены.
type Shard struct {
	ID         string
	App, Owner *pgxpool.Pool
}

// Check — можно ли пускать команды на шард: база отвечает, она называет себя
// этим шардом, схема той версии, что нужна коду, роль данных не обходит RLS.
func Check(ctx context.Context, s Shard) error {
	ctx, cancel := context.WithTimeout(ctx, checkTimeout)
	defer cancel()
	for _, p := range []*pgxpool.Pool{s.App, s.Owner} {
		if err := p.Ping(ctx); err != nil {
			return wrong(ctx, s, err)
		}
	}
	if err := pgkit.Applied(ctx, s.Owner, migrations.Command); err != nil {
		return wrong(ctx, s, err)
	}
	var name string
	if err := s.App.QueryRow(ctx, `SELECT shard_id FROM local_shard_identity WHERE singleton`).Scan(&name); err != nil {
		return wrong(ctx, s, err)
	}
	if name != s.ID {
		return fmt.Errorf("%w: %s calls itself %q", ErrWrongShard, s.ID, name)
	}
	var bypass, fences bool
	if err := s.App.QueryRow(ctx, `SELECT rolsuper OR rolbypassrls, has_table_privilege('tenant_fences', 'INSERT, UPDATE, DELETE')
		FROM pg_roles WHERE rolname = current_user`).Scan(&bypass, &fences); err != nil {
		return wrong(ctx, s, err)
	}
	if bypass || fences {
		return fmt.Errorf("%w: %s: data role bypasses RLS or writes fences", ErrWrongShard, s.ID)
	}
	return nil
}

// wrong отличает «база ответила, но не то» от «база недоступна». Классы 08, 53
// и 57 — обрыв связи, нехватка ресурсов, остановка и запуск сервера: пройдёт
// само. Остальные коды (нет таблицы, нет прав, неверный пароль) — настройки.
func wrong(ctx context.Context, s Shard, err error) error {
	if ctx.Err() != nil {
		return err
	}
	code := pgkit.Code(err)
	outage := code == "" || strings.HasPrefix(code, "08") || strings.HasPrefix(code, "53") || strings.HasPrefix(code, "57")
	if !outage || errors.Is(err, pgkit.ErrNotApplied) || errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("%w: %s: %w", ErrWrongShard, s.ID, err)
	}
	return err
}

// Attacher подключает шарды. Сервис стартует, когда готов хотя бы один;
// остальные закрыты в Gates, пока не поднимутся и не пройдут те же проверки.
type Attacher struct {
	Shards []Shard
	Gates  *Gates
	Log    *slog.Logger
	// Work — фоновая работа на подключённом шарде (ретранслятор).
	Work func(ctx context.Context, s Shard)
}

// First ждёт первый готовый шард, не дольше limit. Шард, который ответил и не
// прошёл проверки, останавливает запуск: это ошибка настроек, а не авария.
func (a *Attacher) First(ctx context.Context, limit time.Duration) error {
	deadline := time.Now().Add(limit)
	for {
		errs := make([]error, len(a.Shards))
		var wg sync.WaitGroup
		for i, s := range a.Shards {
			wg.Add(1)
			go func() { defer wg.Done(); errs[i] = a.try(ctx, s) }()
		}
		wg.Wait()
		ready := false
		for i, s := range a.Shards {
			if errors.Is(errs[i], ErrWrongShard) {
				return errs[i]
			}
			ready = ready || a.Gates.IsOpen(s.ID)
		}
		if ready {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("no shard is available: %w", errors.Join(errs...))
		}
		if !sleep(ctx, retryEvery) {
			return ctx.Err()
		}
	}
}

func (a *Attacher) try(ctx context.Context, s Shard) error {
	if err := Check(ctx, s); err != nil {
		a.Log.Warn("shard closed", "shard_id", s.ID, "err", err)
		return err
	}
	a.Gates.Open(s.ID)
	a.Log.Info("shard attached", "shard_id", s.ID)
	return nil
}

// Run ведёт каждый шард до конца ctx: ждёт подключения, затем запускает Work.
func (a *Attacher) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for _, s := range a.Shards {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !a.Gates.IsOpen(s.ID) {
				if !sleep(ctx, retryEvery) {
					return
				}
				_ = a.try(ctx, s)
			}
			a.Work(ctx, s)
		}()
	}
	wg.Wait()
}

// Ready — готовность копии: отвечает хотя бы один подключённый шард.
func (a *Attacher) Ready(ctx context.Context) error {
	errs := make(chan error, len(a.Shards))
	for _, s := range a.Shards {
		go func() {
			if !a.Gates.IsOpen(s.ID) {
				errs <- ErrShardClosed
				return
			}
			errs <- s.App.Ping(ctx)
		}()
	}
	var last error
	for range a.Shards {
		if last = <-errs; last == nil {
			return nil
		}
	}
	return last
}

func sleep(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}
