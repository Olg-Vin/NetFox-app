package sharding

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"plenka/shelf/internal/command"
)

var (
	ErrUnknownTenant = routeErr{"unknown tenant placement", command.ErrTenantNotPlaced}
	ErrNotLoaded     = routeErr{"topology is not loaded", command.ErrTenantMoving}
	ErrBadSnapshot   = errors.New("invalid topology snapshot")
)

// routeErr — ошибка маршрута со своим текстом, которая для прикладного
// слоя совпадает с ошибкой command (errors.Is): адаптер HTTP проверяет
// command.ErrTenantNotPlaced и command.ErrTenantMoving и не импортирует
// этот пакет.
type routeErr struct {
	msg  string
	kind error
}

func (e routeErr) Error() string        { return e.msg }
func (e routeErr) Is(target error) bool { return target == e.kind }

type TenantPlacement struct {
	Bucket           int
	DedicatedShardID string
	Epoch            int64
	State            string // active | moving | blocked
}

// Snapshot — неизменяемый после публикации снимок топологии.
type Snapshot struct {
	Version int64
	Buckets [BucketCount]string
	Enabled map[string]bool // физические шарды каталога и их флаг enabled
	Tenants map[uuid.UUID]TenantPlacement
}

type Route struct {
	TenantID uuid.UUID
	Bucket   int
	ShardID  string
	Epoch    int64
	Pool     *pgxpool.Pool
}

// Source — откуда брать снимок: каталог в PostgreSQL или тестовый источник.
type Source interface {
	Load(ctx context.Context) (*Snapshot, error)
}

type Router struct {
	src     Source
	pools   map[string]*pgxpool.Pool
	current atomic.Pointer[Snapshot]
}

// NewRouter копирует карту пулов: снаружи её не поменяют на лету.
func NewRouter(src Source, pools map[string]*pgxpool.Pool) *Router {
	own := make(map[string]*pgxpool.Pool, len(pools))
	for id, p := range pools {
		own[id] = p
	}
	return &Router{src: src, pools: own}
}

// Validate отвергает снимок, по которому нельзя маршрутизировать: пропущен
// бакет, бакет или выделенный шард ссылается на неизвестный или выключенный
// шард, бакет зрителя в каталоге не совпадает с BucketFor.
func Validate(s *Snapshot, known map[string]*pgxpool.Pool) error {
	if s == nil || s.Version <= 0 {
		return fmt.Errorf("%w: no version", ErrBadSnapshot)
	}
	usable := func(id string) bool {
		_, ok := known[id]
		return ok && s.Enabled[id]
	}
	for b, id := range s.Buckets {
		if id == "" {
			return fmt.Errorf("%w: bucket %d has no shard", ErrBadSnapshot, b)
		}
		if !usable(id) {
			return fmt.Errorf("%w: bucket %d references unknown or disabled shard %q", ErrBadSnapshot, b, id)
		}
	}
	for t, p := range s.Tenants {
		if p.Bucket < 0 || p.Bucket >= BucketCount {
			return fmt.Errorf("%w: tenant %s has invalid bucket %d", ErrBadSnapshot, t, p.Bucket)
		}
		if got := BucketFor(t); got != p.Bucket {
			return fmt.Errorf("%w: tenant %s catalog bucket=%d computed=%d", ErrBadSnapshot, t, p.Bucket, got)
		}
		if p.DedicatedShardID != "" && !usable(p.DedicatedShardID) {
			return fmt.Errorf("%w: tenant %s dedicated to unknown or disabled shard %q", ErrBadSnapshot, t, p.DedicatedShardID)
		}
		if p.Epoch <= 0 {
			return fmt.Errorf("%w: tenant %s epoch %d", ErrBadSnapshot, t, p.Epoch)
		}
	}
	return nil
}

// Reload загружает, проверяет и публикует снимок. Более старую версию не
// публикует: медленная горутина не затрёт свежий снимок старым.
func (r *Router) Reload(ctx context.Context) error {
	s, err := r.src.Load(ctx)
	if err != nil {
		return err
	}
	if err := Validate(s, r.pools); err != nil {
		return err
	}
	return r.publish(s)
}

func (r *Router) publish(s *Snapshot) error {
	for {
		cur := r.current.Load()
		if cur != nil {
			if s.Version < cur.Version {
				return fmt.Errorf("refuse topology downgrade %d -> %d", cur.Version, s.Version)
			}
			if s.Version == cur.Version {
				return nil
			}
		}
		if r.current.CompareAndSwap(cur, s) {
			return nil
		}
	}
}

// Version — версия опубликованного снимка (0 — нет снимка).
func (r *Router) Version() int64 {
	if s := r.current.Load(); s != nil {
		return s.Version
	}
	return 0
}

// RouteTenant — маршрут из памяти, без обращения к каталогу.
func (r *Router) RouteTenant(tenant uuid.UUID) (Route, error) {
	s := r.current.Load()
	if s == nil {
		return Route{}, ErrNotLoaded
	}
	p, ok := s.Tenants[tenant]
	if !ok || p.State == "blocked" {
		return Route{}, ErrUnknownTenant
	}
	shard := s.Buckets[p.Bucket]
	if p.DedicatedShardID != "" {
		shard = p.DedicatedShardID
	}
	return Route{TenantID: tenant, Bucket: p.Bucket, ShardID: shard, Epoch: p.Epoch, Pool: r.pools[shard]}, nil
}

// Run перечитывает каталог раз в every; ошибка оставляет прежний снимок.
func (r *Router) Run(ctx context.Context, every time.Duration, onErr func(error)) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := r.Reload(ctx); err != nil && onErr != nil {
				onErr(err)
			}
		}
	}
}

// Catalog — снимок из схемы routing. Все запросы — в одной транзакции
// REPEATABLE READ только для чтения: версия и строки из одного состояния.
type Catalog struct{ DB *pgxpool.Pool }

func (c Catalog) Load(ctx context.Context) (*Snapshot, error) {
	tx, err := c.DB.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, err
	}
	defer func() {
		rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer cancel()
		_ = tx.Rollback(rctx)
	}()
	s := &Snapshot{Enabled: map[string]bool{}, Tenants: map[uuid.UUID]TenantPlacement{}}
	if err := tx.QueryRow(ctx, `SELECT version FROM topology_meta WHERE singleton`).Scan(&s.Version); err != nil {
		return nil, err
	}
	rows, err := tx.Query(ctx, `SELECT shard_id, enabled FROM physical_shards`)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var id string
		var on bool
		if err := rows.Scan(&id, &on); err != nil {
			rows.Close()
			return nil, err
		}
		s.Enabled[id] = on
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	rows, err = tx.Query(ctx, `SELECT bucket_id, shard_id FROM bucket_placements ORDER BY bucket_id`)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var b int
		var id string
		if err := rows.Scan(&b, &id); err != nil {
			rows.Close()
			return nil, err
		}
		if b < 0 || b >= BucketCount {
			rows.Close()
			return nil, fmt.Errorf("%w: bucket %d", ErrBadSnapshot, b)
		}
		s.Buckets[b] = id
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	rows, err = tx.Query(ctx, `SELECT tenant_id, bucket_id, coalesce(dedicated_shard_id, ''), epoch, state FROM tenant_placements`)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var t uuid.UUID
		var p TenantPlacement
		if err := rows.Scan(&t, &p.Bucket, &p.DedicatedShardID, &p.Epoch, &p.State); err != nil {
			rows.Close()
			return nil, err
		}
		s.Tenants[t] = p
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return s, tx.Commit(ctx)
}
