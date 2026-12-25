package sharding

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"plenka/shelf/internal/command"
)

// ErrStaleRoute — маршрут устарел или запись зрителю на шарде закрыта.
var ErrStaleRoute error = routeErr{"stale or fenced tenant route", command.ErrTenantMoving}

// Fence — защитное отсечение внутри транзакции на шарде: контекст RLS
// зрителя и проверка барьера. Процесс со старым снимком не запишет на
// шард, с которого зритель уже уехал: там барьер закрыт или эпоха другая.
func Fence(ctx context.Context, tx pgx.Tx, r Route) error {
	if _, err := tx.Exec(ctx, `SELECT set_config('plenka.user_id', $1, true)`, r.TenantID.String()); err != nil {
		return err
	}
	var epoch int64
	var writable bool
	err := tx.QueryRow(ctx, `SELECT epoch, writable FROM tenant_fences WHERE tenant_id = $1`, r.TenantID).Scan(&epoch, &writable)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("no fence for tenant on %s: %w", r.ShardID, ErrStaleRoute)
	}
	if err != nil {
		return err
	}
	if epoch != r.Epoch || !writable {
		return fmt.Errorf("route epoch=%d shard epoch=%d writable=%t: %w", r.Epoch, epoch, writable, ErrStaleRoute)
	}
	return nil
}

// WithRouteTx — транзакция зрителя на его шарде с проверкой барьера.
func WithRouteTx(ctx context.Context, r Route, opts pgx.TxOptions, fn func(pgx.Tx) error) error {
	if r.Pool == nil {
		return fmt.Errorf("no pool for shard %q", r.ShardID)
	}
	return pgx.BeginTxFunc(ctx, r.Pool, opts, func(tx pgx.Tx) error {
		if err := Fence(ctx, tx, r); err != nil {
			return err
		}
		return fn(tx)
	})
}
