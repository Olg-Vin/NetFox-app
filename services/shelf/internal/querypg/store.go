// Package querypg — витрина чтения на PostgreSQL. Каждый запрос — короткая
// транзакция только для чтения: SET LOCAL контекста зрителя для RLS, имя
// активного поколения, один SQL. Контекст зрителя не переживает транзакцию
// и не утекает к следующему запросу на том же соединении пула.
package querypg

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"plenka/shelf/internal/query"
)

type Store struct{ DB *pgxpool.Pool }

var _ query.Reader = Store{}

func rollback(tx pgx.Tx) { _ = tx.Rollback(context.Background()) }

func (s Store) begin(ctx context.Context, tenant uuid.UUID) (pgx.Tx, string, error) {
	tx, err := s.DB.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, "", err
	}
	var gen string
	err = tx.QueryRow(ctx, `SELECT set_config('plenka.user_id', $1, true), (SELECT generation FROM projection_meta WHERE singleton)`,
		tenant.String()).Scan(new(string), &gen)
	if err != nil {
		rollback(tx)
		return nil, "", err
	}
	return tx, gen, nil
}

const cardCols = `item_id, shelf_id, title_id, title_name, status, coalesce(priority, 3)::smallint, version`

func (s Store) Find(ctx context.Context, tenant, item uuid.UUID) (query.Card, error) {
	tx, gen, err := s.begin(ctx, tenant)
	if err != nil {
		return query.Card{}, err
	}
	defer rollback(tx)
	var c query.Card
	err = tx.QueryRow(ctx, `SELECT `+cardCols+` FROM item_projection
		WHERE generation=$1 AND tenant_id=$2 AND item_id=$3`, gen, tenant, item).
		Scan(&c.ItemID, &c.ShelfID, &c.TitleID, &c.TitleName, &c.Status, &c.Priority, &c.Version)
	if errors.Is(err, pgx.ErrNoRows) {
		return query.Card{}, query.ErrNotFound
	}
	if err != nil {
		return query.Card{}, err
	}
	return c, tx.Commit(ctx)
}

// List — курсор по неизменяемому item_id: следующая страница — item_id > after.
// Берём limit+1 строк: лишняя строка только доказывает, что страница не
// последняя, клиенту она не уходит; курсор — id последней отданной строки.
func (s Store) List(ctx context.Context, tenant, shelf uuid.UUID, status string, after uuid.UUID, limit int) (query.Page, error) {
	tx, gen, err := s.begin(ctx, tenant)
	if err != nil {
		return query.Page{}, err
	}
	defer rollback(tx)
	rows, err := tx.Query(ctx, `SELECT `+cardCols+` FROM item_projection
		WHERE generation=$1 AND tenant_id=$2 AND shelf_id=$3 AND ($4 = '' OR status = $4) AND item_id > $5
		ORDER BY item_id LIMIT $6`, gen, tenant, shelf, status, after, limit+1)
	if err != nil {
		return query.Page{}, err
	}
	defer rows.Close()
	page := query.Page{Items: make([]query.Card, 0, limit+1), Projection: gen}
	for rows.Next() {
		var c query.Card
		if err := rows.Scan(&c.ItemID, &c.ShelfID, &c.TitleID, &c.TitleName, &c.Status, &c.Priority, &c.Version); err != nil {
			return query.Page{}, err
		}
		page.Items = append(page.Items, c)
	}
	if err := rows.Err(); err != nil {
		return query.Page{}, err
	}
	rows.Close()
	if len(page.Items) > limit {
		page.Items = page.Items[:limit]
		page.NextAfter = page.Items[limit-1].ItemID.String()
	}
	return page, tx.Commit(ctx)
}

// Counts — оба счётчика одним проходом (FILTER), без выгрузки карточек.
func (s Store) Counts(ctx context.Context, tenant, shelf uuid.UUID) (int64, int64, error) {
	tx, gen, err := s.begin(ctx, tenant)
	if err != nil {
		return 0, 0, err
	}
	defer rollback(tx)
	var planned, watched int64
	err = tx.QueryRow(ctx, `SELECT count(*) FILTER (WHERE status='planned'), count(*) FILTER (WHERE status='watched')
		FROM item_projection WHERE generation=$1 AND tenant_id=$2 AND shelf_id=$3`, gen, tenant, shelf).Scan(&planned, &watched)
	if err != nil {
		return 0, 0, err
	}
	return planned, watched, tx.Commit(ctx)
}
