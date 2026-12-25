// Package commandpg — адаптер хранилища сервиса команд на PostgreSQL.
//
// Каждая команда — одна SERIALIZABLE-транзакция: журнал команд
// (идемпотентность), проверка инварианта по свежему состоянию, изменение
// пункта и событие в outbox. Сетевых вызовов внутри нет. При конфликте
// сериализации или взаимоблокировке транзакция повторяется целиком, не
// больше MaxAttempts раз и не дольше дедлайна контекста HTTP-запроса.
package commandpg

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"plenka/kit/outbox"
	"plenka/kit/pgkit"
	"plenka/shelf/internal/command"
	"plenka/shelf/internal/contract"
	"plenka/shelf/internal/sharding"
	"plenka/shelf/internal/shelf"
)

// Ошибки прикладного слоя: адаптер HTTP проверяет их по пакету command и не
// зависит от адаптера хранилища (ПКП-7).
var (
	ErrKeyReused = command.ErrKeyReused
	ErrBusy      = command.ErrBusy
)

type Store struct {
	DB *pgxpool.Pool
	// Router — шардированный режим (РХД-07): пул выбирается по зрителю, в
	// транзакции проверяется барьер. nil — одна база DB.
	Router *sharding.Router
	// Gates — места и признак «подключён» у каждого шарда. nil — без предела
	// (тесты и замер).
	Gates       *sharding.Gates
	MaxAttempts int
	// Retries — счётчик повторов транзакции (для журнала и тестов).
	Retries *atomic.Int64
}

var _ command.Writer = Store{}

func (s Store) attempts() int {
	if s.MaxAttempts > 0 {
		return s.MaxAttempts
	}
	return 5
}

// tx — SERIALIZABLE с повтором только по 40001/40P01.
func (s Store) tx(ctx context.Context, tenant uuid.UUID, fn func(pgx.Tx) error) error {
	var err error
	opts := pgx.TxOptions{IsoLevel: pgx.Serializable}
	for i := 0; i < s.attempts(); i++ {
		if s.Router != nil {
			// маршрут берём заново на каждую попытку: снимок мог обновиться
			route, rerr := s.Router.RouteTenant(tenant)
			if rerr != nil {
				return rerr
			}
			err = s.onShard(ctx, route, opts, fn)
		} else {
			err = pgx.BeginTxFunc(ctx, s.DB, opts, func(tx pgx.Tx) error {
				if err := pgkit.AsUser(ctx, tx, tenant.String()); err != nil {
					return err
				}
				return fn(tx)
			})
		}
		// Два одновременных запроса с одним ключом: проигравший упирается в
		// первичный ключ журнала — тоже повторяем, повтор найдёт ответ.
		if !pgkit.Retryable(err) && pgkit.Constraint(err) != "command_requests_pkey" {
			return err
		}
		if s.Retries != nil {
			s.Retries.Add(1)
		}
		back := time.Duration(1<<i)*5*time.Millisecond + time.Duration(rand.IntN(10))*time.Millisecond
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(back):
		}
	}
	return fmt.Errorf("%w: %v", ErrBusy, err)
}

// onShard — одна попытка на шарде зрителя. Место занято только на время
// попытки: паузу перед повтором команда пережидает без него.
func (s Store) onShard(ctx context.Context, route sharding.Route, opts pgx.TxOptions, fn func(pgx.Tx) error) error {
	if s.Gates != nil {
		leave, err := s.Gates.Enter(route.ShardID)
		if err != nil {
			return err
		}
		defer leave()
	}
	return sharding.WithRouteTx(ctx, route, opts, fn)
}

func hashOf(op string, v any) []byte {
	b, _ := json.Marshal(v)
	h := sha256.Sum256(append([]byte(op+"\n"), b...))
	return h[:]
}

// replay ищет ключ в журнале. found=false — команда новая.
func replay(ctx context.Context, tx pgx.Tx, tenant uuid.UUID, key, op string, hash []byte) (command.Result, bool, error) {
	var gotOp string
	var gotHash []byte
	var outcome string
	var raw []byte
	err := tx.QueryRow(ctx, `SELECT operation, request_hash, outcome, response FROM command_requests
		WHERE tenant_id=$1 AND key=$2`, tenant, key).Scan(&gotOp, &gotHash, &outcome, &raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return command.Result{}, false, nil
	}
	if err != nil {
		return command.Result{}, false, err
	}
	if gotOp != op || string(gotHash) != string(hash) {
		return command.Result{}, true, ErrKeyReused
	}
	var r command.Receipt
	if err := json.Unmarshal(raw, &r); err != nil {
		return command.Result{}, true, err
	}
	return command.Result{Outcome: command.Outcome(outcome), Receipt: r, Replay: true}, true, nil
}

func remember(ctx context.Context, tx pgx.Tx, tenant uuid.UUID, key, op string, hash []byte, res command.Result) error {
	raw, _ := json.Marshal(res.Receipt)
	_, err := tx.Exec(ctx, `INSERT INTO command_requests(tenant_id, key, operation, request_hash, outcome, response)
		VALUES ($1,$2,$3,$4,$5,$6)`, tenant, key, op, hash, string(res.Outcome), raw)
	return err
}

func (s Store) CreateShelf(ctx context.Context, tenant uuid.UUID, key string, c shelf.NewShelf) (command.Result, error) {
	const op = "create_shelf"
	hash := hashOf(op, c)
	var res command.Result
	err := s.tx(ctx, tenant, func(tx pgx.Tx) error {
		var found bool
		var err error
		if res, found, err = replay(ctx, tx, tenant, key, op, hash); found || err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `INSERT INTO shelves(tenant_id, id, name, max_planned) VALUES ($1,$2,$3,$4)
			ON CONFLICT DO NOTHING`, tenant, c.ID, c.Name, c.MaxPlanned)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return shelf.ErrAlreadyOnShelf
		}
		res = command.Result{Outcome: command.Created, Receipt: command.Receipt{ID: c.ID.String(), Version: 1}}
		return remember(ctx, tx, tenant, key, op, hash, res)
	})
	return res, err
}

func (s Store) AddItem(ctx context.Context, tenant uuid.UUID, key string, c shelf.NewItem) (command.Result, error) {
	const op = "add_item"
	hash := hashOf(op, c)
	var res command.Result
	err := s.tx(ctx, tenant, func(tx pgx.Tx) error {
		var found bool
		var err error
		if res, found, err = replay(ctx, tx, tenant, key, op, hash); found || err != nil {
			return err
		}
		var maxPlanned, planned int
		err = tx.QueryRow(ctx, `SELECT s.max_planned,
			(SELECT count(*) FROM items i WHERE i.tenant_id = s.tenant_id AND i.shelf_id = s.id AND i.status = 'planned')
			FROM shelves s WHERE s.tenant_id=$1 AND s.id=$2`, tenant, c.ShelfID).Scan(&maxPlanned, &planned)
		if errors.Is(err, pgx.ErrNoRows) {
			return shelf.ErrNotFound
		}
		if err != nil {
			return err
		}
		if err := shelf.CanAdd(planned, maxPlanned); err != nil {
			return err
		}
		now := time.Now().UTC()
		var prio *int
		if c.Priority > 0 {
			prio = &c.Priority
		}
		_, err = tx.Exec(ctx, `INSERT INTO items(id, tenant_id, shelf_id, title_id, title_name, priority, status, version, created_at, updated_at)
			VALUES ($1,$2,$3,$4,$5,$6,'planned',1,$7,$7)`, c.ID, tenant, c.ShelfID, c.TitleID, c.TitleName, prio, now)
		switch pgkit.Constraint(err) {
		case "":
		case "items_title_once":
			return shelf.ErrAlreadyOnShelf
		case "items_pkey":
			return shelf.ErrAlreadyOnShelf
		default:
			return err
		}
		if err != nil {
			return err
		}
		res = command.Result{Outcome: command.Created, Receipt: command.Receipt{ID: c.ID.String(), Status: shelf.Planned, Version: 1}}
		if err := remember(ctx, tx, tenant, key, op, hash, res); err != nil {
			return err
		}
		return emit(ctx, tx, contract.ItemAdded, 1, key, contract.ItemSnapshot{ItemID: c.ID.String(), ShelfID: c.ShelfID.String(),
			TenantID: tenant.String(), TitleID: c.TitleID.String(), TitleName: c.TitleName, Priority: c.Priority,
			Status: shelf.Planned, ChangedAt: now})
	})
	return res, err
}

func (s Store) MarkWatched(ctx context.Context, tenant uuid.UUID, key string, c command.MarkWatched) (command.Result, error) {
	const op = "mark_watched"
	hash := hashOf(op, c)
	var res command.Result
	err := s.tx(ctx, tenant, func(tx pgx.Tx) error {
		var found bool
		var err error
		if res, found, err = replay(ctx, tx, tenant, key, op, hash); found || err != nil {
			return err
		}
		var snap contract.ItemSnapshot
		var version int64
		var prio *int
		var shelfID, titleID uuid.UUID
		err = tx.QueryRow(ctx, `UPDATE items SET status='watched', version=version+1, updated_at=clock_timestamp()
			WHERE tenant_id=$1 AND id=$2 AND status='planned' AND version=$3
			RETURNING shelf_id, title_id, title_name, priority, version, updated_at`,
			tenant, c.ItemID, c.ExpectedVersion).Scan(&shelfID, &titleID, &snap.TitleName, &prio, &version, &snap.ChangedAt)
		if errors.Is(err, pgx.ErrNoRows) {
			var exists bool
			if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM items WHERE tenant_id=$1 AND id=$2)`, tenant, c.ItemID).Scan(&exists); err != nil {
				return err
			}
			if !exists {
				return shelf.ErrNotFound
			}
			return shelf.ErrStaleVersion
		}
		if err != nil {
			return err
		}
		snap.ItemID, snap.ShelfID, snap.TenantID, snap.TitleID, snap.Status = c.ItemID.String(), shelfID.String(), tenant.String(), titleID.String(), shelf.Watched
		if prio != nil {
			snap.Priority = *prio
		}
		res = command.Result{Outcome: command.Done, Receipt: command.Receipt{ID: c.ItemID.String(), Status: shelf.Watched, Version: version}}
		if err := remember(ctx, tx, tenant, key, op, hash, res); err != nil {
			return err
		}
		return emit(ctx, tx, contract.ItemWatched, version, key, snap)
	})
	return res, err
}

func emit(ctx context.Context, tx pgx.Tx, typ string, version int64, key string, snap contract.ItemSnapshot) error {
	_, err := outbox.Put(ctx, tx, outbox.Event{Topic: contract.Topic, Source: "shelf-command", Type: typ,
		Aggregate: snap.ItemID, Revision: version, Correlation: key, Data: snap})
	return err
}
