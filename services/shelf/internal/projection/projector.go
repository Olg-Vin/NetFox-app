// Package projection — проектор: события shelf.items.v1 → витрина чтения.
//
// Inbox, изменение витрины и позиция чтения (через фиксацию смещения
// после коммита) — одна локальная транзакция плюс подтверждение после неё.
// Проектор не проверяет бизнес-правила (их проверил сервис команд), только
// техническую корректность события. Битое событие или скачок версии
// останавливают поток: запись не пропускается и не уходит в DLQ, иначе в
// истории пункта появилась бы незаметная дыра.
package projection

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"

	"plenka/contracts/events"
	"plenka/shelf/internal/contract"
)

// ErrContract — событие нарушает контракт: повтор не поможет, нужен человек.
var ErrContract = errors.New("event contract violation")

type Position struct {
	Topic     string
	Partition int32
	Offset    int64
}

type Projector struct {
	DB  *pgxpool.Pool // роль проектора (владелец схемы чтения)
	Log *slog.Logger
}

// Outcome — что сделало применение события.
type Outcome string

const (
	Applied   Outcome = "applied"
	Duplicate Outcome = "duplicate"
)

func decode(key, raw []byte) (events.Envelope, contract.ItemSnapshot, error) {
	var env events.Envelope
	var snap contract.ItemSnapshot
	if err := json.Unmarshal(raw, &env); err != nil {
		return env, snap, fmt.Errorf("%w: envelope: %v", ErrContract, err)
	}
	if _, err := uuid.Parse(env.ID); err != nil || env.Version != 1 {
		return env, snap, fmt.Errorf("%w: event id or schema version", ErrContract)
	}
	if err := json.Unmarshal(env.Data, &snap); err != nil {
		return env, snap, fmt.Errorf("%w: data: %v", ErrContract, err)
	}
	switch {
	case env.Type == contract.ItemAdded && env.Revision == 1 && snap.Status == "planned":
	case env.Type == contract.ItemWatched && env.Revision == 2 && snap.Status == "watched":
	default:
		return env, snap, fmt.Errorf("%w: type %s revision %d status %s", ErrContract, env.Type, env.Revision, snap.Status)
	}
	for _, id := range []string{snap.ItemID, snap.ShelfID, snap.TenantID, snap.TitleID} {
		if _, err := uuid.Parse(id); err != nil {
			return env, snap, fmt.Errorf("%w: bad id %q", ErrContract, id)
		}
	}
	if env.Aggregate != snap.ItemID || string(key) != snap.ItemID {
		return env, snap, fmt.Errorf("%w: key/aggregate mismatch", ErrContract)
	}
	return env, snap, nil
}

// Apply применяет одно событие в одной транзакции.
func (p Projector) Apply(ctx context.Context, key, raw []byte, pos Position) (Outcome, error) {
	env, snap, err := decode(key, raw)
	if err != nil {
		return "", err
	}
	hash := sha256.Sum256(raw)
	var out Outcome
	err = pgx.BeginFunc(ctx, p.DB, func(tx pgx.Tx) error {
		var gen string
		if err := tx.QueryRow(ctx, `SELECT set_config('plenka.projector','on',true),
			(SELECT generation FROM projection_meta WHERE singleton)`).Scan(new(string), &gen); err != nil {
			return err
		}
		// события одного пункта — строго по очереди
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, snap.ItemID); err != nil {
			return err
		}
		var old []byte
		err := tx.QueryRow(ctx, `SELECT payload_hash FROM inbox WHERE event_id=$1`, env.ID).Scan(&old)
		if err == nil {
			if !bytes.Equal(old, hash[:]) {
				return fmt.Errorf("%w: event %s reused with changed payload", ErrContract, env.ID)
			}
			out = Duplicate
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		var current int64
		err = tx.QueryRow(ctx, `SELECT version FROM item_projection WHERE generation=$1 AND tenant_id=$2 AND item_id=$3`,
			gen, snap.TenantID, snap.ItemID).Scan(&current)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if env.Revision != current+1 {
			return fmt.Errorf("%w: version gap: have %d, received %d", ErrContract, current, env.Revision)
		}
		var prio *int
		if snap.Priority > 0 {
			prio = &snap.Priority
		}
		if _, err := tx.Exec(ctx, `INSERT INTO item_projection(generation, tenant_id, item_id, shelf_id, title_id, title_name, status, priority, version, changed_at)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
			ON CONFLICT (generation, tenant_id, item_id) DO UPDATE SET status=EXCLUDED.status, priority=EXCLUDED.priority,
				title_name=EXCLUDED.title_name, version=EXCLUDED.version, changed_at=EXCLUDED.changed_at`,
			gen, snap.TenantID, snap.ItemID, snap.ShelfID, snap.TitleID, snap.TitleName, snap.Status, prio, env.Revision, snap.ChangedAt); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO inbox(event_id, payload_hash, item_id, version, topic, partition_id, offset_id)
			VALUES ($1,$2,$3,$4,$5,$6,$7)`, env.ID, hash[:], snap.ItemID, env.Revision, pos.Topic, pos.Partition, pos.Offset); err != nil {
			return err
		}
		out = Applied
		return nil
	})
	return out, err
}

// Run читает топик и применяет события. Смещение фиксируется только после
// коммита транзакции; при любой ошибке та же запись повторяется через
// паузу, следующие не обгоняют её.
func (p Projector) Run(ctx context.Context, cl *kgo.Client) {
	defer cl.AllowRebalance()
	for ctx.Err() == nil {
		fetches := cl.PollRecords(ctx, 50)
		if ctx.Err() != nil {
			return
		}
		fetches.EachError(func(t string, part int32, err error) {
			p.Log.Warn("kafka fetch", "topic", t, "partition", part, "err", err)
		})
		for _, rec := range fetches.Records() {
			for attempt := 1; ctx.Err() == nil; attempt++ {
				actx, cancel := context.WithTimeout(ctx, 2*time.Second)
				out, err := p.Apply(actx, rec.Key, rec.Value, Position{rec.Topic, rec.Partition, rec.Offset})
				cancel()
				if err == nil {
					cctx, stop := context.WithTimeout(ctx, 2*time.Second)
					err = cl.CommitRecords(cctx, rec)
					stop()
				}
				if err == nil {
					p.Log.Info("event projected", "partition", rec.Partition, "offset", rec.Offset, "item", string(rec.Key), "outcome", out)
					break
				}
				lvl := slog.LevelWarn
				if errors.Is(err, ErrContract) {
					lvl = slog.LevelError
				}
				p.Log.Log(ctx, lvl, "projection blocked; record not skipped", "partition", rec.Partition, "offset", rec.Offset, "attempt", attempt, "err", err)
				select {
				case <-ctx.Done():
					return
				case <-time.After(time.Duration(min(attempt, 5)) * time.Second):
				}
			}
		}
		cl.AllowRebalance()
	}
}
