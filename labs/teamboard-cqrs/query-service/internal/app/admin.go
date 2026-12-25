package app

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Читаем максимум одну строку за раз. Footer обнаруживает обрезанный экспорт.
func Snapshot(file string, begin func(Header) error, row func(State) error) (Header, error) {
	f, err := os.Open(file)
	if err != nil {
		return Header{}, err
	}
	defer f.Close()
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 4096), 64<<10)
	var h Header
	if !scanner.Scan() {
		return h, errors.New("missing header")
	}
	hash := sha256.New()
	if _, err = hash.Write(scanner.Bytes()); err != nil {
		return h, err
	}
	if _, err = hash.Write([]byte{'\n'}); err != nil {
		return h, err
	}
	if err = json.Unmarshal(scanner.Bytes(), &h); err != nil {
		return h, err
	}
	boundary, ok := h.Offsets[0]
	if h.Format != "teamboard-snapshot-v1" || h.ID == "" || h.Topic != Topic || len(h.Offsets) != 1 || !ok || boundary < 0 {
		return h, errors.New("invalid snapshot header")
	}
	if err = begin(h); err != nil {
		return h, err
	}
	var count int64
	last := ""
	for scanner.Scan() {
		raw := scanner.Bytes()
		var footer Footer
		if err = json.Unmarshal(raw, &footer); err != nil {
			return h, err
		}
		if footer.SHA256 != "" {
			if footer.Rows != count || footer.SHA256 != hex.EncodeToString(hash.Sum(nil)) {
				return h, errors.New("snapshot checksum mismatch")
			}
			if scanner.Scan() {
				return h, errors.New("data after footer")
			}
			return h, scanner.Err()
		}
		var state State
		if err = json.Unmarshal(raw, &state); err != nil {
			return h, err
		}
		key := state.TenantID.String() + state.TaskID.String()
		if state.TenantID == uuid.Nil || state.TaskID == uuid.Nil || state.ProjectID == uuid.Nil || state.Title == "" || state.Version < 1 || (state.Status != "open" && state.Status != "done") || (last != "" && key <= last) {
			return h, errors.New("invalid or unordered snapshot row")
		}
		last = key
		count++
		if count > 100000 {
			return h, errors.New("educational import limit")
		}
		if _, err = hash.Write(raw); err != nil {
			return h, err
		}
		if _, err = hash.Write([]byte{'\n'}); err != nil {
			return h, err
		}
		if err = row(state); err != nil {
			return h, err
		}
	}
	if err = scanner.Err(); err != nil {
		return h, err
	}
	return h, errors.New("missing footer")
}
func Admin(ctx context.Context, pool *pgxpool.Pool, mode, target, file string) error {
	if target != "v1" && target != "v2" {
		return errors.New("target v1/v2 required")
	}
	if mode != "rebuild" && mode != "reconcile" && mode != "switch" {
		return errors.New("unknown mode")
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer Rollback(tx)
	if _, err = tx.Exec(ctx, "select pg_advisory_xact_lock(7102)"); err != nil {
		return err
	}
	var active string
	if err = tx.QueryRow(ctx, "select generation from active_projection for update").Scan(&active); err != nil {
		return err
	}
	if mode == "rebuild" && active == target {
		return errors.New("cannot rebuild active projection")
	}
	var count int64
	header, err := Snapshot(file, func(h Header) error {
		if mode != "rebuild" {
			return nil
		}
		// Переиспользуется только неактивная версия, все ее состояния меняются атомарно.
		for _, table := range []string{"failures", "inbox", "progress", "task_projection", "generations"} {
			if _, err := tx.Exec(ctx, "delete from "+table+" where generation=$1", target); err != nil {
				return err
			}
		}
		if _, err := tx.Exec(ctx, "insert into generations values($1,$2,$3)", target, h.ID, h.Offsets[0]); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, "insert into progress values($1,0,$2)", target, h.Offsets[0])
		return err
	}, func(s State) error {
		count++
		if mode == "rebuild" {
			_, err := tx.Exec(ctx, "insert into task_projection(generation,tenant_id,task_id,project_id,title,status,priority,version,baseline) values($1,$2,$3,$4,$5,$6,$7,$8,$8)", target, s.TenantID, s.TaskID, s.ProjectID, s.Title, s.Status, s.Priority, s.Version)
			return err
		}
		var got State
		err := tx.QueryRow(ctx, "select tenant_id,task_id,project_id,title,status,priority,version from task_projection where generation=$1 and tenant_id=$2 and task_id=$3", target, s.TenantID, s.TaskID).Scan(&got.TenantID, &got.TaskID, &got.ProjectID, &got.Title, &got.Status, &got.Priority, &got.Version)
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("missing: %s/%s", s.TenantID, s.TaskID)
		}
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(s, got) {
			return fmt.Errorf("mismatch: %s/%s expected=%+v got=%+v", s.TenantID, s.TaskID, s, got)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if mode != "rebuild" {
		var actual, next int64
		if err = tx.QueryRow(ctx, "select count(*) from task_projection where generation=$1", target).Scan(&actual); err != nil {
			return err
		}
		if actual != count {
			return fmt.Errorf("extra projection rows: %d", actual-count)
		}
		if err = tx.QueryRow(ctx, "select next_offset from progress where generation=$1 and partition=0", target).Scan(&next); err != nil {
			return err
		}
		if next != header.Offsets[0] {
			return fmt.Errorf("not at snapshot boundary: next=%d want=%d", next, header.Offsets[0])
		}
	}
	if mode == "switch" {
		broker, err := Broker()
		if err != nil {
			return err
		}
		defer broker.Close()
		end, err := EndOffset(ctx, broker)
		if err != nil {
			return err
		}
		if end != header.Offsets[0] {
			return errors.New("journal advanced: take a fresh frozen export and reconcile again")
		}
		if _, err = tx.Exec(ctx, "update active_projection set generation=$1", target); err != nil {
			return err
		}
	}
	if err = tx.Commit(ctx); err != nil {
		return err
	}
	fmt.Printf("%s target=%s rows=%d boundary=%d verified\n", mode, target, count, header.Offsets[0])
	return nil
}
