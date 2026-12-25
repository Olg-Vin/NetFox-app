package app

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

func Admin(ctx context.Context, pool *pgxpool.Pool, mode, file string) error {
	if mode == "import-legacy" {
		return ImportLegacy(ctx, pool, os.Getenv("LEGACY_DATABASE_URL"))
	}
	if mode != "freeze" && mode != "resume" && mode != "export" {
		return errors.New("unknown mode")
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer Rollback(tx)
	if _, err = tx.Exec(ctx, "select pg_advisory_xact_lock(7100)"); err != nil {
		return err
	}
	if mode != "export" {
		if _, err = tx.Exec(ctx, "update control set paused=$1", mode == "freeze"); err != nil {
			return err
		}
		return tx.Commit(ctx)
	}
	var paused bool
	if err = tx.QueryRow(ctx, "select paused from control for update").Scan(&paused); err != nil {
		return err
	}
	if !paused {
		return errors.New("freeze writes first")
	}
	// Этот lock исключает публикации в полете именно нашим владельцем журнала.
	if _, err = tx.Exec(ctx, "select pg_advisory_xact_lock(7101)"); err != nil {
		return err
	}
	var pending int
	if err = tx.QueryRow(ctx, "select count(*) from outbox_events where published_at is null").Scan(&pending); err != nil {
		return err
	}
	if pending != 0 {
		return fmt.Errorf("outbox not drained: %d; retry export, do not resume", pending)
	}
	broker, err := Broker()
	if err != nil {
		return err
	}
	defer broker.Close()
	boundary, err := EndOffset(ctx, broker)
	if err != nil {
		return err
	}
	out, err := os.OpenFile(file, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer out.Close()
	writer := bufio.NewWriter(out)
	header := Header{"teamboard-snapshot-v1", uuid.NewString(), Topic, map[int32]int64{0: boundary}}
	hash := sha256.New()
	encoder := json.NewEncoder(io.MultiWriter(writer, hash))
	if err = encoder.Encode(header); err != nil {
		return err
	}
	rows, err := tx.Query(ctx, "select tenant_id,id,project_id,title,status,priority,version from tasks order by tenant_id,id")
	if err != nil {
		return err
	}
	defer rows.Close()
	var count int64
	for rows.Next() {
		var state State
		if err = rows.Scan(&state.TenantID, &state.TaskID, &state.ProjectID, &state.Title, &state.Status, &state.Priority, &state.Version); err != nil {
			return err
		}
		if err = encoder.Encode(state); err != nil {
			return err
		}
		count++
		if count > 100000 {
			return errors.New("educational export limit 100000 rows")
		}
	}
	if err = rows.Err(); err != nil {
		return err
	}
	rows.Close()
	if err = json.NewEncoder(writer).Encode(Footer{hex.EncodeToString(hash.Sum(nil)), count}); err != nil {
		return err
	}
	if err = writer.Flush(); err != nil {
		return err
	}
	if err = out.Sync(); err != nil {
		return err
	}
	if err = tx.Commit(ctx); err != nil {
		return err
	}
	fmt.Printf("snapshot=%s rows=%d partition=0 next_offset=%d\n", header.ID, count, boundary)
	return nil
}
