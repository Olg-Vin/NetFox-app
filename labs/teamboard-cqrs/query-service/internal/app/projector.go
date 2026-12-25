package app

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
)

var ErrPoison = errors.New("invalid event contract")
var ErrGap = errors.New("aggregate version gap or conflict")
var ErrGeneration = errors.New("generation changed")

type Created struct {
	ProjectID uuid.UUID `json:"project_id"`
	Title     string    `json:"title"`
	Status    string    `json:"status"`
	Priority  *int16    `json:"priority,omitempty"`
}

func Decode(raw []byte) (Envelope, Created, error) {
	var e Envelope
	var p Created
	bad := func() (Envelope, Created, error) { return Envelope{}, Created{}, ErrPoison }
	if len(raw) > 64<<10 || json.Unmarshal(raw, &e) != nil {
		return bad()
	}
	if e.EventID == uuid.Nil || e.TenantID == uuid.Nil || e.AggregateID == uuid.Nil || e.AggregateType != "task" || e.SchemaVersion != 1 || e.AggregateVersion < 1 || e.OccurredAt.IsZero() {
		return bad()
	}
	switch e.EventType {
	case "task.created":
		if json.Unmarshal(e.Payload, &p) != nil || p.ProjectID == uuid.Nil || strings.TrimSpace(p.Title) == "" || len([]rune(p.Title)) > 200 || p.Status != "open" || e.AggregateVersion != 1 {
			return bad()
		}
		if p.Priority != nil && (*p.Priority < 1 || *p.Priority > 5) {
			return bad()
		}
	case "task.completed":
		if json.Unmarshal(e.Payload, &p) != nil || p.Status != "done" || e.AggregateVersion < 2 {
			return bad()
		}
	default:
		return bad()
	}
	return e, p, nil
}
func Digest(raw []byte) (string, error) {
	var v any
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	if err := d.Decode(&v); err != nil {
		return "", err
	}
	canonical, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(canonical)
	return hex.EncodeToString(sum[:]), nil
}

type Projector struct {
	DB           *pgxpool.Pool
	Generation   string
	SnapshotID   string
	BeforeCommit func() error
}

func (p Projector) Apply(ctx context.Context, raw []byte, offset int64) (bool, error) {
	e, body, err := Decode(raw)
	if err != nil {
		return false, err
	}
	digest, err := Digest(raw)
	if err != nil {
		return false, err
	}
	tx, err := p.DB.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer Rollback(tx)
	// Одна ограниченная полоса записи защищает также отсутствующую первую строку.
	// Это сознательная цена простоты, а не масштабируемый алгоритм по всем арендаторам.
	if _, err = tx.Exec(ctx, "select pg_advisory_xact_lock(7102)"); err != nil {
		return false, err
	}
	var snapshot string
	if err = tx.QueryRow(ctx, "select snapshot_id from generations where generation=$1", p.Generation).Scan(&snapshot); err != nil {
		return false, err
	}
	if snapshot != p.SnapshotID {
		return false, ErrGeneration
	}
	if offset >= 0 {
		var next int64
		if err = tx.QueryRow(ctx, "select next_offset from progress where generation=$1 and partition=0 for update", p.Generation).Scan(&next); err != nil {
			return false, err
		}
		if offset < next {
			return false, tx.Commit(ctx)
		}
		if offset != next {
			return false, fmt.Errorf("journal gap: next=%d received=%d", next, offset)
		}
	}
	var oldDigest string
	err = tx.QueryRow(ctx, "select digest from inbox where generation=$1 and tenant_id=$2 and event_id=$3", p.Generation, e.TenantID, e.EventID).Scan(&oldDigest)
	applied := false
	if err == nil {
		if oldDigest != digest {
			return false, fmt.Errorf("%w: event_id reused with different payload", ErrGap)
		}
	} else if errors.Is(err, pgx.ErrNoRows) {
		var current, baseline int64
		err = tx.QueryRow(ctx, "select version,baseline from task_projection where generation=$1 and tenant_id=$2 and task_id=$3", p.Generation, e.TenantID, e.AggregateID).Scan(&current, &baseline)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return false, err
		}
		switch {
		case current > 0 && e.AggregateVersion <= baseline:
			// Только подтвержденный снимком префикс, а не произвольное старое сообщение.
		case e.AggregateVersion != current+1:
			return false, fmt.Errorf("%w: current=%d incoming=%d", ErrGap, current, e.AggregateVersion)
		case e.EventType == "task.created":
			_, err = tx.Exec(ctx, "insert into task_projection(generation,tenant_id,task_id,project_id,title,status,priority,version) values($1,$2,$3,$4,$5,$6,$7,$8)", p.Generation, e.TenantID, e.AggregateID, body.ProjectID, body.Title, body.Status, body.Priority, e.AggregateVersion)
			if err != nil {
				return false, err
			}
			applied = true
		case e.EventType == "task.completed":
			tag, err := tx.Exec(ctx, "update task_projection set status='done',version=$4 where generation=$1 and tenant_id=$2 and task_id=$3 and status='open' and version=$4-1", p.Generation, e.TenantID, e.AggregateID, e.AggregateVersion)
			if err != nil {
				return false, err
			}
			if tag.RowsAffected() != 1 {
				return false, ErrGap
			}
			applied = true
		}
		if _, err = tx.Exec(ctx, "insert into inbox(generation,tenant_id,event_id,task_id,version,digest) values($1,$2,$3,$4,$5,$6)", p.Generation, e.TenantID, e.EventID, e.AggregateID, e.AggregateVersion, digest); err != nil {
			return false, err
		}
	} else {
		return false, err
	}
	if offset >= 0 {
		if _, err = tx.Exec(ctx, "update progress set next_offset=$2 where generation=$1 and partition=0", p.Generation, offset+1); err != nil {
			return false, err
		}
	}
	if p.BeforeCommit != nil {
		if err = p.BeforeCommit(); err != nil {
			return false, err
		}
	}
	if err = tx.Commit(ctx); err != nil {
		return false, err
	}
	return applied, nil
}
func Consume(ctx context.Context, pool *pgxpool.Pool, generation string) {
	for ctx.Err() == nil {
		if err := consumeSession(ctx, pool, generation); err != nil && ctx.Err() == nil && !errors.Is(err, pgx.ErrNoRows) {
			log.Printf("projector %s retry: %v", generation, err)
		}
		_ = Wait(ctx, time.Second)
	}
}
func consumeSession(ctx context.Context, pool *pgxpool.Pool, generation string) error {
	work, cancel := context.WithTimeout(ctx, 5*time.Second)
	var snapshot string
	err := pool.QueryRow(work, "select snapshot_id from generations where generation=$1", generation).Scan(&snapshot)
	cancel()
	if err != nil {
		return err
	}
	client, err := Broker(kgo.ConsumerGroup("rhd07-"+generation+"-"+snapshot), kgo.ConsumeTopics(Topic), kgo.DisableAutoCommit(), kgo.BlockRebalanceOnPoll(), kgo.RebalanceTimeout(30*time.Second), kgo.FetchMaxBytes(256<<10), kgo.FetchMaxPartitionBytes(128<<10), kgo.MaxConcurrentFetches(1), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.AdjustFetchOffsetsFn(func(ctx context.Context, offsets map[string]map[int32]kgo.Offset) (map[string]map[int32]kgo.Offset, error) {
			ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			var next int64
			if err := pool.QueryRow(ctx, "select next_offset from progress where generation=$1 and partition=0", generation).Scan(&next); err != nil {
				return nil, err
			}
			for topic, partitions := range offsets {
				for partition := range partitions {
					if topic != Topic || partition != 0 {
						return nil, errors.New("only one fixed partition supported")
					}
					partitions[partition] = kgo.NewOffset().At(next)
				}
			}
			return offsets, nil
		}))
	if err != nil {
		return err
	}
	defer client.CloseAllowingRebalance()
	projector := Projector{DB: pool, Generation: generation, SnapshotID: snapshot}
	for ctx.Err() == nil {
		poll, done := context.WithTimeout(ctx, time.Second)
		fetches := client.PollRecords(poll, 1)
		done()
		for _, failure := range fetches.Errors() {
			if !errors.Is(failure.Err, context.DeadlineExceeded) {
				return failure.Err
			}
		}
		records := fetches.Records()
		if len(records) == 0 {
			client.AllowRebalance()
			continue
		}
		r := records[0]
		e, _, decodeErr := Decode(r.Value)
		// Только управляемая проверка настоящего падения процесса. В обычной
		// конфигурации эти переменные отсутствуют, HTTP не включает такой режим.
		projector.BeforeCommit = nil
		if generation == "v1" && os.Getenv("TEST_CRASH") == "enabled" && os.Getenv("FAIL_BEFORE_COMMIT_EVENT_ID") == e.EventID.String() {
			projector.BeforeCommit = func() error { os.Exit(86); return nil }
		}
		if decodeErr == nil && string(r.Key) != e.TenantID.String()+":"+e.AggregateID.String() {
			decodeErr = ErrPoison
		}
		work, cancel = context.WithTimeout(ctx, 5*time.Second)
		if decodeErr == nil {
			_, err = projector.Apply(work, r.Value, r.Offset)
		} else {
			err = decodeErr
		}
		cancel()
		if err != nil {
			work, cancel = context.WithTimeout(ctx, 3*time.Second)
			_, recordErr := pool.Exec(work, "insert into failures(generation,partition,offset_no,reason,raw) values($1,0,$2,$3,$4) on conflict do nothing", generation, r.Offset, err.Error(), r.Value)
			cancel()
			if recordErr != nil {
				log.Printf("failure recording: %v", recordErr)
			}
			return err // Не перескакиваем через poison или пропуск версии.
		}
		if generation == "v1" && os.Getenv("TEST_CRASH") == "enabled" && os.Getenv("FAIL_AFTER_COMMIT_EVENT_ID") == e.EventID.String() {
			os.Exit(87)
		}
		work, cancel = context.WithTimeout(ctx, 5*time.Second)
		err = client.CommitRecords(work, r)
		cancel()
		client.AllowRebalance()
		if err != nil {
			return err
		}
	}
	return ctx.Err()
}
