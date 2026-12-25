package outbox

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type Message struct {
	ID          string
	AggregateID string
	Version     int64
	Topic       string
	Key         string
	EventType   string
	Payload     []byte
	Headers     map[string]string
	Attempts    int
}

type Store struct {
	pool *pgxpool.Pool
}

func NewStore(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

// Claim берёт пачку в аренду короткой транзакцией (сам UPDATE … FROM
// candidates). Старшая версия агрегата не берётся, пока младшая не
// опубликована. Срок аренды передаётся целым числом микросекунд, а не
// текстом lease.String(): так нет неоднозначности формата интервала.
func (s *Store) Claim(
	ctx context.Context,
	owner string,
	limit int,
	lease time.Duration,
) ([]Message, error) {
	rows, err := s.pool.Query(ctx, `
        WITH candidates AS (
            SELECT o.id
            FROM outbox_messages o
            WHERE o.published_at IS NULL
              AND o.next_attempt_at <= now()
              AND (o.locked_until IS NULL OR o.locked_until < now())
              AND NOT EXISTS (
                  SELECT 1
                  FROM outbox_messages earlier
                  WHERE earlier.aggregate_id = o.aggregate_id
                    AND earlier.published_at IS NULL
                    AND earlier.aggregate_version < o.aggregate_version
              )
            ORDER BY o.created_at, o.id
            FOR UPDATE SKIP LOCKED
            LIMIT $2
        )
        UPDATE outbox_messages o
        SET locked_by = $1,
            locked_until = now() + $3::bigint * interval '1 microsecond'
        FROM candidates c
        WHERE o.id = c.id
        RETURNING o.id, o.aggregate_id, o.aggregate_version, o.topic, o.message_key,
                  o.event_type, o.payload, o.headers, o.attempts
    `, owner, limit, lease.Microseconds())
	if err != nil {
		return nil, fmt.Errorf("claim outbox: %w", err)
	}
	defer rows.Close()

	var result []Message
	for rows.Next() {
		var message Message
		var headersJSON []byte
		if err := rows.Scan(
			&message.ID, &message.AggregateID, &message.Version, &message.Topic, &message.Key,
			&message.EventType, &message.Payload, &headersJSON, &message.Attempts,
		); err != nil {
			return nil, fmt.Errorf("scan outbox: %w", err)
		}
		if err := json.Unmarshal(headersJSON, &message.Headers); err != nil {
			return nil, fmt.Errorf("decode outbox headers: %w", err)
		}
		result = append(result, message)
	}
	return result, rows.Err()
}

func (s *Store) MarkPublished(ctx context.Context, owner, id string) error {
	tag, err := s.pool.Exec(ctx, `
        UPDATE outbox_messages
        SET published_at = now(), locked_by = NULL, locked_until = NULL, last_error = NULL
        WHERE id = $1 AND locked_by = $2 AND published_at IS NULL
    `, id, owner)
	if err != nil {
		return fmt.Errorf("mark outbox published: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("outbox lease lost for %s", id)
	}
	return nil
}

func (s *Store) MarkFailed(
	ctx context.Context,
	owner, id string,
	reason string,
	next time.Time,
) error {
	_, err := s.pool.Exec(ctx, `
        UPDATE outbox_messages
        SET attempts = attempts + 1,
            next_attempt_at = $3,
            last_error = left($4, 1000),
            locked_by = NULL,
            locked_until = NULL
        WHERE id = $1 AND locked_by = $2 AND published_at IS NULL
    `, id, owner, next, reason)
	return err
}
