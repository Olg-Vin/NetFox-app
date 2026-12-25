package inbox

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

var ErrMessageIDReused = errors.New("message id reused with different payload")

type Position struct {
	Topic     string
	Partition int32
	Offset    int64
}

// Register отмечает команду в той же транзакции, что и бизнес-эффект.
// ON CONFLICT DO NOTHING отличает первую доставку от повтора без гонки.
func Register(
	ctx context.Context,
	tx pgx.Tx,
	consumer string,
	messageID string,
	payloadHash []byte,
	position Position,
) (duplicate bool, err error) {
	tag, err := tx.Exec(ctx, `
        INSERT INTO command_inbox (
            consumer_name, message_id, payload_hash, topic, partition_id, offset_id
        ) VALUES ($1, $2, $3, $4, $5, $6)
        ON CONFLICT (consumer_name, message_id) DO NOTHING
    `, consumer, messageID, payloadHash,
		position.Topic, position.Partition, position.Offset)
	if err != nil {
		return false, fmt.Errorf("insert inbox: %w", err)
	}
	if tag.RowsAffected() == 1 {
		return false, nil
	}

	var stored []byte
	err = tx.QueryRow(ctx, `
        SELECT payload_hash
        FROM command_inbox
        WHERE consumer_name = $1 AND message_id = $2
    `, consumer, messageID).Scan(&stored)
	if err != nil {
		return false, fmt.Errorf("read existing inbox: %w", err)
	}
	if !bytes.Equal(stored, payloadHash) {
		return false, ErrMessageIDReused
	}
	return true, nil
}
