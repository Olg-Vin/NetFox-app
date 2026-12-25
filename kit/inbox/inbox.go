// Package inbox — журнал принятых команд потребителя (ПКП-6).
//
// В отличие от inbox событий (kit/outbox.Seen), здесь хранится хеш тела
// сообщения: повтор того же command_id с тем же телом — штатная повторная
// доставка, а с другим телом — нарушение контракта или подмена, такую
// команду обрабатывать нельзя.
//
// Register вызывается в той же транзакции, что и бизнес-эффект: если
// записать inbox отдельным коммитом до эффекта, сбой между ними оставит
// команду «выполненной» без эффекта; если после — повтор выполнит эффект
// второй раз.
package inbox

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"

	"github.com/jackc/pgx/v5"

	"plenka/kit/delivery"
)

// Schema — таблица журнала; сервис включает её в свою миграцию.
const Schema = `
CREATE TABLE command_inbox (
    consumer_name text NOT NULL,
    message_id    text NOT NULL,
    payload_hash  bytea NOT NULL,
    topic         text NOT NULL,
    partition_id  integer NOT NULL,
    offset_id     bigint NOT NULL,
    processed_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer_name, message_id)
);`

// ErrMessageIDReused — тот же id пришёл с другим телом.
var ErrMessageIDReused = delivery.ErrMessageIDReused

// Position — откуда пришло сообщение (для аудита).
type Position = delivery.Position

// Hash — sha256 сырого тела сообщения.
func Hash(raw []byte) []byte {
	h := sha256.Sum256(raw)
	return h[:]
}

// Register отмечает сообщение принятым. duplicate=true — уже было с тем же
// телом, эффект применять не нужно. ON CONFLICT DO NOTHING отличает первую
// доставку от повтора одной командой: отдельный SELECT перед вставкой дал бы
// гонку двух обработчиков, которые оба «не нашли» запись.
func Register(ctx context.Context, tx pgx.Tx, consumer, messageID string, payloadHash []byte, pos Position) (duplicate bool, err error) {
	tag, err := tx.Exec(ctx, `
		INSERT INTO command_inbox (consumer_name, message_id, payload_hash, topic, partition_id, offset_id)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (consumer_name, message_id) DO NOTHING`,
		consumer, messageID, payloadHash, pos.Topic, pos.Partition, pos.Offset)
	if err != nil {
		return false, fmt.Errorf("insert inbox: %w", err)
	}
	if tag.RowsAffected() == 1 {
		return false, nil
	}
	var stored []byte
	if err := tx.QueryRow(ctx, `SELECT payload_hash FROM command_inbox WHERE consumer_name = $1 AND message_id = $2`,
		consumer, messageID).Scan(&stored); err != nil {
		return false, fmt.Errorf("read existing inbox: %w", err)
	}
	if !bytes.Equal(stored, payloadHash) {
		return false, ErrMessageIDReused
	}
	return true, nil
}
