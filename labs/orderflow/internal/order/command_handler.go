package order

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/orderflow/internal/messaging"
	"example.com/orderflow/internal/platform/inbox"
)

type CommandRecord struct {
	Topic     string
	Partition int32
	Offset    int64
	Raw       []byte
	Command   messaging.Command
}

type CommandHandler struct {
	pool *pgxpool.Pool
}

type outgoing struct {
	Event messaging.Event
	Topic string
	Key   string
}

func NewCommandHandler(pool *pgxpool.Pool) *CommandHandler {
	return &CommandHandler{pool: pool}
}

// Handle: inbox, бизнес-эффект и сообщение outbox — одна транзакция.
func (h *CommandHandler) Handle(ctx context.Context, record CommandRecord) error {
	_, err := h.HandleDup(ctx, record)
	return err
}

// HandleDup — то же, но сообщает, была ли команда повтором (для журнала).
func (h *CommandHandler) HandleDup(ctx context.Context, record CommandRecord) (bool, error) {
	tx, err := h.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return false, fmt.Errorf("begin command transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	hash := sha256.Sum256(record.Raw)
	duplicate, err := inbox.Register(
		ctx, tx, "order-command-v1", record.Command.CommandID, hash[:],
		inbox.Position{Topic: record.Topic, Partition: record.Partition, Offset: record.Offset},
	)
	if err != nil {
		return false, err
	}
	if duplicate {
		return true, tx.Commit(ctx)
	}

	message, err := h.applyCreate(ctx, tx, record.Command)
	if err != nil {
		return false, err
	}
	encoded, err := json.Marshal(message.Event)
	if err != nil {
		return false, fmt.Errorf("encode outbox message: %w", err)
	}
	headers := map[string]string{
		"content-type": "application/json",
		"message-type": message.Event.EventType,
	}
	headerJSON, err := json.Marshal(headers)
	if err != nil {
		return false, err
	}

	_, err = tx.Exec(ctx, `
        INSERT INTO outbox_messages (
            id, aggregate_id, aggregate_version, topic, message_key,
            event_type, event_version, payload, headers
        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
    `, message.Event.EventID, message.Event.AggregateID,
		message.Event.AggregateVersion, message.Topic, message.Key,
		message.Event.EventType, message.Event.EventVersion, encoded, headerJSON)
	if err != nil {
		return false, fmt.Errorf("insert outbox: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("commit command transaction: %w", err)
	}
	return false, nil
}

func (h *CommandHandler) applyCreate(
	ctx context.Context,
	tx pgx.Tx,
	command messaging.Command,
) (outgoing, error) {
	var payload messaging.CreateOrderPayload
	if err := json.Unmarshal(command.Payload, &payload); err != nil {
		// id команды известен: это доменный отказ, а не poison record.
		return rejectedResult(command, "invalid_payload"), nil
	}

	lines := make([]Line, 0, len(payload.Lines))
	for _, line := range payload.Lines {
		lines = append(lines, Line{
			SKU: line.SKU, Quantity: line.Quantity, UnitCents: line.UnitCents,
		})
	}
	value, domainErr := New(command.AggregateID, lines)
	if domainErr != nil {
		return rejectedResult(command, "invalid_order"), nil
	}

	linesJSON, err := json.Marshal(value.Lines())
	if err != nil {
		return outgoing{}, err
	}
	tag, err := tx.Exec(ctx, `
        INSERT INTO orders (id, status, version, total_cents, lines)
        VALUES ($1, $2, $3, $4, $5)
        ON CONFLICT (id) DO NOTHING
    `, value.ID(), value.Status(), value.Version(), value.TotalCents(), linesJSON)
	if err != nil {
		return outgoing{}, fmt.Errorf("insert order: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return rejectedResult(command, "order_already_exists"), nil
	}

	createdPayload, err := json.Marshal(map[string]any{
		"status": value.Status(), "total_cents": value.TotalCents(), "lines": value.Lines(),
	})
	if err != nil {
		return outgoing{}, err
	}
	return domainEvent(command, "order.created", value.Version(), createdPayload), nil
}

func domainEvent(
	command messaging.Command,
	eventType string,
	aggregateVersion int64,
	payload []byte,
) outgoing {
	event := messaging.Event{
		EventID: newEventID(), EventType: eventType, EventVersion: 1,
		AggregateID: command.AggregateID, AggregateVersion: aggregateVersion,
		OccurredAt: time.Now().UTC(), CorrelationID: command.CorrelationID,
		CausationID: command.CommandID, Traceparent: command.Traceparent,
		Payload: payload,
	}
	return outgoing{Event: event, Topic: "order.events.v1", Key: command.AggregateID}
}

func rejectedResult(command messaging.Command, reason string) outgoing {
	payload, _ := json.Marshal(map[string]string{
		"order_id": command.AggregateID,
		"reason":   reason,
	})
	event := messaging.Event{
		EventID: newEventID(), EventType: "order.create_rejected", EventVersion: 1,
		AggregateID: command.CommandID, AggregateVersion: 1,
		OccurredAt: time.Now().UTC(), CorrelationID: command.CorrelationID,
		CausationID: command.CommandID, Traceparent: command.Traceparent,
		Payload: payload,
	}
	return outgoing{Event: event, Topic: "order.results.v1", Key: command.CommandID}
}

// newEventID — UUID v4 на crypto/rand (как newID в работе 5).
func newEventID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	h := hex.EncodeToString(b[:])
	return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:]
}
