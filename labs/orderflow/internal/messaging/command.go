package messaging

import (
	"encoding/json"
	"time"
)

// Command — конверт команды в order.commands.v1 (работа 5).
type Command struct {
	CommandID     string          `json:"command_id"`
	CommandType   string          `json:"command_type"`
	AggregateID   string          `json:"aggregate_id"`
	CorrelationID string          `json:"correlation_id"`
	Traceparent   string          `json:"traceparent,omitempty"`
	IssuedAt      time.Time       `json:"issued_at"`
	Payload       json.RawMessage `json:"payload"`
}

type LinePayload struct {
	SKU       string `json:"sku"`
	Quantity  int64  `json:"quantity"`
	UnitCents int64  `json:"unit_cents"`
}

type CreateOrderPayload struct {
	Lines []LinePayload `json:"lines"`
}
