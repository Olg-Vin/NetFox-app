// Package delivery — то, что прикладному слою нужно знать о доставке
// сообщений, и ничего больше: какие ошибки повторять бесполезно, как разобрать
// тело, откуда сообщение пришло. Ни Kafka, ни PostgreSQL здесь нет: их знают
// адаптеры kit/bus и kit/inbox.
package delivery

import (
	"encoding/json"
	"errors"
	"fmt"

	"plenka/contracts/events"
)

// Permanent — ошибка, которую бесполезно повторять.
var Permanent = errors.New("permanent")

// ErrMessageIDReused — тот же id пришёл с другим телом.
var ErrMessageIDReused = errors.New("message id reused with different payload")

// Position — откуда пришло сообщение. Только для аудита: смещение не
// идентифицирует команду, при повторной публикации оно другое.
type Position struct {
	Topic     string
	Partition int32
	Offset    int64
}

// Decode разбирает полезную нагрузку; ошибка формата — постоянная.
func Decode[T any](env events.Envelope) (T, error) {
	var v T
	if err := json.Unmarshal(env.Data, &v); err != nil {
		return v, fmt.Errorf("%w: %s: %v", Permanent, env.Type, err)
	}
	return v, nil
}
