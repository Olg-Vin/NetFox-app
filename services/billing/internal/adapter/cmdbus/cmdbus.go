// Package cmdbus — входной адаптер команд billing из Kafka (ПКП-6).
package cmdbus

import (
	"context"
	"log/slog"

	"github.com/twmb/franz-go/pkg/kgo"

	"plenka/billing/internal/usecase"
	"plenka/kit/inbox"
)

// Handler превращает запись Kafka в команду и передаёт сценарию. Ошибка
// разбора конверта — bus.Permanent (DLQ), ошибка базы — повтор.
func Handler(g *usecase.Gifts, log *slog.Logger) func(context.Context, *kgo.Record) error {
	return func(ctx context.Context, rec *kgo.Record) error {
		cmd, err := usecase.ParseCommand(rec.Value)
		if err != nil {
			return err
		}
		out, err := g.Handle(ctx, usecase.CommandRecord{
			Pos: inbox.Position{Topic: rec.Topic, Partition: rec.Partition, Offset: rec.Offset},
			Raw: rec.Value, Command: cmd,
		})
		if err != nil {
			return err
		}
		log.Info("command handled", "command_id", cmd.CommandID, "partition", rec.Partition, "offset", rec.Offset,
			"duplicate", out.Duplicate, "order_id", out.OrderID, "rejected", out.Rejected)
		return nil
	}
}
