package usecase

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/google/uuid"

	"plenka/billing/internal/core"
	"plenka/contracts/events"
	"plenka/kit/delivery"
)

// GiftConsumer — имя потребителя в command_inbox. Версия в имени: если
// когда-нибудь поменяется смысл команды, новый потребитель начнёт свой журнал.
const GiftConsumer = "billing-gift-v1"

// CommandRecord — команда из Kafka вместе с сырым телом и позицией.
type CommandRecord struct {
	Pos     delivery.Position
	Raw     []byte
	Command events.Command
}

// GiftOutcome — чем кончилась обработка команды.
type GiftOutcome struct {
	Duplicate bool   // команда уже была, ничего не сделано
	OrderID   string // подарок выдан
	Rejected  string // код отказа (ушёл в топик результатов)
}

// GiftInput — разобранная команда для хранилища.
type GiftInput struct {
	Rec    CommandRecord
	User   uuid.UUID
	Title  uuid.UUID
	Reason string
	// Invalid — команда с известным id, но негодным телом: отказ
	// invalid_command, а не DLQ (id есть — ответ отправителю возможен).
	Invalid string
}

// GiftStore — одна транзакция: inbox, проверка правила, заказ-подарок с
// правом на просмотр и событием или явный отказ в топик результатов.
type GiftStore interface {
	GrantGift(ctx context.Context, in GiftInput, verdict func(t core.TitleOffer, found, owned, inFlight bool) string) (GiftOutcome, error)
}

type Gifts struct{ Store GiftStore }

// ParseCommand разбирает конверт. Ошибка здесь — сообщение не команда
// (poison record): у него нет id, ответить некому, его место в DLQ.
func ParseCommand(raw []byte) (events.Command, error) {
	var c events.Command
	if err := json.Unmarshal(raw, &c); err != nil {
		return c, fmt.Errorf("%w: decode envelope: %v", delivery.Permanent, err)
	}
	if c.CommandID == "" || len(c.CommandID) > 100 {
		return c, fmt.Errorf("%w: envelope without command_id", delivery.Permanent)
	}
	if c.CommandType != events.CmdGrantGift || c.CommandVer != 1 {
		return c, fmt.Errorf("%w: unsupported command %s v%d", delivery.Permanent, c.CommandType, c.CommandVer)
	}
	return c, nil
}

// Handle обрабатывает одну команду. Ошибка с delivery.Permanent уходит в DLQ,
// остальные ошибки (база, тайм-аут) — повтор без фиксации смещения.
func (g *Gifts) Handle(ctx context.Context, rec CommandRecord) (GiftOutcome, error) {
	in := GiftInput{Rec: rec}
	var p events.GiftGrant
	if err := json.Unmarshal(rec.Command.Payload, &p); err != nil {
		in.Invalid = "payload is not JSON"
	} else if u, err := uuid.Parse(p.UserID); err != nil {
		in.Invalid = "user_id is not uuid"
	} else if t, err := uuid.Parse(p.TitleID); err != nil {
		in.Invalid = "title_id is not uuid"
	} else if rec.Command.AggregateID != p.UserID {
		in.Invalid = "aggregate_id must be user_id"
	} else {
		in.User, in.Title, in.Reason = u, t, p.Reason
	}
	out, err := g.Store.GrantGift(ctx, in, core.GiftVerdict)
	if errors.Is(err, delivery.ErrMessageIDReused) {
		return out, fmt.Errorf("%w: %w", delivery.Permanent, err)
	}
	return out, err
}
