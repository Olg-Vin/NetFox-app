package pgsql

import (
	"context"
	"encoding/hex"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"plenka/billing/internal/core"
	"plenka/billing/internal/usecase"
	"plenka/contracts/events"
	"plenka/kit/inbox"
	"plenka/kit/outbox"
	"plenka/kit/pgkit"
)

var _ usecase.GiftStore = Store{}

// GrantGift — атомарный обработчик команды (ПКП-6, раздел 3.4). Одна
// SERIALIZABLE-транзакция: отметка inbox, решение по правилу, заказ-подарок
// с правом на просмотр и событием billing.orders.v1 — или отказ в топик
// billing.gift-results.v1. Сетевых вызовов внутри нет: в Kafka событие
// отправит ретранслятор после коммита.
func (s Store) GrantGift(ctx context.Context, in usecase.GiftInput,
	verdict func(t core.TitleOffer, found, owned, inFlight bool) string) (usecase.GiftOutcome, error) {
	var out usecase.GiftOutcome
	cmd := in.Rec.Command
	hash := inbox.Hash(in.Rec.Raw)
	err := pgkit.Serializable(ctx, s.DB, func(tx pgx.Tx) error {
		out = usecase.GiftOutcome{}
		dup, err := inbox.Register(ctx, tx, usecase.GiftConsumer, cmd.CommandID, hash, in.Rec.Pos)
		if err != nil {
			return err
		}
		if dup {
			out.Duplicate = true
			return nil // коммит пустой: эффект уже применён при первой доставке
		}
		reason := in.Invalid
		var t core.TitleOffer
		if reason == "" {
			var found, owned, inFlight bool
			if t, found, err = title(ctx, tx, in.Title); err != nil {
				return err
			}
			if err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM purchases WHERE user_id=$1 AND title_id=$2)`,
				in.User, in.Title).Scan(&owned); err != nil {
				return err
			}
			if err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM orders WHERE user_id=$1 AND title_id=$2
				AND status IN ('charging','refunding'))`, in.User, in.Title).Scan(&inFlight); err != nil {
				return err
			}
			reason = verdict(t, found, owned, inFlight)
		} else {
			reason = "invalid_command"
		}
		if reason != "" {
			out.Rejected = reason
			_, err = outbox.Put(ctx, tx, outbox.Event{Topic: events.TopicGiftResults, Source: "billing", Type: events.GiftRejected,
				Aggregate: cmd.CommandID, Revision: 1, Correlation: cmd.CorrelationID, Causation: cmd.CommandID,
				Traceparent: cmd.Traceparent, Data: events.GiftRejection{CommandID: cmd.CommandID,
					UserID: in.User.String(), TitleID: in.Title.String(), Reason: reason}})
			return err
		}
		now := time.Now().UTC()
		tid := in.Title
		o := core.Order{ID: uuid.New(), UserID: in.User, Kind: core.KindGift, TitleID: &tid, TitleName: t.Name,
			Amount: 0, Status: core.Completed, Failure: in.Reason, CardLast4: "", IdemKey: "gift:" + cmd.CommandID,
			RequestHash: hex.EncodeToString(hash), CreatedAt: now, UpdatedAt: now}
		if err = o.Validate(); err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, `INSERT INTO orders(id, user_id, kind, title_id, title_name, amount_kopecks, status, failure,
			card_last4, idem_key, request_hash, created_at, updated_at) VALUES ($1,$2,'gift',$3,$4,0,'completed',$5,'',$6,$7,$8,$8)`,
			o.ID, o.UserID, o.TitleID, o.TitleName, o.Failure, o.IdemKey, o.RequestHash, now); err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, `INSERT INTO purchases(user_id, title_id, order_id, purchased_at) VALUES ($1,$2,$3,$4)`,
			o.UserID, o.TitleID, o.ID, now); err != nil {
			return err
		}
		out.OrderID = o.ID.String()
		return putOrderEvent(ctx, tx, o, cmd.CorrelationID, cmd.CommandID, cmd.Traceparent)
	})
	return out, err
}
