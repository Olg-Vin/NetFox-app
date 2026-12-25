package order_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/orderflow/internal/messaging"
	"example.com/orderflow/internal/order"
	"example.com/orderflow/internal/platform/inbox"
	"example.com/orderflow/internal/testdb"
)

// Интеграционный тест на настоящем PostgreSQL (схему готовит testdb).
// TEST_DATABASE_URL не задан — пропуск.
func pool(t *testing.T) *pgxpool.Pool { return testdb.Open(t) }

func record(t *testing.T, cmdID, orderID string, qty int64, offset int64) order.CommandRecord {
	payload, _ := json.Marshal(messaging.CreateOrderPayload{Lines: []messaging.LinePayload{{SKU: "FILM-SET", Quantity: qty, UnitCents: 1500}}})
	raw, _ := json.Marshal(messaging.Command{CommandID: cmdID, CommandType: "order.create", AggregateID: orderID,
		CorrelationID: "c", IssuedAt: time.Unix(0, 0).UTC(), Payload: payload})
	var c messaging.Command
	_ = json.Unmarshal(raw, &c)
	return order.CommandRecord{Topic: "order.commands.v1", Partition: 0, Offset: offset, Raw: raw, Command: c}
}

func counts(t *testing.T, db *pgxpool.Pool, cmdID, orderID string) string {
	var o, i, x, r int
	err := db.QueryRow(context.Background(), `SELECT
		(SELECT count(*) FROM orders WHERE id=$2),
		(SELECT count(*) FROM command_inbox WHERE message_id=$1),
		(SELECT count(*) FROM outbox_messages WHERE aggregate_id=$2),
		(SELECT count(*) FROM outbox_messages WHERE aggregate_id=$1 AND topic='order.results.v1')`, cmdID, orderID).Scan(&o, &i, &x, &r)
	if err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("orders=%d inbox=%d events=%d results=%d", o, i, x, r)
}

func TestHandleRedeliveryAndContract(t *testing.T) {
	db := pool(t)
	h := order.NewCommandHandler(db)
	ctx := context.Background()
	suffix := fmt.Sprint(time.Now().UnixNano())
	cmd, ord := "t-cmd-"+suffix, "t-ord-"+suffix
	if dup, err := h.HandleDup(ctx, record(t, cmd, ord, 2, 1)); err != nil || dup {
		t.Fatalf("first: %v %v", dup, err)
	}
	if dup, err := h.HandleDup(ctx, record(t, cmd, ord, 2, 2)); err != nil || !dup {
		t.Fatalf("redelivery: %v %v", dup, err)
	}
	if _, err := h.HandleDup(ctx, record(t, cmd, ord, 3, 3)); !errors.Is(err, inbox.ErrMessageIDReused) {
		t.Fatalf("changed payload: %v", err)
	}
	got := counts(t, db, cmd, ord)
	t.Log(got)
	if got != "orders=1 inbox=1 events=1 results=0" {
		t.Fatal(got)
	}
	// Другая команда на тот же заказ — отказ по состоянию, не новый заказ.
	cmd2 := cmd + "-2"
	if _, err := h.HandleDup(ctx, record(t, cmd2, ord, 2, 4)); err != nil {
		t.Fatal(err)
	}
	if got := counts(t, db, cmd2, ord); got != "orders=1 inbox=1 events=1 results=1" {
		t.Fatal(got)
	}
	// Невалидный заказ — явный результат, без заказа.
	cmd3, ord3 := cmd+"-3", ord+"-bad"
	if _, err := h.HandleDup(ctx, record(t, cmd3, ord3, 0, 5)); err != nil {
		t.Fatal(err)
	}
	if got := counts(t, db, cmd3, ord3); got != "orders=0 inbox=1 events=0 results=1" {
		t.Fatal(got)
	}
}
