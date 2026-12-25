// kafka-producer — отправляет команду создания заказа в order.commands.v1.
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"example.com/orderflow/internal/messaging"
)

func main() {
	brokers := flag.String("brokers", "localhost:29092", "Kafka")
	orderID := flag.String("order", "ord-6001", "id заказа")
	commandID := flag.String("id", "", "command_id (пусто — новый)")
	sku := flag.String("sku", "FILM-SET", "SKU")
	qty := flag.Int64("qty", 2, "количество")
	price := flag.Int64("price", 1500, "цена в центах")
	flag.Parse()
	if *commandID == "" {
		var b [8]byte
		_, _ = rand.Read(b[:])
		*commandID = "cmd-" + hex.EncodeToString(b[:])
	}
	payload, _ := json.Marshal(messaging.CreateOrderPayload{Lines: []messaging.LinePayload{{SKU: *sku, Quantity: *qty, UnitCents: *price}}})
	value, _ := json.Marshal(messaging.Command{CommandID: *commandID, CommandType: "order.create", AggregateID: *orderID,
		CorrelationID: "corr-" + *commandID, IssuedAt: time.Now().UTC(), Payload: payload})
	cl, err := kgo.NewClient(kgo.SeedBrokers(*brokers), kgo.RequiredAcks(kgo.AllISRAcks()))
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	rec := &kgo.Record{Topic: "order.commands.v1", Key: []byte(*orderID), Value: value}
	if err := cl.ProduceSync(ctx, rec).FirstErr(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Printf("command_id=%s order=%s partition=%d offset=%d\n", *commandID, *orderID, rec.Partition, rec.Offset)
}
