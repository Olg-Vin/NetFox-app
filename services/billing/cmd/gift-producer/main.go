// gift-producer — отправляет команду gift.grant в billing.commands.v1 и
// печатает партицию и смещение (ПКП-6). Для опытов:
//
//	-id cmd-1              задать command_id (повтор той же команды)
//	-reason "иначе"        то же id с другим телом → нарушение контракта
//	-poison                не JSON вместо конверта
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"

	"plenka/contracts/events"
)

func main() {
	brokers := flag.String("brokers", "localhost:29092", "Kafka")
	user := flag.String("user", "", "id зрителя")
	title := flag.String("title", "", "id фильма")
	reason := flag.String("reason", "обращение в поддержку", "причина")
	id := flag.String("id", "", "command_id (пусто — новый)")
	poison := flag.Bool("poison", false, "отправить не JSON")
	flag.Parse()
	if *id == "" {
		*id = uuid.NewString()
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(*brokers), kgo.RequiredAcks(kgo.AllISRAcks()))
	if err != nil {
		fail(err)
	}
	defer cl.Close()
	var value []byte
	if *poison {
		value = []byte("{gift: not json")
	} else {
		payload, _ := json.Marshal(events.GiftGrant{UserID: *user, TitleID: *title, Reason: *reason})
		value, _ = json.Marshal(events.Command{CommandID: *id, CommandType: events.CmdGrantGift, CommandVer: 1,
			AggregateID: *user, CorrelationID: "support-" + *id, IssuedAt: time.Now().UTC(), Payload: payload})
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	rec := &kgo.Record{Topic: events.TopicBillingCommands, Key: []byte(*user), Value: value}
	if err := cl.ProduceSync(ctx, rec).FirstErr(); err != nil {
		fail(err)
	}
	fmt.Printf("sent command_id=%s partition=%d offset=%d\n", *id, rec.Partition, rec.Offset)
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "gift-producer:", err)
	os.Exit(1)
}
