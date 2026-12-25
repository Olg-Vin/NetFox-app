package bus

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"plenka/contracts/events"
)

// Tail читает топик без группы: каждая копия сервиса видит все записи, а не
// свою долю разделов. Для того, что лежит в памяти копии (кэш), — событие,
// доставленное одной копии из группы, остальным не помогает.
//
// Смещения не фиксируются: память после рестарта пуста, старые записи ей не
// нужны. Чтение начинается с конца топика. Порядок старта:
//  1. запомнить конец каждого раздела;
//  2. вызвать Started — получатель выбрасывает всё, что накопил до этого;
//  3. читать с запомненных мест.
//
// Запись, легшая до шага 1, могла пройти мимо — но и память о том, что было до
// неё, выброшена на шаге 2. Запись после шага 1 будет прочитана.
//
// Обрыв связи: клиент переподключается и продолжает со своего места, записи
// не теряются, но приходят с опозданием. Список разделов берётся при старте:
// добавили разделы — копии нужен рестарт.
type Tail struct {
	Brokers []string
	Topic   string
	Started func()
	Handle  func(events.Envelope)
	Log     *slog.Logger
}

func (t *Tail) Run(ctx context.Context) error {
	ends, err := t.ends(ctx)
	if err != nil {
		return err
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(t.Brokers...),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{t.Topic: ends}))
	if err != nil {
		return err
	}
	defer cl.Close()
	t.Started()
	t.Log.Info("tail started", "topic", t.Topic, "partitions", len(ends))
	for {
		fetches := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			return nil
		}
		fetches.EachError(func(topic string, p int32, err error) {
			t.Log.Warn("tail fetch", "topic", topic, "partition", p, "err", err)
		})
		fetches.EachRecord(func(rec *kgo.Record) {
			var env events.Envelope
			if json.Unmarshal(rec.Value, &env) != nil {
				return // битую запись разбирает группа: она кладёт её в .dlq
			}
			t.Handle(env)
		})
	}
}

// ends — концы разделов; повторяет, пока Kafka не ответит. Клиент каждый раз
// новый: старый несколько секунд помнит «такого топика нет», а топик мог
// появиться только что (его создаёт сам сервис при старте).
func (t *Tail) ends(ctx context.Context) (map[int32]kgo.Offset, error) {
	for pause := 50 * time.Millisecond; ; pause = min(2*pause, 2*time.Second) {
		out, err := t.tryEnds(ctx)
		if err == nil {
			return out, nil
		}
		t.Log.Warn("tail: waiting for kafka", "topic", t.Topic, "err", err)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(pause):
		}
	}
}

func (t *Tail) tryEnds(ctx context.Context) (map[int32]kgo.Offset, error) {
	cl, err := kgo.NewClient(kgo.SeedBrokers(t.Brokers...))
	if err != nil {
		return nil, err
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	list, err := kadm.NewClient(cl).ListEndOffsets(ctx, t.Topic)
	if err == nil {
		err = list.Error()
	}
	if err != nil {
		return nil, err
	}
	if len(list[t.Topic]) == 0 {
		return nil, fmt.Errorf("topic %s has no partitions", t.Topic)
	}
	out := map[int32]kgo.Offset{}
	for p, o := range list[t.Topic] {
		out[p] = kgo.NewOffset().At(o.Offset)
	}
	return out, nil
}
