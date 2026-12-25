package playback_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"

	billingv1 "plenka/contracts/gen/billing/v1"
	"plenka/kit/bus"
	"plenka/kit/outbox"
	"plenka/playback/internal/adapter/access"
	"plenka/playback/internal/usecase"
)

// ledger — billing, у которого право можно забрать.
type ledger struct{ revoked atomic.Bool }

func (l *ledger) Check(context.Context, *billingv1.CheckRequest, ...grpc.CallOption) (*billingv1.CheckResponse, error) {
	if l.revoked.Load() {
		return &billingv1.CheckResponse{Denial: billingv1.Denial_DENIAL_NOT_ENTITLED}, nil
	}
	return &billingv1.CheckResponse{Allowed: true, Grant: billingv1.Grant_GRANT_PURCHASE}, nil
}

// Две копии playback в одной группе, у каждой свой кэш решений. Событие
// возврата группа отдаёт одной копии, а закрыть фильм должны обе.
func TestRefundClosesTitleOnEveryCopy(t *testing.T) {
	brokers := os.Getenv("TEST_KAFKA_BROKERS")
	if brokers == "" {
		t.Skip("TEST_KAFKA_BROKERS не задан")
	}
	e := setup(t)
	bs := strings.Split(brokers, ",")
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	topic := "test.refund." + uuid.NewString()[:8]
	bus.EnsureTopics(ctx, bs, log, 3, topic)
	prod, err := bus.NewProducer(bs)
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close()

	billing := &ledger{}
	copies := []*access.Client{access.New(billing, nil), access.New(billing, nil)}
	started := make(chan struct{}, len(copies))
	var wg sync.WaitGroup
	rctx, stop := context.WithCancel(ctx)
	defer func() { stop(); wg.Wait() }()
	for _, acc := range copies {
		uc := &usecase.Service{Store: e.uc.Store, Access: acc}
		tail := &bus.Tail{Brokers: bs, Topic: topic, Log: log, Handle: uc.ForgetRefunded,
			Started: func() { acc.ForgetAll(); started <- struct{}{} }}
		group := &bus.Consumer{Brokers: bs, Group: topic, Topics: []string{topic}, Handle: uc.HandleOrders, DLQ: prod, Log: log}
		wg.Add(2)
		go func() { defer wg.Done(); _ = tail.Run(rctx) }()
		go func() { defer wg.Done(); _ = group.Run(rctx) }()
	}
	<-started
	<-started

	user, order := uuid.New(), uuid.New()
	allowed := func(i int) bool {
		ok, _, _, err := copies[i].Check(ctx, user, e.film)
		if err != nil {
			t.Fatal(err)
		}
		return ok
	}
	if !allowed(0) || !allowed(1) {
		t.Fatal("bought film must play on both copies")
	}
	billing.revoked.Store(true)
	if !allowed(0) || !allowed(1) {
		t.Fatal("until the event arrives both copies answer from cache")
	}
	body, _ := json.Marshal(orderEvent(t, uuid.NewString(), order, user, e.film, "refunding"))
	if err := prod.Publish(ctx, []outbox.Message{{Topic: topic, Key: order.String(), Value: body}})[0]; err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(10 * time.Second); allowed(0) || allowed(1); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("after refund: copy 1 allowed=%v, copy 2 allowed=%v", allowed(0), allowed(1))
		}
	}
	// Проекция по-прежнему дело группы: одна строка, событие применено один раз.
	for len(e.feed(t, user)) == 0 && ctx.Err() == nil {
		time.Sleep(20 * time.Millisecond)
	}
	if f := e.feed(t, user); len(f) != 1 || f[0].Status != "refunding" {
		t.Fatalf("feed: %+v", f)
	}
}
