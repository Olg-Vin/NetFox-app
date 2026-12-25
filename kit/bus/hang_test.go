package bus

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"

	"plenka/kit/outbox"
)

// valve — соединение, у которого можно остановить чтение: запрос до брокера
// доходит, а ответ клиент не видит. Так выглядит зависший брокер.
type valve struct {
	mu   sync.Mutex
	open chan struct{}
}

func (v *valve) set(open bool) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if open {
		close(v.open)
	} else {
		v.open = make(chan struct{})
	}
}

func (v *valve) wait() {
	v.mu.Lock()
	ch := v.open
	v.mu.Unlock()
	<-ch
}

type valveConn struct {
	net.Conn
	v *valve
}

func (c valveConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	c.v.wait()
	return n, err
}

// Брокер записал событие, но ответа нет. Publish обязан вернуться по сроку с
// ErrNoAnswer, а не ждать брокера; повтор даёт в топике дубль с тем же event_id.
func TestPublishReturnsWhenBrokerIsSilent(t *testing.T) {
	brokers := os.Getenv("TEST_KAFKA_BROKERS")
	if brokers == "" {
		t.Skip("TEST_KAFKA_BROKERS не задан")
	}
	bs := strings.Split(brokers, ",")
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	topic := "test.silent." + uuid.NewString()[:8]
	EnsureTopics(ctx, bs, slog.New(slog.NewTextHandler(io.Discard, nil)), 1, topic)
	v := &valve{open: make(chan struct{})}
	close(v.open)
	prod, err := NewProducer(bs, kgo.Dialer(func(ctx context.Context, network, host string) (net.Conn, error) {
		c, err := (&net.Dialer{}).DialContext(ctx, network, host)
		return valveConn{c, v}, err
	}))
	if err != nil {
		t.Fatal(err)
	}
	publish := func(id string, limit time.Duration) (error, time.Duration) {
		pctx, pcancel := context.WithTimeout(ctx, limit)
		defer pcancel()
		start := time.Now()
		errs := prod.Publish(pctx, []outbox.Message{{ID: id, Topic: topic, Key: "a", Value: []byte(id)}})
		return errs[0], time.Since(start)
	}
	if err, _ := publish("до", 10*time.Second); err != nil {
		t.Fatal(err)
	}
	v.set(false)
	err, took := publish("событие", 500*time.Millisecond)
	t.Logf("брокер молчит: %v через %s", err, took.Round(time.Millisecond))
	if err == nil || errors.Is(err, outbox.ErrFatal) || took > 2*time.Second {
		t.Fatalf("ждали временную ошибку за 0,5 с: %v, %s", err, took)
	}
	v.set(true)
	if err, _ := publish("событие", 15*time.Second); err != nil {
		t.Fatal(err)
	}
	closed := make(chan struct{})
	go func() { prod.Close(); close(closed) }()
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("Close завис")
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(bs...), kgo.ConsumeTopics(topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	rctx, rcancel := context.WithTimeout(ctx, 5*time.Second)
	defer rcancel()
	var got []string
	for len(got) < 3 && rctx.Err() == nil {
		cl.PollFetches(rctx).EachRecord(func(r *kgo.Record) { got = append(got, string(r.Value)) })
	}
	t.Logf("в топике: %v", got)
	if strings.Join(got, ",") != "до,событие,событие" {
		t.Fatalf("ждали дубль события: %v", got)
	}
}
