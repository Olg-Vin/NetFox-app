package bus

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"plenka/contracts/events"
)

// Две копии сервиса читают топик без группы: обе видят каждую новую запись
// (в группе запись досталась бы одной). Запись до старта не читается, Started
// вызывается раньше первой записи.
func TestTailReachesEveryCopy(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	k := newKafka(t, ctx, "tail")
	old, a, b := uuid.NewString(), uuid.NewString(), uuid.NewString()
	k.send(t, ctx, old)

	var mu sync.Mutex
	seen := make([][]string, 2)
	started := make(chan struct{}, 2)
	var wg sync.WaitGroup
	tctx, stop := context.WithCancel(ctx)
	for i := range seen {
		wg.Add(1)
		tail := &Tail{Brokers: k.bs, Topic: k.topic, Log: k.log,
			Started: func() { started <- struct{}{} },
			Handle: func(env events.Envelope) {
				mu.Lock()
				seen[i] = append(seen[i], env.ID)
				mu.Unlock()
			}}
		go func() { defer wg.Done(); _ = tail.Run(tctx) }()
	}
	<-started
	<-started
	// Конец топика запомнен до Started: отправленное сразу после не теряется.
	k.send(t, ctx, a, b)
	want := []string{a, b}
	for ctx.Err() == nil {
		mu.Lock()
		ok := slices.Equal(seen[0], want) && slices.Equal(seen[1], want)
		mu.Unlock()
		if ok {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	stop()
	wg.Wait()
	if !slices.Equal(seen[0], want) || !slices.Equal(seen[1], want) {
		t.Fatalf("each copy must see every new record: %v, want %v", seen, want)
	}
}
