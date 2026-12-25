package resil

import (
	"testing"
	"time"
)

func call(t *testing.T, b *Breaker, o Outcome) {
	t.Helper()
	done, err := b.Start()
	if err != nil {
		t.Fatalf("call rejected: %v", err)
	}
	done(o)
}

func rejected(b *Breaker) bool { _, err := b.Start(); return err == ErrOpen }

func TestPartialDegradationOpens(t *testing.T) {
	now := time.Unix(0, 0)
	b := New(10, 6, 0.5, time.Second)
	b.Now = func() time.Time { return now }
	// Каждый второй вызов падает: «N подряд» этого бы не заметил.
	for i := 0; i < 6; i++ {
		call(t, b, Outcome((i+1)%2))
	}
	if !rejected(b) {
		t.Fatal("50% failures must open the breaker")
	}
	now = now.Add(1100 * time.Millisecond)
	done, err := b.Start()
	if err != nil {
		t.Fatal("half-open probe must pass")
	}
	if !rejected(b) {
		t.Fatal("only one probe at a time")
	}
	done(Success)
	if rejected(b) || b.Open() {
		t.Fatal("successful probe closes")
	}
}

func TestFewCallsDoNotOpen(t *testing.T) {
	b := New(10, 6, 0.5, time.Second)
	for i := 0; i < 5; i++ {
		call(t, b, Failure)
	}
	if rejected(b) {
		t.Fatal("below MinCalls the breaker stays closed")
	}
}

func TestFailedProbeReopens(t *testing.T) {
	now := time.Unix(0, 0)
	b := New(4, 2, 0.5, time.Second)
	b.Now = func() time.Time { return now }
	call(t, b, Failure)
	call(t, b, Failure)
	now = now.Add(2 * time.Second)
	call(t, b, Failure)
	if !rejected(b) {
		t.Fatal("failed probe reopens for another cooldown")
	}
}

// Отмена ничего не говорит о соседе: не добавляет ошибок, не стирает
// накопленные и в полуоткрытом состоянии не закрывает и не размыкает цепь.
func TestIgnoredOutcomeIsNeutral(t *testing.T) {
	now := time.Unix(0, 0)
	b := New(10, 4, 0.5, time.Second)
	b.Now = func() time.Time { return now }
	for i := 0; i < 3; i++ {
		call(t, b, Failure)
	}
	for i := 0; i < 20; i++ {
		call(t, b, Ignored)
	}
	call(t, b, Failure) // четвёртая ошибка: первые три не забыты
	if !rejected(b) {
		t.Fatal("ignored calls must not erase failures")
	}
	now = now.Add(2 * time.Second)
	call(t, b, Ignored) // пробу отменили: слот пробы свободен, цепь полуоткрыта
	done, err := b.Start()
	if err != nil {
		t.Fatal("cancelled probe must free the slot")
	}
	if !rejected(b) {
		t.Fatal("cancelled probe must not close the breaker")
	}
	done(Success)
	if rejected(b) {
		t.Fatal("next probe decides")
	}
}

// Вызовы, ушедшие до размыкания, возвращаются с ошибкой позже: паузу они не
// продлевают и пробе не мешают.
func TestLateOutcomeIsIgnored(t *testing.T) {
	now := time.Unix(0, 0)
	b := New(10, 2, 0.5, time.Second)
	b.Now = func() time.Time { return now }
	var late []func(Outcome)
	for i := 0; i < 6; i++ {
		done, _ := b.Start()
		late = append(late, done)
	}
	late[0](Failure)
	late[1](Failure)
	now = now.Add(900 * time.Millisecond)
	late[2](Failure)
	late[3](Failure)
	now = now.Add(200 * time.Millisecond)
	probe, err := b.Start()
	if err != nil {
		t.Fatal("late failures must not extend the cooldown")
	}
	late[4](Success)
	late[5](Ignored)
	if !rejected(b) {
		t.Fatal("late outcome must not end the probe")
	}
	probe(Success)
	if rejected(b) {
		t.Fatal("probe closes")
	}
}
