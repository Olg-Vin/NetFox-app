package access

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	billingv1 "plenka/contracts/gen/billing/v1"
	"plenka/kit/resil"
)

// slowBilling отвечает «да», но первый ответ задерживает, пока тест не
// разрешит: в этот момент приходит событие возврата.
type slowBilling struct {
	calls   atomic.Int32
	entered chan struct{}
	release chan struct{}
}

func (b *slowBilling) Check(ctx context.Context, _ *billingv1.CheckRequest, _ ...grpc.CallOption) (*billingv1.CheckResponse, error) {
	if b.calls.Add(1) == 1 {
		close(b.entered)
		<-b.release
	}
	return &billingv1.CheckResponse{Allowed: true, Grant: billingv1.Grant_GRANT_PURCHASE}, nil
}

// Гонка «ответ billing против сброса»: проверка началась до возврата денег,
// событие возврата сбросило кэш, пока billing отвечал. Старое «да» не должно
// лечь в кэш — следующая проверка снова идёт в billing.
func TestForgetDuringCheckDoesNotCacheStaleGrant(t *testing.T) {
	b := &slowBilling{entered: make(chan struct{}), release: make(chan struct{})}
	c := New(b, nil)
	user, title := uuid.New(), uuid.New()
	done := make(chan struct{})
	go func() {
		defer close(done)
		if ok, _, _, err := c.Check(context.Background(), user, title); !ok || err != nil {
			t.Errorf("first check: %v %v", ok, err)
		}
	}()
	<-b.entered
	c.Forget(user, title) // событие возврата пришло, пока billing отвечал
	close(b.release)
	<-done
	if _, _, _, err := c.Check(context.Background(), user, title); err != nil {
		t.Fatal(err)
	}
	if n := b.calls.Load(); n != 2 {
		t.Fatalf("grant fetched before Forget must not be cached: billing calls = %d, want 2", n)
	}
	// Без сброса решение кэшируется как обычно.
	if _, _, _, err := c.Check(context.Background(), user, title); err != nil {
		t.Fatal(err)
	}
	if n := b.calls.Load(); n != 2 {
		t.Fatalf("fresh grant must be served from cache: billing calls = %d", n)
	}
}

// fakeBilling отвечает по таблице прав; down — billing недоступен,
// hang — billing принял вызов и молчит до конца срока ожидания.
type fakeBilling struct {
	calls      atomic.Int32
	down, hang atomic.Bool
	allowed    map[uuid.UUID]bool
	validUntil int64
}

func (b *fakeBilling) Check(ctx context.Context, req *billingv1.CheckRequest, _ ...grpc.CallOption) (*billingv1.CheckResponse, error) {
	b.calls.Add(1)
	if b.hang.Load() {
		<-ctx.Done()
		return nil, status.FromContextError(ctx.Err()).Err()
	}
	if b.down.Load() {
		return nil, status.Error(codes.Unavailable, "billing down")
	}
	if !b.allowed[uuid.MustParse(req.GetUserId())] {
		return &billingv1.CheckResponse{Denial: billingv1.Denial_DENIAL_NOT_ENTITLED}, nil
	}
	return &billingv1.CheckResponse{Allowed: true, Grant: billingv1.Grant_GRANT_PURCHASE, ValidUntilUnix: b.validUntil}, nil
}

// Кэш решений: свежее «да» — без вызова billing; после 5 минут при
// отказе billing — старое «да» не старше 30 минут; «нет» не кэшируется.
func TestDecisionCacheStaleIfError(t *testing.T) {
	ann, bob, film := uuid.New(), uuid.New(), uuid.New()
	b := &fakeBilling{allowed: map[uuid.UUID]bool{ann: true}}
	c := New(b, nil)
	t0 := time.Unix(1_800_000_000, 0)
	now := t0
	c.Now = func() time.Time { return now }
	check := func(user uuid.UUID) (bool, error) {
		ok, _, _, err := c.Check(context.Background(), user, film)
		return ok, err
	}

	if ok, err := check(ann); !ok || err != nil || b.calls.Load() != 1 {
		t.Fatalf("billing up: %v %v calls=%d", ok, err, b.calls.Load())
	}
	if ok, err := check(bob); ok || err != nil || b.calls.Load() != 2 {
		t.Fatalf("not entitled: %v %v calls=%d", ok, err, b.calls.Load())
	}
	b.down.Store(true)

	now = t0.Add(4 * time.Minute)
	if ok, err := check(ann); !ok || err != nil || b.calls.Load() != 2 {
		t.Fatalf("fresh decision must not call billing: %v %v calls=%d", ok, err, b.calls.Load())
	}
	if _, err := check(bob); status.Code(err) != codes.Unavailable {
		t.Fatalf("denial must not be cached: %v", err)
	}
	now = t0.Add(6 * time.Minute)
	if ok, err := check(ann); !ok || err != nil || b.calls.Load() != 4 {
		t.Fatalf("stale-if-error after 5 min: %v %v calls=%d", ok, err, b.calls.Load())
	}
	now = t0.Add(31 * time.Minute)
	if ok, err := check(ann); ok || err == nil {
		t.Fatalf("decision older than 30 min must not be used: %v %v", ok, err)
	}

	// Подписка кончается раньше 5 минут — свежесть до её конца.
	b2 := &fakeBilling{allowed: map[uuid.UUID]bool{ann: true}, validUntil: t0.Add(time.Minute).Unix()}
	c2 := New(b2, nil)
	now = t0
	c2.Now = func() time.Time { return now }
	_, _, _, _ = c2.Check(context.Background(), ann, film)
	now = t0.Add(2 * time.Minute)
	_, _, _, _ = c2.Check(context.Background(), ann, film)
	if n := b2.calls.Load(); n != 2 {
		t.Fatalf("decision must expire with subscription: calls=%d", n)
	}
}

// Зависший billing: каждый вызов обрывается по бюджету, после серии
// ошибок breaker размыкается и следующие вызовы до billing не доходят.
func TestBudgetThenBreakerOpens(t *testing.T) {
	b := &fakeBilling{}
	b.hang.Store(true)
	c := New(b, nil)
	c.Budget = 50 * time.Millisecond
	for i := 1; i <= 8; i++ {
		start := time.Now()
		_, _, _, err := c.Check(context.Background(), uuid.New(), uuid.New())
		d := time.Since(start)
		if status.Code(err) != codes.DeadlineExceeded || d < 50*time.Millisecond || d > 250*time.Millisecond {
			t.Fatalf("call %d: err=%v after %v, want DeadlineExceeded after ~50ms", i, err, d)
		}
	}
	start := time.Now()
	_, _, _, err := c.Check(context.Background(), uuid.New(), uuid.New())
	if !errors.Is(err, resil.ErrOpen) || time.Since(start) > 10*time.Millisecond {
		t.Fatalf("9th call: err=%v after %v, want circuit open at once", err, time.Since(start))
	}
	if n := b.calls.Load(); n != 8 {
		t.Fatalf("open breaker must not call billing: calls=%d", n)
	}
	t.Logf("8 calls cut at budget %v, then %v", c.Budget, err)
}

// Цена stale-if-error (TRADEOFFS 5.3): billing лежит, подписка кончилась, а
// решению меньше 30 минут — зритель смотрит. При живом billing — уже нет.
func TestExpiredSubscriptionPlaysOnlyWhileBillingIsDown(t *testing.T) {
	ann, film := uuid.New(), uuid.New()
	t0 := time.Unix(1_800_000_000, 0)
	now := t0
	b := &fakeBilling{allowed: map[uuid.UUID]bool{ann: true}, validUntil: t0.Add(time.Minute).Unix()}
	c := New(b, nil)
	c.Now = func() time.Time { return now }
	check := func() (bool, error) {
		ok, _, _, err := c.Check(context.Background(), ann, film)
		return ok, err
	}
	if ok, err := check(); !ok || err != nil {
		t.Fatalf("subscribed: %v %v", ok, err)
	}
	b.allowed[ann] = false // подписка кончилась через минуту
	b.down.Store(true)
	now = t0.Add(20 * time.Minute)
	if ok, err := check(); !ok || err != nil {
		t.Fatalf("billing down, decision is 20 min old: %v %v", ok, err)
	}
	now = t0.Add(31 * time.Minute)
	if ok, err := check(); ok || err == nil {
		t.Fatalf("billing down, decision is 31 min old: %v %v", ok, err)
	}
	b.down.Store(false)
	now = t0.Add(20 * time.Minute)
	if ok, err := check(); ok || err != nil {
		t.Fatalf("billing up: %v %v", ok, err)
	}
}

// Зрители закрывают страницу, пока billing отвечает: это не сбой billing.
func TestViewerCancelDoesNotOpenBreaker(t *testing.T) {
	b := &fakeBilling{}
	b.hang.Store(true)
	c := New(b, nil)
	c.Budget = 50 * time.Millisecond
	for i := 0; i < 20; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		go func() { time.Sleep(time.Millisecond); cancel() }()
		if _, _, _, err := c.Check(ctx, uuid.New(), uuid.New()); status.Code(err) != codes.Canceled {
			t.Fatalf("cancelled call %d: %v", i, err)
		}
	}
	if c.Breaker.Open() {
		t.Fatal("cancelled requests must not open the breaker")
	}
	// Свой бюджет считается по-прежнему: восемь обрывов размыкают цепь.
	for i := 0; i < 8; i++ {
		if _, _, _, err := c.Check(context.Background(), uuid.New(), uuid.New()); status.Code(err) != codes.DeadlineExceeded {
			t.Fatalf("budget call %d: %v", i, err)
		}
	}
	if !c.Breaker.Open() {
		t.Fatal("own deadline must open the breaker")
	}
}
