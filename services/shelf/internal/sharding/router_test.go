package sharding

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"plenka/shelf/internal/command"
)

var (
	anya  = uuid.MustParse("0a000000-0000-4000-8000-000000000001") // бакет 42
	boris = uuid.MustParse("0b000000-0000-4000-8000-000000000002") // бакет 112
	known = map[string]*pgxpool.Pool{"shard-a": nil, "shard-b": nil}
)

// good — правильный снимок: 0–63 на shard-a, 64–127 на shard-b.
func good(version int64) *Snapshot {
	s := &Snapshot{Version: version, Enabled: map[string]bool{"shard-a": true, "shard-b": true},
		Tenants: map[uuid.UUID]TenantPlacement{
			anya:  {Bucket: 42, Epoch: 1, State: "active"},
			boris: {Bucket: 112, Epoch: 1, State: "active"},
		}}
	for b := range s.Buckets {
		s.Buckets[b] = "shard-a"
		if b >= 64 {
			s.Buckets[b] = "shard-b"
		}
	}
	return s
}

type fixed struct{ s *Snapshot }

func (f fixed) Load(context.Context) (*Snapshot, error) { return f.s, nil }

// Вариант А, п. 2: загрузка отвергает негодный снимок.
func TestValidateRejectsBrokenSnapshots(t *testing.T) {
	for _, tt := range []struct {
		name  string
		spoil func(*Snapshot)
		want  string
	}{
		{"пропущен бакет", func(s *Snapshot) { s.Buckets[77] = "" }, "bucket 77 has no shard"},
		{"неизвестный шард", func(s *Snapshot) { s.Buckets[5] = "shard-x" }, `unknown or disabled shard "shard-x"`},
		{"выключенный шард", func(s *Snapshot) { s.Enabled["shard-b"] = false }, `unknown or disabled shard "shard-b"`},
		{"бакет каталога не равен BucketFor", func(s *Snapshot) { s.Tenants[anya] = TenantPlacement{Bucket: 41, Epoch: 1} }, "catalog bucket=41 computed=42"},
		{"бакет вне диапазона", func(s *Snapshot) { s.Tenants[boris] = TenantPlacement{Bucket: 128, Epoch: 1} }, "invalid bucket 128"},
		{"неизвестный выделенный шард", func(s *Snapshot) {
			s.Tenants[anya] = TenantPlacement{Bucket: 42, Epoch: 1, DedicatedShardID: "shard-z"}
		}, `dedicated to unknown or disabled shard "shard-z"`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s := good(5)
			tt.spoil(s)
			r := NewRouter(fixed{s}, known)
			err := r.Reload(context.Background())
			if !errors.Is(err, ErrBadSnapshot) || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("got %v", err)
			}
			if r.Version() != 0 {
				t.Fatal("broken snapshot must not be published")
			}
		})
	}
}

// Вариант А, п. 2: маршрутизация — неизвестный и заблокированный зритель.
func TestRouteTenant(t *testing.T) {
	s := good(1)
	s.Tenants[uuid.MustParse("0c000000-0000-4000-8000-000000000003")] = TenantPlacement{Bucket: 13, Epoch: 2, State: "blocked"}
	r := NewRouter(fixed{s}, known)
	if _, err := r.RouteTenant(anya); !errors.Is(err, ErrNotLoaded) {
		t.Fatal("route before load must fail")
	}
	if err := r.Reload(context.Background()); err != nil {
		t.Fatal(err)
	}
	a, err := r.RouteTenant(anya)
	b, err2 := r.RouteTenant(boris)
	t.Logf("Галя bucket=%d route=%s; Денис bucket=%d route=%s", a.Bucket, a.ShardID, b.Bucket, b.ShardID)
	if err != nil || err2 != nil || a.ShardID != "shard-a" || b.ShardID != "shard-b" {
		t.Fatal(a, b, err, err2)
	}
	if _, err := r.RouteTenant(uuid.New()); !errors.Is(err, ErrUnknownTenant) {
		t.Fatalf("unknown: %v", err)
	}
	if _, err := r.RouteTenant(uuid.MustParse("0c000000-0000-4000-8000-000000000003")); !errors.Is(err, ErrUnknownTenant) {
		t.Fatalf("blocked: %v", err)
	}
	// старая версия не публикуется
	if err := NewRouter(fixed{good(1)}, known).publish(good(1)); err != nil {
		t.Fatal(err)
	}
	if err := r.publish(good(0)); err == nil || !strings.Contains(err.Error(), "downgrade") {
		t.Fatalf("downgrade: %v", err)
	}
}

// counter — источник, который на каждую загрузку отдаёт новую версию.
// Чётная версия: все бакеты на shard-a, нечётная — на shard-b; эпоха зрителя
// равна версии. По паре (шард, эпоха) читатель проверяет, что маршрут взят
// из одного целого снимка, а не склеен из двух.
type counter struct{ v atomic.Int64 }

func (c *counter) Load(context.Context) (*Snapshot, error) {
	v := c.v.Add(1)
	s := good(v)
	shard := "shard-a"
	if v%2 == 1 {
		shard = "shard-b"
	}
	for b := range s.Buckets {
		s.Buckets[b] = shard
	}
	s.Tenants[anya] = TenantPlacement{Bucket: 42, Epoch: v, State: "active"}
	s.Tenants[boris] = TenantPlacement{Bucket: 112, Epoch: v, State: "active"}
	return s, nil
}

// Вариант А, п. 3: 100 читателей и 20 обновляющих одновременно (go test -race).
func TestConcurrentRouteAndReload(t *testing.T) {
	src := &counter{}
	r := NewRouter(src, known)
	if err := r.Reload(context.Background()); err != nil {
		t.Fatal(err)
	}
	var routes, reloads, refused atomic.Int64
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				if err := r.Reload(context.Background()); err != nil {
					if !strings.Contains(err.Error(), "downgrade") {
						t.Error(err)
						return
					}
					refused.Add(1) // медленная горутина принесла старую версию — отказ
				} else {
					reloads.Add(1)
				}
			}
		}()
	}
	var readers sync.WaitGroup
	for i := 0; i < 100; i++ {
		readers.Add(1)
		go func(i int) {
			defer readers.Done()
			tenant := anya
			if i%2 == 1 {
				tenant = boris
			}
			for {
				select {
				case <-stop:
					return
				default:
				}
				rt, err := r.RouteTenant(tenant)
				if err != nil {
					t.Error(err)
					return
				}
				want := "shard-a"
				if rt.Epoch%2 == 1 {
					want = "shard-b"
				}
				if rt.ShardID != want {
					t.Errorf("torn route: epoch %d on %s", rt.Epoch, rt.ShardID)
					return
				}
				routes.Add(1)
			}
		}(i)
	}
	wg.Wait()
	close(stop)
	readers.Wait()
	t.Logf("маршрутов %d, публикаций %d, отказов «старая версия» %d, итоговая версия %d", routes.Load(), reloads.Load(), refused.Load(), r.Version())
	if r.Version() != src.v.Load() {
		t.Fatalf("final version %d, newest loaded %d", r.Version(), src.v.Load())
	}
}

// Ошибки маршрута для прикладного слоя — ошибки command (ПКП-7): адаптер
// HTTP проверяет их и не импортирует sharding.
func TestRouteErrorsAreCommandErrors(t *testing.T) {
	for _, tt := range []struct {
		err  error
		want error
	}{
		{ErrUnknownTenant, command.ErrTenantNotPlaced},
		{fmt.Errorf("route epoch=1 shard epoch=2: %w", ErrStaleRoute), command.ErrTenantMoving},
		{ErrNotLoaded, command.ErrTenantMoving},
	} {
		if !errors.Is(tt.err, tt.want) || errors.Is(tt.err, ErrBadSnapshot) {
			t.Fatalf("%v is not %v", tt.err, tt.want)
		}
	}
	if errors.Is(ErrUnknownTenant, ErrNotLoaded) || errors.Is(ErrNotLoaded, ErrStaleRoute) {
		t.Fatal("route errors must stay distinct")
	}
}
