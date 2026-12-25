package shelf_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"plenka/kit/pgkit"
	"plenka/kit/principal"
	"plenka/kit/principalhttp"
	"plenka/shelf/internal/command"
	"plenka/shelf/internal/commandhttp"
	"plenka/shelf/internal/commandpg"
	"plenka/shelf/internal/httpkit"
	"plenka/shelf/internal/sharding"
)

// tap — прокси перед базой шарда. Умеет то же, что docker: up — пропускает,
// hung — принимает соединения и молчит (pause), down — отказывает (stop).
type tap struct {
	target string
	ln     net.Listener
	mode   atomic.Value // up | hung | down
}

func newTap(t *testing.T, dsn, mode string) (*tap, string) {
	t.Helper()
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &tap{target: u.Host, ln: ln}
	p.mode.Store(mode)
	t.Cleanup(func() { p.mode.Store("up"); ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go p.serve(c)
		}
	}()
	u.Host = ln.Addr().String()
	return p, u.String()
}

func (p *tap) serve(c net.Conn) {
	defer c.Close()
	if p.mode.Load() == "down" {
		return
	}
	s, err := net.Dial("tcp", p.target)
	if err != nil {
		return
	}
	defer s.Close()
	pipe := func(dst, src net.Conn, done chan<- struct{}) {
		defer func() { done <- struct{}{} }()
		buf := make([]byte, 32<<10)
		for {
			n, err := src.Read(buf)
			for p.mode.Load() == "hung" {
				time.Sleep(10 * time.Millisecond)
			}
			if n > 0 {
				if _, werr := dst.Write(buf[:n]); werr != nil {
					return
				}
			}
			if err != nil {
				return
			}
		}
	}
	done := make(chan struct{}, 2)
	go pipe(s, c, done)
	go pipe(c, s, done)
	<-done
}

// lazyShards — шарды стенда так, как их видит сервис: пулы без ожидания базы,
// shard-a — через прокси.
func lazyShards(t *testing.T, mode string) (*tap, *sharding.Attacher, map[string]*pgxpool.Pool) {
	t.Helper()
	ctx := context.Background()
	open := func(dsn string) *pgxpool.Pool {
		p, err := pgkit.Lazy(ctx, withSchema(dsn, "shard_it"), 8)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { pgkit.CloseWithin(p, time.Second) })
		return p
	}
	proxy, appA := newTap(t, os.Getenv("TEST_SHARD_A_APP_DSN"), mode)
	u, _ := url.Parse(os.Getenv("TEST_SHARD_A_DSN"))
	u.Host = proxy.ln.Addr().String()
	a := sharding.Shard{ID: "shard-a", App: open(appA), Owner: open(u.String())}
	b := sharding.Shard{ID: "shard-b", App: open(os.Getenv("TEST_SHARD_B_APP_DSN")), Owner: open(os.Getenv("TEST_SHARD_B_DSN"))}
	att := &sharding.Attacher{Shards: []sharding.Shard{a, b}, Gates: sharding.NewGates([]string{"shard-a", "shard-b"}, sharding.PerShard),
		Log: slog.New(slog.NewTextHandler(io.Discard, nil)), Work: func(ctx context.Context, _ sharding.Shard) { <-ctx.Done() }}
	return proxy, att, map[string]*pgxpool.Pool{"shard-a": a.App, "shard-b": b.App}
}

// commandServer — сервис команд с теми же пределами, что в main, за подписью.
func commandServer(t *testing.T, st *shardStand, att *sharding.Attacher, pools map[string]*pgxpool.Pool) func(tenant uuid.UUID, key string, shelfID uuid.UUID) (int, string) {
	t.Helper()
	router := sharding.NewRouter(sharding.Catalog{DB: st.catalog}, pools)
	if err := router.Reload(context.Background()); err != nil {
		t.Fatal(err)
	}
	svc := command.Service{Writer: commandpg.Store{Router: router, Gates: att.Gates}}
	key := []byte("test-key")
	srv := httptest.NewServer(httpkit.SecureN(key, commandhttp.Handler(svc, slog.New(slog.NewTextHandler(io.Discard, nil))), sharding.InFlight(len(pools))))
	t.Cleanup(srv.Close)
	return func(tenant uuid.UUID, idem string, shelfID uuid.UUID) (int, string) {
		body := fmt.Sprintf(`{"shelf_id":"%s","name":"На вечер","max_planned":5}`, shelfID)
		req, _ := http.NewRequest("POST", srv.URL+"/v1/shelves", bytes.NewBufferString(body))
		req.Header.Set("Idempotency-Key", idem)
		principalhttp.Signer{Key: key}.Stamp(req, principal.Principal{UserID: tenant.String(), Role: principal.Viewer})
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			return 0, err.Error()
		}
		defer res.Body.Close()
		b, _ := io.ReadAll(res.Body)
		return res.StatusCode, strings.TrimSpace(string(b))
	}
}

// Шард завис под потоком команд: его зрители получают 503, зрители живого
// шарда пишут как обычно. Шард вернулся — повтор с тем же ключом проходит.
func TestHungShardDoesNotBlockOthers(t *testing.T) {
	st := shardSetup(t)
	proxy, att, pools := lazyShards(t, "up")
	if err := att.First(context.Background(), 10*time.Second); err != nil {
		t.Fatal(err)
	}
	create := commandServer(t, st, att, pools)
	if code, body := create(anya, "warm-up-a", uuid.New()); code != 201 {
		t.Fatal(code, body)
	}
	proxy.mode.Store("hung")

	// 100 команд сразу — больше любого предела сервиса
	var wg sync.WaitGroup
	var mu sync.Mutex
	codes := map[string]int{}
	for i := range 100 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			code, body := create(anya, fmt.Sprintf("hung-a-%04d", i), uuid.New())
			mu.Lock()
			codes[fmt.Sprint(code, " ", body)]++
			mu.Unlock()
		}()
	}
	time.Sleep(300 * time.Millisecond) // места shard-a заняты
	var worst time.Duration
	for i := range 40 {
		start := time.Now()
		if code, body := create(boris, fmt.Sprintf("live-b-%04d", i), uuid.New()); code != 201 {
			t.Fatalf("команда %d к живому шарду: %d %s", i, code, body)
		}
		worst = max(worst, time.Since(start))
	}
	wg.Wait()
	t.Logf("shard-a завис, 100 команд к нему: %v; shard-b: 40 из 40 прошли, дольше всех %d мс", codes, worst.Milliseconds())
	if codes[`503 {"code":"shard_busy"}`] < 100-2*sharding.PerShard || worst > time.Second {
		t.Fatal("зависший шард не отказал сразу или задержал живой")
	}

	proxy.mode.Store("up")
	id := uuid.New()
	deadline := time.Now().Add(20 * time.Second)
	for {
		code, body := create(anya, "hung-a-retry", id)
		if code == 201 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("шард вернулся, а команды не проходят:", code, body)
		}
		time.Sleep(200 * time.Millisecond)
	}
	if code, body := create(anya, "hung-a-retry", id); code != 201 || !strings.Contains(body, id.String()) {
		t.Fatal("повтор ключа:", code, body)
	}
	ctx := context.Background()
	var shelves, journal int
	err := pgx.BeginFunc(ctx, st.app["shard-a"], func(tx pgx.Tx) error {
		if err := pgkit.AsUser(ctx, tx, anya.String()); err != nil {
			return err
		}
		return tx.QueryRow(ctx, `SELECT (SELECT count(*) FROM shelves WHERE id = $1),
			(SELECT count(*) FROM command_requests WHERE key = 'hung-a-retry')`, id).Scan(&shelves, &journal)
	})
	if err != nil || shelves != 1 || journal != 1 {
		t.Fatalf("после повтора полок %d, записей журнала %d, err %v; ждали по одной", shelves, journal, err)
	}
}

// Сервис стартует с одним живым шардом. Второй закрыт, пока не поднимется и
// не пройдёт проверки. Проверяем оба вида отказа: шард лежит и шард завис.
func TestStartWithOneShardUnavailable(t *testing.T) {
	for _, mode := range []string{"down", "hung"} {
		t.Run(mode, func(t *testing.T) {
			st := shardSetup(t)
			proxy, att, pools := lazyShards(t, mode)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			start := time.Now()
			if err := att.First(ctx, 10*time.Second); err != nil {
				t.Fatal(err)
			}
			took := time.Since(start)
			finished := make(chan struct{})
			go func() { att.Run(ctx); close(finished) }()
			create := commandServer(t, st, att, pools)
			if code, body := create(boris, "start-b-0001", uuid.New()); code != 201 {
				t.Fatal("живой шард:", code, body)
			}
			if code, body := create(anya, "start-a-0001", uuid.New()); code != 503 || !strings.Contains(body, "shard_unavailable") {
				t.Fatal("закрытый шард:", code, body)
			}
			if err := att.Ready(ctx); err != nil {
				t.Fatal("готовность:", err)
			}
			proxy.mode.Store("up")
			up := time.Now()
			for !att.Gates.IsOpen("shard-a") {
				if time.Since(up) > 15*time.Second {
					t.Fatal("шард поднялся, но не подключён")
				}
				time.Sleep(50 * time.Millisecond)
			}
			if code, body := create(anya, "start-a-0001", uuid.New()); code != 201 {
				t.Fatal("после подключения:", code, body)
			}
			t.Logf("%s: старт за %d мс, шард подключён через %d мс", mode, took.Milliseconds(), time.Since(up).Milliseconds())
			cancel()
			<-finished
		})
	}
}

// Шард ответил, но не прошёл проверки: сервис не стартует, а поднявшийся
// позже чужой шард остаётся закрытым.
func TestWrongShardStaysClosed(t *testing.T) {
	for _, c := range []struct{ name, spoil string }{
		{"чужое имя", `UPDATE local_shard_identity SET shard_id = 'shard-x'`},
		{"нет имени", `DELETE FROM local_shard_identity`},
		{"старая схема", `DELETE FROM kit_migrations WHERE name = '004_outbox_queue.sql'`},
		{"роль данных пишет барьеры", `GRANT INSERT ON tenant_fences TO PUBLIC`},
	} {
		t.Run(c.name, func(t *testing.T) {
			st := shardSetup(t)
			if _, err := st.owner["shard-a"].Exec(context.Background(), c.spoil); err != nil {
				t.Fatal(err)
			}
			_, att, _ := lazyShards(t, "up")
			err := att.First(context.Background(), 5*time.Second)
			t.Log(err)
			if err == nil || !strings.Contains(err.Error(), "shard failed checks") || att.Gates.IsOpen("shard-a") {
				t.Fatal("шард с неверными настройками принят")
			}

			proxy, att, _ := lazyShards(t, "down")
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := att.First(ctx, 5*time.Second); err != nil {
				t.Fatal(err)
			}
			proxy.mode.Store("up")
			att.Run(ctx)
			if att.Gates.IsOpen("shard-a") {
				t.Fatal("чужой шард подключён после подъёма")
			}
		})
	}
}
