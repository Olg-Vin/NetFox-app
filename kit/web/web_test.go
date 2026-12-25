package web

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
)

func get(h http.Handler, path string) int {
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
	return w.Code
}

// /livez и /readyz отвечают на разные вопросы: база упала — процесс жив, но
// запросы ему слать не надо; остановка началась — то же самое.
func TestLivenessIsNotReadiness(t *testing.T) {
	var dbErr error
	h := &Health{Check: func(context.Context) error { return dbErr }}
	r := chi.NewRouter()
	h.Mount(r)
	step := func(name string, live, ready int) {
		t.Helper()
		if l, rd := get(r, "/livez"), get(r, "/readyz"); l != live || rd != ready {
			t.Errorf("%s: livez %d, readyz %d; ждали %d и %d", name, l, rd, live, ready)
		}
	}
	step("база отвечает", 200, 200)
	dbErr = errors.New("connection refused")
	step("база упала", 200, 503)
	dbErr = nil
	step("база вернулась", 200, 200)
	h.draining.Store(true)
	step("остановка", 200, 503)
}

func serve(t *testing.T, sd Shutdown, work time.Duration) (status int, clientErr, serveErr error, readyDuringDrain int) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	started := make(chan struct{})
	h := &Health{}
	r := chi.NewRouter()
	h.Mount(r)
	r.Get("/slow", func(w http.ResponseWriter, _ *http.Request) {
		close(started)
		time.Sleep(work)
		w.WriteHeader(204)
	})
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	done := make(chan error, 1)
	go func() { done <- Serve(ctx, slog.New(slog.NewTextHandler(io.Discard, nil)), addr, r, h, sd) }()
	for i := 0; i < 100; i++ {
		if resp, err := http.Get("http://" + addr + "/readyz"); err == nil {
			resp.Body.Close()
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	type answer struct {
		code int
		err  error
	}
	res := make(chan answer, 1)
	go func() {
		resp, err := http.Get("http://" + addr + "/slow")
		if err != nil {
			res <- answer{0, err}
			return
		}
		resp.Body.Close()
		res <- answer{resp.StatusCode, nil}
	}()
	<-started
	stop()
	time.Sleep(sd.Drain / 2)
	if resp, err := http.Get("http://" + addr + "/readyz"); err == nil {
		readyDuringDrain = resp.StatusCode
		resp.Body.Close()
	}
	serveErr = <-done
	a := <-res
	return a.code, a.err, serveErr, readyDuringDrain
}

func TestShutdownWaitsForActiveRequest(t *testing.T) {
	code, cerr, serr, ready := serve(t, Shutdown{Drain: 200 * time.Millisecond, Grace: 2 * time.Second}, 500*time.Millisecond)
	if code != 204 || cerr != nil || serr != nil || ready != 503 {
		t.Fatalf("бюджета хватает: ответ %d %v, Serve %v, readyz в паузе %d", code, cerr, serr, ready)
	}
}

// Бюджета мало: Serve возвращает ошибку, не дождавшись запроса. Сам запрос
// Shutdown не обрывает (здесь он дорабатывает) — в сервисе его оборвёт выход
// процесса, это видно в опыте scripts/kp/01-shutdown.sh.
func TestShutdownBudgetIsLimited(t *testing.T) {
	start := time.Now()
	_, _, serr, _ := serve(t, Shutdown{Drain: 0, Grace: 100 * time.Millisecond}, 700*time.Millisecond)
	if !errors.Is(serr, context.DeadlineExceeded) {
		t.Fatalf("ждали DeadlineExceeded, получили %v через %s", serr, time.Since(start))
	}
}
