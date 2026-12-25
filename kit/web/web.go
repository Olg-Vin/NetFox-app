// Package web — HTTP-обвязка сервисов на chi.
package web

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"

	"plenka/kit/env"
	"plenka/kit/principalhttp"
	"plenka/kit/problem"
	"plenka/kit/problemhttp"
)

// Handler — обработчик, возвращающий ошибку: один путь ошибок на сервис,
// без повторяющегося «if err != nil { writeError; return }».
type Handler func(w http.ResponseWriter, r *http.Request) error

// Adapt превращает Handler в http.HandlerFunc.
func Adapt(log *slog.Logger) func(Handler) http.HandlerFunc {
	return func(h Handler) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			err := h(w, r)
			if err == nil {
				return
			}
			p := problem.From(err)
			if p.Status >= 500 {
				log.ErrorContext(r.Context(), "request failed", "err", err, "path", r.URL.Path)
			}
			cp := *p
			cp.Trace = middleware.GetReqID(r.Context())
			problemhttp.Write(w, &cp)
		}
	}
}

// JSON пишет ответ.
func JSON(w http.ResponseWriter, status int, v any) error {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	if v == nil {
		return nil
	}
	return json.NewEncoder(w).Encode(v)
}

// NoContent — 204.
func NoContent(w http.ResponseWriter) error { w.WriteHeader(http.StatusNoContent); return nil }

// Bind читает JSON (до 256 КБ, неизвестные поля запрещены).
func Bind(r *http.Request, dst any) error {
	dec := json.NewDecoder(io.LimitReader(r.Body, 256<<10))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		if errors.Is(err, io.EOF) {
			return problem.New(http.StatusBadRequest, "empty_body", "Пустой запрос")
		}
		return problem.New(http.StatusBadRequest, "bad_json", "Некорректный JSON").With(err)
	}
	return nil
}

// Base — общий набор middleware: request id, реальный IP, журнал, восстановление.
func Base(log *slog.Logger) chi.Router {
	r := chi.NewRouter()
	r.Use(middleware.RequestID, middleware.RealIP, accessLog(log), middleware.Recoverer)
	return r
}

func accessLog(log *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if isProbe(r.URL.Path) {
				next.ServeHTTP(w, r)
				return
			}
			ww := middleware.NewWrapResponseWriter(w, r.ProtoMajor)
			start := time.Now()
			next.ServeHTTP(ww, r)
			log.InfoContext(r.Context(), "http",
				"method", r.Method, "path", r.URL.Path, "status", ww.Status(),
				"ms", time.Since(start).Milliseconds(), "req", middleware.GetReqID(r.Context()))
		})
	}
}

func isProbe(path string) bool {
	return path == "/livez" || path == "/readyz" || strings.HasPrefix(path, "/health")
}

// Health — /livez и /readyz (прежние имена /health/live и /health/ready
// оставлены). Смысл разный:
//
//   - /livez: процесс жив и обслуживает HTTP. Базу и Kafka не проверяет:
//     перезапуск сервиса их не починит, а только добавит подключений;
//   - /readyz: слать ли сюда новые запросы. 503, если процесс уже
//     останавливается (draining) или не отвечает своя база (degraded).
type Health struct {
	draining atomic.Bool
	Check    func(context.Context) error
}

func live(w http.ResponseWriter, _ *http.Request) {
	_ = JSON(w, 200, map[string]string{"status": "up"})
}

func (h *Health) ready(w http.ResponseWriter, r *http.Request) {
	if h.draining.Load() {
		_ = JSON(w, 503, map[string]string{"status": "draining"})
		return
	}
	if h.Check != nil {
		ctx, cancel := context.WithTimeout(r.Context(), time.Second)
		defer cancel()
		if err := h.Check(ctx); err != nil {
			_ = JSON(w, 503, map[string]string{"status": "degraded"})
			return
		}
	}
	_ = JSON(w, 200, map[string]string{"status": "ready"})
}

func (h *Health) Mount(r chi.Router) {
	for _, p := range []string{"/livez", "/health/live"} {
		r.Get(p, live)
	}
	for _, p := range []string{"/readyz", "/health/ready"} {
		r.Get(p, h.ready)
	}
}

// Shutdown — бюджет остановки. Drain: /readyz уже отвечает 503, но запросы
// ещё принимаются — балансировщик успевает убрать копию. Grace: новые
// соединения закрыты, ждём уже начатые запросы. Drain+Grace должны
// укладываться в срок платформы (stop_grace_period в compose), иначе она
// убьёт процесс раньше.
type Shutdown struct{ Drain, Grace time.Duration }

// ShutdownFrom читает SHUTDOWN_DRAIN и SHUTDOWN_TIMEOUT. Неверное значение —
// ошибка в e.Err(), сервис не запускается.
func ShutdownFrom(e *env.Reader) Shutdown {
	return Shutdown{
		Drain: e.DurIn("SHUTDOWN_DRAIN", 2*time.Second, 0, 30*time.Second),
		Grace: e.DurIn("SHUTDOWN_TIMEOUT", 10*time.Second, 100*time.Millisecond, time.Minute),
	}
}

// Serve запускает сервер; при отмене ctx: ready=503, пауза drain, Shutdown.
// Если начатые запросы не уложились в grace, возвращает ошибку: main выйдет
// с кодом 1, и оставшиеся соединения оборвёт завершение процесса.
func Serve(ctx context.Context, log *slog.Logger, addr string, h http.Handler, health *Health, sd Shutdown) error {
	var active atomic.Int64
	counted := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !isProbe(r.URL.Path) {
			active.Add(1)
			defer active.Add(-1)
		}
		h.ServeHTTP(w, r)
	})
	srv := &http.Server{Addr: addr, Handler: counted, ReadHeaderTimeout: 3 * time.Second, IdleTimeout: 90 * time.Second}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	errc := make(chan error, 1)
	go func() { errc <- srv.Serve(ln) }()
	log.Info("listening", "addr", ln.Addr().String(), "drain", sd.Drain.String(), "grace", sd.Grace.String())
	select {
	case err := <-errc:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
	}
	if health != nil {
		health.draining.Store(true)
	}
	log.Info("draining", "active", active.Load())
	// Даём балансировщику заметить 503 на /readyz, прежде чем перестать
	// принимать новые соединения.
	time.Sleep(sd.Drain)
	start := time.Now()
	sctx, cancel := context.WithTimeout(context.Background(), sd.Grace)
	defer cancel()
	if err := srv.Shutdown(sctx); err != nil {
		log.Error("shutdown budget exhausted", "active", active.Load(), "grace", sd.Grace.String())
		return fmt.Errorf("shutdown: %w", err)
	}
	log.Info("stopped", "waited_ms", time.Since(start).Milliseconds())
	return nil
}

// Secured — роутер сервиса за gateway: проверка подписи заголовков личности.
func Secured(log *slog.Logger, signer principalhttp.Signer) chi.Router {
	r := Base(log)
	r.Use(signer.Middleware)
	return r
}
