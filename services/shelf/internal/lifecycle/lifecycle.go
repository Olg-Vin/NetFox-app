// Package lifecycle — HTTP-сервер и фоновые воркеры под одним контекстом.
package lifecycle

import (
	"context"
	"log/slog"
	"net/http"
	"sync"

	"github.com/go-chi/chi/v5"

	"plenka/kit/web"
)

// Serve запускает сервер и воркеры. По сигналу (ctx) воркеры получают
// отмену, а сервер останавливается по бюджету sd (kit/web): /readyz — 503,
// пауза, ожидание начатых запросов. Воркеры живут от контекста процесса, а
// не от запроса: закрытое клиентом соединение не обрывает ретранслятор или
// проектор. Пулы базы закрывает main — после возврата Serve, то есть когда
// их пользователи уже закончили.
func Serve(ctx context.Context, log *slog.Logger, addr string, h http.Handler, health *web.Health, sd web.Shutdown, workers ...func(context.Context)) error {
	wctx, stopWorkers := context.WithCancel(ctx)
	defer stopWorkers()
	var wg sync.WaitGroup
	for _, w := range workers {
		wg.Add(1)
		go func() { defer wg.Done(); w(wctx) }()
	}
	r := chi.NewRouter()
	health.Mount(r)
	r.Mount("/", h)
	err := web.Serve(ctx, log, addr, r, health, sd)
	stopWorkers() // сервер мог упасть и без сигнала
	wg.Wait()
	return err
}
