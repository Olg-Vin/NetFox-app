// Package httpkit — общая HTTP-обвязка двух сервисов «Полок»: пределы
// ресурсов, JSON-ответы, зритель из подписанной личности gateway.
package httpkit

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/google/uuid"

	"plenka/kit/principal"
	"plenka/kit/principalhttp"
)

const (
	MaxBody     = 64 << 10 // 64 КиБ
	MaxInFlight = 32
	Timeout     = 3 * time.Second
)

// Bound — пределы: тело до 64 КиБ, не больше max запросов одновременно
// (лишние сразу получают 503, а не ждут), контекст запроса — 3 с.
func Bound(next http.Handler, max int) http.Handler {
	slots := make(chan struct{}, max)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		default:
			w.Header().Set("Retry-After", "1")
			JSON(w, http.StatusServiceUnavailable, map[string]string{"code": "overloaded"})
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), Timeout)
		defer cancel()
		r.Body = http.MaxBytesReader(w, r.Body, MaxBody)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func JSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// ErrNoViewer — запрос без подписанной личности зрителя.
var ErrNoViewer = errors.New("no viewer")

// Tenant — арендатор = зритель из подписи gateway. Заголовок X-Tenant-ID
// или поле в теле не принимаются: подставить чужого зрителя клиент не может.
func Tenant(r *http.Request) (uuid.UUID, error) {
	p, ok := principal.From(r.Context())
	if !ok || p.Role != principal.Viewer {
		return uuid.Nil, ErrNoViewer
	}
	return uuid.Parse(p.UserID)
}

// Secure — проверка подписи gateway, затем пределы.
func Secure(key []byte, h http.Handler) http.Handler { return SecureN(key, h, MaxInFlight) }

// SecureN — то же со своим пределом одновременных запросов.
func SecureN(key []byte, h http.Handler, max int) http.Handler {
	return principalhttp.Signer{Key: key}.Middleware(Bound(h, max))
}
