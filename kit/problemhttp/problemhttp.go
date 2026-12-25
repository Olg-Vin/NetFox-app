// Package problemhttp пишет problem.Problem в HTTP-ответ. Отделён от
// kit/problem, чтобы домен с его ошибками не тянул за собой net/http.
package problemhttp

import (
	"encoding/json"
	"net/http"

	"plenka/kit/problem"
)

// Write отправляет application/problem+json.
func Write(w http.ResponseWriter, p *problem.Problem) {
	w.Header().Set("Content-Type", "application/problem+json; charset=utf-8")
	w.WriteHeader(p.Status)
	_ = json.NewEncoder(w).Encode(p)
}
