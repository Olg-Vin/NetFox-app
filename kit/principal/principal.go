// Package principal — кто выполняет запрос.
//
// Аутентификацию делает gateway: по cookie сессии он узнаёт пользователя у
// identity и передаёт его сервисам заголовками X-Plenka-*. Чтобы сервис не
// поверил заголовкам, подставленным в обход gateway, заголовки подписаны
// HMAC общим внутренним ключом и действительны 60 секунд. В подпись входят
// метод и путь запроса: перехваченные заголовки нельзя приложить к другому
// запросу (например, подпись от GET /api/titles — к DELETE /api/admin/...).
//
// Здесь — только личность и роль: этот пакет импортируют домен и сценарии.
// Подпись и заголовки — транспорт, они в kit/principalhttp.
package principal

import (
	"context"
	"strings"
	"time"

	"plenka/kit/problem"
)

type Role string

const (
	Viewer Role = "viewer"
	Admin  Role = "admin"
)

type Principal struct {
	UserID    string
	Role      Role
	BirthYear int // 0 — не указан
}

// Age — полных лет на текущий год (приближённо, по году рождения).
func (p Principal) Age(now time.Time) int {
	if p.BirthYear == 0 {
		return 0
	}
	return now.Year() - p.BirthYear
}

type key struct{}

func With(ctx context.Context, p Principal) context.Context { return context.WithValue(ctx, key{}, p) }

func From(ctx context.Context) (Principal, bool) {
	p, ok := ctx.Value(key{}).(Principal)
	return p, ok
}

// Need — пользователь обязателен; roles — допустимые роли (пусто — любая).
func Need(ctx context.Context, roles ...Role) (Principal, error) {
	p, ok := From(ctx)
	if !ok {
		return p, problem.Unauthenticated()
	}
	if len(roles) == 0 {
		return p, nil
	}
	for _, r := range roles {
		if p.Role == r {
			return p, nil
		}
	}
	return p, problem.Forbidden("Раздел доступен только " + roleNames(roles))
}

func roleNames(roles []Role) string {
	names := make([]string, 0, len(roles))
	for _, r := range roles {
		switch r {
		case Admin:
			names = append(names, "администратору")
		case Viewer:
			names = append(names, "зрителю")
		}
	}
	return strings.Join(names, " и ")
}
