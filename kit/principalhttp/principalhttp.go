// Package principalhttp — подписанные заголовки личности: gateway их ставит
// (Signer.Stamp), сервис за ним проверяет (Signer.Middleware).
package principalhttp

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"strconv"
	"time"

	"plenka/kit/principal"
	"plenka/kit/problem"
	"plenka/kit/problemhttp"
)

const (
	HUser  = "X-Plenka-User"
	HRole  = "X-Plenka-Role"
	HBirth = "X-Plenka-Birth"
	HTime  = "X-Plenka-Ts"
	HSig   = "X-Plenka-Sig"
)

// MaxSkew — сколько живёт подпись.
const MaxSkew = 60 * time.Second

type Signer struct {
	Key []byte
	Now func() time.Time
}

func (s Signer) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

func (s Signer) mac(method, path, user, role, birth, ts string) string {
	m := hmac.New(sha256.New, s.Key)
	m.Write([]byte(method + "\n" + path + "\n" + user + "\n" + role + "\n" + birth + "\n" + ts))
	return hex.EncodeToString(m.Sum(nil))
}

// Stamp кладёт подписанные заголовки в запрос (gateway).
func (s Signer) Stamp(r *http.Request, p principal.Principal) {
	h := r.Header
	ts := strconv.FormatInt(s.now().Unix(), 10)
	birth := strconv.Itoa(p.BirthYear)
	h.Set(HUser, p.UserID)
	h.Set(HRole, string(p.Role))
	h.Set(HBirth, birth)
	h.Set(HTime, ts)
	h.Set(HSig, s.mac(r.Method, r.URL.EscapedPath(), p.UserID, string(p.Role), birth, ts))
}

// Strip удаляет заголовки, пришедшие от клиента (gateway, до Stamp).
func Strip(h http.Header) {
	for _, k := range []string{HUser, HRole, HBirth, HTime, HSig} {
		h.Del(k)
	}
}

// Read проверяет подпись. ok=false — анонимный запрос; err — подделка.
func (s Signer) Read(r *http.Request) (principal.Principal, bool, error) {
	h := r.Header
	user, sig := h.Get(HUser), h.Get(HSig)
	if user == "" && sig == "" {
		return principal.Principal{}, false, nil
	}
	role, birth, ts := h.Get(HRole), h.Get(HBirth), h.Get(HTime)
	if !hmac.Equal([]byte(sig), []byte(s.mac(r.Method, r.URL.EscapedPath(), user, role, birth, ts))) {
		return principal.Principal{}, false, problem.New(http.StatusUnauthorized, "bad_signature", "Запрос не прошёл через gateway")
	}
	sec, err := strconv.ParseInt(ts, 10, 64)
	if err != nil || s.now().Sub(time.Unix(sec, 0)).Abs() > MaxSkew {
		return principal.Principal{}, false, problem.New(http.StatusUnauthorized, "stale_signature", "Подпись запроса устарела")
	}
	b, _ := strconv.Atoi(birth)
	rl := principal.Role(role)
	if rl != principal.Viewer && rl != principal.Admin {
		return principal.Principal{}, false, problem.New(http.StatusUnauthorized, "bad_role", "Неизвестная роль")
	}
	return principal.Principal{UserID: user, Role: rl, BirthYear: b}, true, nil
}

// Middleware читает подписанные заголовки и кладёт пользователя в контекст.
func (s Signer) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p, ok, err := s.Read(r)
		if err != nil {
			problemhttp.Write(w, problem.From(err))
			return
		}
		if ok {
			r = r.WithContext(principal.With(r.Context(), p))
		}
		next.ServeHTTP(w, r)
	})
}
