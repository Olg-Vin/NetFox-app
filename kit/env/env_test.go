package env

import (
	"strings"
	"testing"
	"time"
)

func TestDurIn(t *testing.T) {
	const name = "SHUTDOWN_TIMEOUT"
	for _, c := range []struct {
		raw  string
		want time.Duration
		bad  string
	}{
		{"", 10 * time.Second, ""},
		{"3s", 3 * time.Second, ""},
		{"1m", time.Minute, ""},
		{"0s", 0, "out of range"},
		{"-5s", 0, "out of range"},
		{"2m", 0, "out of range"},
		{"10", 0, "missing unit"},
		{"скоро", 0, "invalid duration"},
	} {
		t.Setenv(name, c.raw)
		var r Reader
		d := r.DurIn(name, 10*time.Second, 100*time.Millisecond, time.Minute)
		err := r.Err()
		if c.bad == "" && (err != nil || d != c.want) {
			t.Errorf("%q: %s %v", c.raw, d, err)
		}
		if c.bad != "" && (err == nil || !strings.Contains(err.Error(), c.bad) || !strings.Contains(err.Error(), name)) {
			t.Errorf("%q: ждали %q, получили %v", c.raw, c.bad, err)
		}
	}
}

// Ошибки копятся: о двух неверных переменных сервис говорит сразу.
func TestErrorsAreCollected(t *testing.T) {
	t.Setenv("A_TIMEOUT", "0s")
	var r Reader
	r.Must("NO_SUCH_KEY")
	r.DurIn("A_TIMEOUT", time.Second, time.Second, time.Minute)
	if err := r.Err(); err == nil || !strings.Contains(err.Error(), "NO_SUCH_KEY is required") || !strings.Contains(err.Error(), "A_TIMEOUT") {
		t.Fatal(err)
	}
}
