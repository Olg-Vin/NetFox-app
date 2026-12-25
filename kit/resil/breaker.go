// Package resil — circuit breaker по доле ошибок в скользящем окне.
//
// Счётчик «N отказов подряд» не замечает частичную деградацию: если падает
// каждый третий вызов, подряд их никогда не бывает пять. Здесь решение
// принимается по доле ошибок среди последних Window вызовов.
package resil

import (
	"errors"
	"sync"
	"time"
)

var ErrOpen = errors.New("circuit open")

type Breaker struct {
	Window    int           // сколько последних вызовов учитывать
	MinCalls  int           // меньше — статистики недостаточно
	Threshold float64       // доля ошибок для размыкания (0..1)
	Cooldown  time.Duration // сколько держать разомкнутым
	Now       func() time.Time

	mu       sync.Mutex
	ring     []bool // true — ошибка
	pos, n   int
	openedAt time.Time
	state    int // 0 closed, 1 open, 2 half-open
	probing  bool
	epoch    int // растёт при каждой смене состояния
}

// Outcome — чем кончился вызов.
type Outcome int

const (
	Success Outcome = iota
	Failure
	// Ignored — о соседе вызов ничего не сказал (зритель закрыл страницу и
	// отменил запрос): счётчики и состояние не меняются, занятая проба
	// освобождается для следующего вызова.
	Ignored
)

func New(window, minCalls int, threshold float64, cooldown time.Duration) *Breaker {
	return &Breaker{Window: window, MinCalls: minCalls, Threshold: threshold, Cooldown: cooldown, ring: make([]bool, window)}
}

func (b *Breaker) now() time.Time {
	if b.Now != nil {
		return b.Now()
	}
	return time.Now()
}

// Start — можно ли сделать вызов. done обязательно вызвать с исходом.
//
// Исход засчитывается только тому состоянию, в котором вызов начался:
// вызов, ушедший до размыкания и вернувшийся с ошибкой позже, не продлевает
// паузу и не выдаёт себя за результат пробы.
func (b *Breaker) Start() (done func(Outcome), err error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.state == 1 {
		if b.now().Sub(b.openedAt) < b.Cooldown {
			return nil, ErrOpen
		}
		b.to(2)
	}
	if b.state == 2 {
		if b.probing {
			return nil, ErrOpen
		}
		b.probing = true
	}
	epoch := b.epoch
	return func(o Outcome) { b.finish(epoch, o) }, nil
}

func (b *Breaker) to(state int) {
	b.state, b.probing, b.pos, b.n = state, false, 0, 0
	b.epoch++
	if state == 1 {
		b.openedAt = b.now()
	}
}

func (b *Breaker) finish(epoch int, o Outcome) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if epoch != b.epoch {
		return
	}
	if o == Ignored {
		b.probing = false
		return
	}
	if b.state == 2 {
		if o == Failure {
			b.to(1)
		} else {
			b.to(0)
		}
		return
	}
	b.ring[b.pos] = o == Failure
	b.pos = (b.pos + 1) % b.Window
	if b.n < b.Window {
		b.n++
	}
	if b.n < b.MinCalls {
		return
	}
	bad := 0
	for i := 0; i < b.n; i++ {
		if b.ring[i] {
			bad++
		}
	}
	if float64(bad)/float64(b.n) >= b.Threshold {
		b.to(1)
	}
}

func (b *Breaker) Open() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state == 1 && b.now().Sub(b.openedAt) < b.Cooldown
}
