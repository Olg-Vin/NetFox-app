package sharding

import (
	"sync/atomic"

	"plenka/shelf/internal/command"
)

var (
	// ErrShardClosed — шард ещё не прошёл проверки: команды к нему закрыты.
	ErrShardClosed error = routeErr{"shard is not attached", command.ErrShardUnavailable}
	// ErrShardBusy — все места шарда заняты (обычно он завис).
	ErrShardBusy error = routeErr{"shard has no free slots", command.ErrShardBusy}
)

const (
	// PerShard — сколько команд одновременно держит один шард. Соединений в
	// его пуле 8, ещё столько же команд могут ждать соединения.
	PerShard = 16
	// Reserve — места сервиса сверх суммы по шардам: на разбор тела и на
	// быстрые отказы. Поэтому полный зависший шард не занимает чужих мест.
	Reserve = 16
)

// InFlight — общий предел сервиса команд для n шардов.
func InFlight(n int) int { return n*PerShard + Reserve }

type gate struct {
	open  atomic.Bool
	slots chan struct{}
}

// Gates — вход на шарды: у каждого свои места и свой признак «подключён».
// Общий предел один на всех: зависший шард занял бы его целиком, и зрители
// живого получили бы отказ.
type Gates struct{ m map[string]*gate }

func NewGates(ids []string, perShard int) *Gates {
	g := &Gates{m: make(map[string]*gate, len(ids))}
	for _, id := range ids {
		g.m[id] = &gate{slots: make(chan struct{}, perShard)}
	}
	return g
}

// Open — шард прошёл проверки, команды к нему разрешены.
func (g *Gates) Open(id string) { g.m[id].open.Store(true) }

func (g *Gates) IsOpen(id string) bool {
	x, ok := g.m[id]
	return ok && x.open.Load()
}

// Enter занимает место на шарде и не ждёт: мест нет — сразу ErrShardBusy.
func (g *Gates) Enter(id string) (leave func(), err error) {
	x, ok := g.m[id]
	if !ok || !x.open.Load() {
		return nil, ErrShardClosed
	}
	select {
	case x.slots <- struct{}{}:
		return func() { <-x.slots }, nil
	default:
		return nil, ErrShardBusy
	}
}
