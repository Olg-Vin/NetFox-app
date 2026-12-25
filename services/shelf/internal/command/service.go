// Package command — прикладной слой записи. Не знает ни SQL, ни HTTP, ни
// Kafka: хранилище приходит через интерфейс Writer, объявленный здесь.
package command

import (
	"context"
	"errors"

	"github.com/google/uuid"

	"plenka/shelf/internal/shelf"
)

// ErrKeyReused — тот же Idempotency-Key с другой операцией или параметрами.
// ErrBusy — все попытки транзакции съели конфликты сериализации.
// Объявлены здесь, в прикладном слое: их возвращает хранилище, а адаптер
// HTTP сопоставляет с кодами ответа, не импортируя хранилище.
var (
	ErrKeyReused = errors.New("idempotency key reused with different request")
	ErrBusy      = errors.New("too much contention")
)

// Ошибки маршрута записи (РХД-07) в терминах прикладного слоя. Пакет
// sharding возвращает свои ошибки, которые сравниваются с этими через
// errors.Is, поэтому адаптер HTTP не импортирует sharding.
var (
	ErrTenantNotPlaced = errors.New("tenant is not placed")          // зрителя нет в каталоге
	ErrTenantMoving    = errors.New("tenant is moving, retry later") // барьер закрыт или снимок устарел
)

// Ошибки одного шарда: команды зрителей других шардов при этом проходят.
var (
	ErrShardUnavailable = errors.New("shard is unavailable") // шард не подключён
	ErrShardBusy        = errors.New("shard is busy")        // все его места заняты
)

// Receipt — квитанция команды: результат именно этой команды, а не текущее
// состояние пункта. Повтор с тем же ключом вернёт ту же квитанцию.
type Receipt struct {
	ID      string `json:"id"`
	Status  string `json:"status,omitempty"`
	Version int64  `json:"version"`
}

// Outcome — прикладной итог команды. Код HTTP по нему выбирает адаптер
// commandhttp (ПКП-7): прикладной слой про HTTP не знает.
type Outcome string

const (
	Created Outcome = "created" // создан новый объект (полка, пункт)
	Done    Outcome = "done"    // переход состояния выполнен
)

// Result — итог команды и квитанция; оба сохраняются в журнале команд и
// возвращаются при повторе того же ключа.
type Result struct {
	Outcome Outcome
	Receipt Receipt
	Replay  bool // ответ взят из журнала (повтор ключа)
}

type MarkWatched struct {
	ItemID          uuid.UUID
	ExpectedVersion int64
}

// Writer — что прикладному слою нужно от хранилища: атомарно выполнить
// конкретную бизнес-операцию вместе с журналом команд и outbox.
type Writer interface {
	CreateShelf(ctx context.Context, tenant uuid.UUID, key string, c shelf.NewShelf) (Result, error)
	AddItem(ctx context.Context, tenant uuid.UUID, key string, c shelf.NewItem) (Result, error)
	MarkWatched(ctx context.Context, tenant uuid.UUID, key string, c MarkWatched) (Result, error)
}

type Service struct{ Writer Writer }

func validKey(k string) bool { return len(k) >= 8 && len(k) <= 100 }

func (s Service) CreateShelf(ctx context.Context, tenant uuid.UUID, key string, c shelf.NewShelf) (Result, error) {
	if tenant == uuid.Nil || !validKey(key) {
		return Result{}, shelf.ErrInvalid
	}
	if err := c.Validate(); err != nil {
		return Result{}, err
	}
	return s.Writer.CreateShelf(ctx, tenant, key, c)
}

func (s Service) AddItem(ctx context.Context, tenant uuid.UUID, key string, c shelf.NewItem) (Result, error) {
	if tenant == uuid.Nil || !validKey(key) {
		return Result{}, shelf.ErrInvalid
	}
	if err := c.Validate(); err != nil {
		return Result{}, err
	}
	return s.Writer.AddItem(ctx, tenant, key, c)
}

// MarkWatched — переход planned → watched проверяется в транзакции
// хранилища по свежему состоянию: проверка здесь, до транзакции, ничего бы
// не гарантировала — между ней и записью пункт мог измениться.
func (s Service) MarkWatched(ctx context.Context, tenant uuid.UUID, key string, c MarkWatched) (Result, error) {
	if tenant == uuid.Nil || !validKey(key) || c.ItemID == uuid.Nil || c.ExpectedVersion < 1 {
		return Result{}, shelf.ErrInvalid
	}
	return s.Writer.MarkWatched(ctx, tenant, key, c)
}
