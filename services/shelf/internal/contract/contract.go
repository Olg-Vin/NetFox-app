// Package contract — интеграционный контракт событий полок
// (shelf.items.v1). Это не дамп доменной модели: только то, что нужно
// читающей стороне. Общий для записи и чтения — только этот пакет.
package contract

import "time"

const Topic = "shelf.items.v1"

const (
	ItemAdded   = "shelf.item_added"   // версия пункта 1
	ItemWatched = "shelf.item_watched" // версия пункта 2
)

// ItemSnapshot — состояние пункта после события. Ключ сообщения Kafka —
// item_id: события одного пункта идут в одну партицию по порядку.
type ItemSnapshot struct {
	ItemID    string    `json:"item_id"`
	ShelfID   string    `json:"shelf_id"`
	TenantID  string    `json:"tenant_id"` // зритель-владелец полки
	TitleID   string    `json:"title_id"`
	TitleName string    `json:"title_name"`
	Priority  int       `json:"priority,omitempty"`
	Status    string    `json:"status"`
	ChangedAt time.Time `json:"changed_at"`
}
