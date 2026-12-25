package outbox

// Разбор карантина (ПКП-6, docs/runbooks/outbox-quarantine.md).
//
// Решение дежурного (replay, fix или skip) выполняется одним SQL-запросом:
// изменение строки outbox и запись в журнал outbox_repairs идут вместе или
// не идут вовсе. Журнал — отдельная таблица: ретранслятор его не трогает,
// поэтому markPublished, который обнуляет last_error в outbox, не сотрёт
// ни причину карантина, ни номер тикета, ни старое тело события.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// RepairSchema — журнал решений по карантину. Тело хранится целиком (jsonb),
// без обрезки.
const RepairSchema = `
CREATE TABLE outbox_repairs (
    id          bigserial PRIMARY KEY,
    event_id    uuid NOT NULL,
    action      text NOT NULL CHECK (action IN ('replay', 'fix', 'skip')),
    ticket      text NOT NULL CHECK (ticket <> ''),
    reason      text,
    old_body    jsonb NOT NULL,
    new_body    jsonb,
    decided_at  timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK ((action = 'fix') = (new_body IS NOT NULL))
);
CREATE INDEX outbox_repairs_event ON outbox_repairs (event_id);
`

// ResolveSQL — решение по записи в карантине одним запросом.
// $1 event_id, $2 действие, $3 тикет, $4 исправленное тело (только fix).
//   - replay: запись возвращается в очередь как есть;
//   - fix: тело заменяется исправленным, event_id и версия агрегата те же
//     (брокер сообщение не принял, получатели его не видели); у нового тела
//     должен быть тот же id конверта;
//   - skip: запись сознательно не отправляется, sent_at ставится сразу.
//
// В журнал уходят причина карантина (last_error), старое тело и новое.
const ResolveSQL = `
WITH q AS (
    SELECT seq, event_id, body, last_error FROM outbox
    WHERE event_id = $1 AND quarantined_at IS NOT NULL AND sent_at IS NULL
      AND ($2 <> 'fix' OR $4::jsonb ->> 'id' = event_id::text)
    FOR UPDATE),
journal AS (
    INSERT INTO outbox_repairs (event_id, action, ticket, reason, old_body, new_body)
    SELECT event_id, $2, $3, last_error, body, $4::jsonb FROM q)
UPDATE outbox o SET
    body            = coalesce($4::jsonb, o.body),
    quarantined_at  = CASE WHEN $2 = 'skip' THEN o.quarantined_at END,
    sent_at         = CASE WHEN $2 = 'skip' THEN clock_timestamp() END,
    next_attempt_at = clock_timestamp(),
    attempts        = CASE WHEN $2 = 'skip' THEN o.attempts ELSE 0 END,
    last_error      = CASE WHEN $2 = 'skip' THEN 'skip: ' || $3 END,
    lease_owner     = NULL,
    lease_until     = NULL
FROM q WHERE o.seq = q.seq`

// Decision — решение дежурного по одной записи в карантине.
type Decision struct {
	EventID string
	Action  string // replay, fix, skip
	Ticket  string // номер обращения или инцидента
	Body    []byte // исправленный конверт события, только для fix
}

// ErrNotQuarantined — записи с таким event_id нет в карантине (уже
// отправлена, не в карантине или id в исправленном теле другой).
var ErrNotQuarantined = errors.New("outbox: event is not in quarantine (or fixed body has another id)")

// Resolve выполняет решение по карантину. Работает под ролью владельца
// схемы, как ретранслятор (RLS outbox в billing пускает только его).
func (r *Relay) Resolve(ctx context.Context, d Decision) error {
	switch d.Action {
	case "replay", "skip":
		if d.Body != nil {
			return fmt.Errorf("outbox: %s does not take a body", d.Action)
		}
	case "fix":
		var env struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal(d.Body, &env); err != nil {
			return fmt.Errorf("outbox: fixed body is not an event envelope: %w", err)
		}
	default:
		return fmt.Errorf("outbox: unknown action %q", d.Action)
	}
	if d.Ticket == "" {
		return errors.New("outbox: ticket is required")
	}
	var body any // nil -> NULL
	if d.Body != nil {
		body = string(d.Body)
	}
	return r.tx(ctx, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, ResolveSQL, d.EventID, d.Action, d.Ticket, body)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return ErrNotQuarantined
		}
		return nil
	})
}
