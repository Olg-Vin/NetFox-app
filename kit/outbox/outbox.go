// Package outbox — исходящие события с арендой (РХД-4/5, ПКП-6).
//
// Запись: событие кладётся в таблицу outbox той же транзакцией, что и
// изменение, и триггер шлёт NOTIFY — ретранслятор просыпается сразу, а не
// по таймеру. В режиме опроса (Poll > 0) NOTIFY не слушается: ретранслятор
// заглядывает в таблицу через фиксированный интервал (ПКП-6, вариант B —
// эталон для замеров задержки).
//
// Доставка: ретранслятор берёт пачку записей в аренду (lease_owner,
// lease_until) короткой транзакцией и публикует их уже ВНЕ транзакции. Если
// процесс упадёт посреди публикации, аренда истечёт и записи заберёт другой
// экземпляр. Транзакция не держит блокировки, пока мы ждём Kafka.
//
// Порядок (ПКП-6): в аренду не берётся версия агрегата, если более ранняя
// версия того же агрегата ещё не опубликована. Поэтому даже несколько
// экземпляров ретранслятора не отправят версию 2 раньше версии 1.
//
// Остановка: события, за которые брокер успел ответить, отмечаются
// отправленными, с остальных своих строк аренда снимается сразу. Иначе после
// каждой штатной остановки они ждали бы конца аренды — до 30 с. Что стало с
// записью без ответа, неизвестно: она уйдёт ещё раз с тем же event_id, и
// получатель отсечёт повтор по inbox.
//
// Сбой публикации: временная ошибка — запись возвращается в очередь с
// экспоненциальной паузой и случайным разбросом (next_attempt_at); фатальная
// (брокер никогда не примет такое сообщение) — запись уходит в карантин
// (quarantined_at) и ждёт инженера, см. docs/runbooks/outbox-quarantine.md.
package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"sort"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"plenka/contracts/events"
)

// Schema — DDL, который сервис включает в свою миграцию (для новых схем;
// у catalog и billing те же столбцы добавлены миграциями 004).
const Schema = `
CREATE TABLE outbox (
    seq               bigserial PRIMARY KEY,
    event_id          uuid NOT NULL UNIQUE,
    topic             text NOT NULL,
    msg_key           text NOT NULL,
    body              jsonb NOT NULL,
    aggregate_id      text NOT NULL,
    aggregate_version bigint NOT NULL,
    event_type        text NOT NULL,
    created_at        timestamptz NOT NULL DEFAULT clock_timestamp(),
    next_attempt_at   timestamptz NOT NULL DEFAULT clock_timestamp(),
    lease_owner       text,
    lease_until       timestamptz,
    attempts          int NOT NULL DEFAULT 0,
    last_error        text,
    quarantined_at    timestamptz,
    sent_at           timestamptz,
    UNIQUE (aggregate_id, aggregate_version, event_type)
);
CREATE INDEX outbox_queue ON outbox (seq) WHERE sent_at IS NULL AND quarantined_at IS NULL;
CREATE FUNCTION outbox_notify() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN PERFORM pg_notify('outbox', current_schema()); RETURN NULL; END $$;
CREATE TRIGGER outbox_notify AFTER INSERT ON outbox FOR EACH STATEMENT EXECUTE FUNCTION outbox_notify();
`

// Event — что записать в outbox.
type Event struct {
	Topic       string
	Source      string
	Type        string
	Aggregate   string // ключ сообщения Kafka и ключ порядка
	Revision    int64  // версия агрегата: порядок внутри Aggregate
	Correlation string
	Causation   string // id команды, если событие вызвано командой
	Traceparent string
	Data        any
}

// Put записывает событие в рамках транзакции tx и возвращает его id. Id
// создаётся здесь один раз и не меняется при повторных попытках отправки:
// иначе получатель принял бы повтор за новое событие.
func Put(ctx context.Context, tx pgx.Tx, e Event) (string, error) {
	raw, err := json.Marshal(e.Data)
	if err != nil {
		return "", err
	}
	env := events.Envelope{
		ID: uuid.NewString(), Type: e.Type, Version: 1, Aggregate: e.Aggregate, Revision: e.Revision,
		OccurredAt: time.Now().UTC(), Source: e.Source, Correlation: e.Correlation,
		Causation: e.Causation, Traceparent: e.Traceparent, Data: raw,
	}
	body, err := json.Marshal(env)
	if err != nil {
		return "", err
	}
	_, err = tx.Exec(ctx, `INSERT INTO outbox(event_id, topic, msg_key, body, aggregate_id, aggregate_version, event_type)
		VALUES ($1,$2,$3,$4,$5,$6,$7)`, env.ID, e.Topic, e.Aggregate, body, e.Aggregate, e.Revision, e.Type)
	return env.ID, err
}

// Add — краткая форма Put (старые вызовы catalog и billing).
func Add(ctx context.Context, tx pgx.Tx, topic, source, typ, aggregate string, revision int64, correlation string, data any) error {
	_, err := Put(ctx, tx, Event{Topic: topic, Source: source, Type: typ, Aggregate: aggregate,
		Revision: revision, Correlation: correlation, Data: data})
	return err
}

// Message — то, что ретранслятор отдаёт брокеру.
type Message struct {
	ID         string // event_id — для журнала
	Topic, Key string
	Value      []byte
	Headers    map[string]string
	// Partition и Offset заполняет Publisher, когда брокер подтвердил
	// запись (-1 — неизвестно). Нужны только для журнала публикаций.
	Partition int32
	Offset    int64
}

// Publisher публикует пачку и возвращает ошибку по каждому сообщению
// (nil — брокер подтвердил). Фатальную ошибку оборачивают в ErrFatal.
type Publisher interface {
	Publish(ctx context.Context, msgs []Message) []error
}

// ErrFatal — брокер не примет это сообщение никогда (слишком большое,
// неверный топик): повтор бесполезен и только держит очередь.
var ErrFatal = errors.New("fatal publish error")

type Relay struct {
	Pool     *pgxpool.Pool
	Pub      Publisher
	Log      *slog.Logger
	Owner    string        // идентификатор экземпляра
	Lease    time.Duration // срок аренды
	Batch    int
	Fallback time.Duration // опрос на случай пропущенного NOTIFY
	// Poll > 0 — режим чистого опроса: NOTIFY не слушается, пустая выборка
	// даёт паузу Poll. 0 — NOTIFY и страховочный опрос раз в Fallback.
	Poll time.Duration
	// MaxBackoff — потолок паузы перед повтором после временной ошибки.
	MaxBackoff time.Duration
	// AfterPublish — вызывается, когда брокер подтвердил пачку, но отметка
	// sent_at ещё не записана. Только для эксперимента «падение после
	// публикации» (ПКП-6, эксперимент B); в сервисе nil.
	AfterPublish func([]Message)
	// StatsEvery — как часто писать в журнал метрики очереди (0 — не писать).
	StatsEvery time.Duration
	// LogPublished — писать в журнал каждую подтверждённую брокером запись
	// (event_id, топик, партиция, смещение, номер попытки). Включено в
	// отдельном outbox-relay: по журналу видно, кто и когда опубликовал
	// событие, в том числе повторно после падения другого экземпляра.
	LogPublished bool
	// Where — дополнительное условие выборки кандидатов (строка o таблицы
	// outbox), например барьер зрителя на шарде (РХД-07):
	// "AND EXISTS (SELECT 1 FROM tenant_fences f WHERE f.tenant_id = o.tenant_id AND f.writable)".
	Where string

	claims atomic.Int64 // сколько раз выполнен запрос захвата (для замера нагрузки простоя)
}

// Claims — сколько запросов захвата выполнил ретранслятор с момента запуска.
func (r *Relay) Claims() int64 { return r.claims.Load() }

func (r *Relay) defaults() {
	if r.Owner == "" {
		h, _ := os.Hostname()
		r.Owner = fmt.Sprintf("%s-%s", h, uuid.NewString()[:8])
	}
	if r.Lease == 0 {
		r.Lease = 30 * time.Second
	}
	if r.Batch == 0 {
		r.Batch = 50
	}
	if r.Fallback == 0 {
		r.Fallback = 5 * time.Second
	}
	if r.MaxBackoff == 0 {
		r.MaxBackoff = 30 * time.Second
	}
}

// settleTime — сколько после остановки есть на то, чтобы записать итог
// последней пачки и снять аренду.
const settleTime = 2 * time.Second

// settle — контекст для записи итога публикации: отмена ctx его не прерывает
// сразу, а даёт ещё settleTime.
func settle(ctx context.Context) (context.Context, context.CancelFunc) {
	sctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	unhook := context.AfterFunc(ctx, func() { time.AfterFunc(settleTime, cancel) })
	return sctx, func() { unhook(); cancel() }
}

// release снимает аренду со своих неотправленных строк. Строки, которые успел
// забрать другой экземпляр, не трогает: у них другой lease_owner.
func (r *Relay) release(ctx context.Context) (int, error) {
	var n int64
	err := r.tx(ctx, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE outbox SET lease_owner = NULL, lease_until = NULL
		WHERE lease_owner = $1 AND sent_at IS NULL AND quarantined_at IS NULL`, r.Owner)
		n = tag.RowsAffected()
		return err
	})
	return int(n), err
}

// Run доставляет события, пока не отменён ctx, и перед выходом снимает аренду
// с того, что не успел отправить.
func (r *Relay) Run(ctx context.Context) {
	r.defaults()
	defer func() {
		sctx, cancel := settle(ctx)
		defer cancel()
		if n, err := r.release(sctx); err != nil {
			r.Log.Warn("outbox lease not released", "owner", r.Owner, "err", err)
		} else if n > 0 {
			r.Log.Info("outbox lease released", "owner", r.Owner, "events", n)
		}
	}()
	wake := make(chan struct{}, 1)
	wait := r.Fallback
	if r.Poll > 0 {
		wait = r.Poll
	} else {
		go r.listen(ctx, wake)
	}
	if r.StatsEvery > 0 {
		go r.logStats(ctx)
	}
	t := time.NewTimer(wait)
	defer t.Stop()
	for {
		// Пока есть что брать — берём сразу: после публикации версии 1
		// агрегата становится доступна его версия 2.
		for ctx.Err() == nil {
			n, err := r.Once(ctx)
			if err != nil {
				if ctx.Err() == nil {
					r.Log.Warn("outbox relay", "err", err)
				}
				break
			}
			if n == 0 {
				break
			}
		}
		t.Reset(wait)
		select {
		case <-ctx.Done():
			return
		case <-wake:
		case <-t.C:
		}
	}
}

func (r *Relay) listen(ctx context.Context, wake chan<- struct{}) {
	for ctx.Err() == nil {
		conn, err := r.Pool.Acquire(ctx)
		if err != nil {
			time.Sleep(time.Second)
			continue
		}
		if _, err := conn.Exec(ctx, `LISTEN outbox`); err == nil {
			for {
				if _, err := conn.Conn().WaitForNotification(ctx); err != nil {
					break
				}
				select {
				case wake <- struct{}{}:
				default:
				}
			}
		}
		conn.Release()
	}
}

type claimed struct {
	seq      int64
	attempts int
	msg      Message
}

// Claim берёт в аренду до Batch готовых записей. Готова — не отправлена,
// не в карантине, срок следующей попытки наступил, аренда свободна или
// истекла, и у агрегата нет более ранней неотправленной версии (в том числе
// в карантине: дыру в истории агрегата получатель заметить не сможет).
func (r *Relay) claim(ctx context.Context) ([]claimed, error) {
	var out []claimed
	r.claims.Add(1)
	err := r.tx(ctx, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
		WITH candidates AS (
			SELECT o.seq FROM outbox o
			WHERE o.sent_at IS NULL AND o.quarantined_at IS NULL
			  AND o.next_attempt_at <= clock_timestamp()
			  AND (o.lease_until IS NULL OR o.lease_until < clock_timestamp())
			  AND NOT EXISTS (
			      SELECT 1 FROM outbox earlier
			      WHERE earlier.aggregate_id = o.aggregate_id
			        AND earlier.sent_at IS NULL
			        AND earlier.aggregate_version < o.aggregate_version)
			`+r.Where+`
			ORDER BY o.seq
			LIMIT $3
			FOR UPDATE SKIP LOCKED)
		UPDATE outbox o SET lease_owner = $1,
			lease_until = clock_timestamp() + $2::bigint * interval '1 microsecond',
			attempts = o.attempts + 1
		FROM candidates c WHERE o.seq = c.seq
		RETURNING o.seq, o.event_id, o.topic, o.msg_key, o.body, o.event_type, o.attempts`,
			r.Owner, r.Lease.Microseconds(), r.Batch)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var c claimed
			var typ string
			if err := rows.Scan(&c.seq, &c.msg.ID, &c.msg.Topic, &c.msg.Key, &c.msg.Value, &typ, &c.attempts); err != nil {
				return err
			}
			c.msg.Headers = map[string]string{"content-type": "application/json", "message-type": typ, "event-id": c.msg.ID}
			out = append(out, c)
		}
		return rows.Err()
	})
	// RETURNING не гарантирует порядок — восстанавливаем порядок seq.
	sort.Slice(out, func(i, j int) bool { return out[i].seq < out[j].seq })
	return out, err
}

// Once: взять пачку в аренду → опубликовать → отметить. Возвращает, сколько
// записей было взято (опубликованных или нет).
//
// Каждая операция с таблицей — отдельная короткая транзакция, в которой
// ретранслятор объявляет себя (plenka.relay = on): в billing таблица outbox
// закрыта RLS, и без этого он не увидит ни одной записи.
func (r *Relay) Once(ctx context.Context) (int, error) {
	r.defaults()
	batch, err := r.claim(ctx)
	if err != nil || len(batch) == 0 {
		return 0, err
	}
	msgs := make([]Message, len(batch))
	for i, c := range batch {
		msgs[i] = c.msg
		msgs[i].Partition, msgs[i].Offset = -1, -1
	}
	pctx, cancel := context.WithTimeout(ctx, r.Lease/2)
	errs := r.Pub.Publish(pctx, msgs)
	cancel()
	if len(errs) != len(msgs) {
		return 0, fmt.Errorf("publisher returned %d results for %d messages", len(errs), len(msgs))
	}
	if r.AfterPublish != nil {
		r.AfterPublish(msgs)
	}
	// Итог публикации пишем, даже если нас уже остановили.
	sctx, done := settle(ctx)
	defer done()
	var ok []int64
	var firstErr error
	for i, c := range batch {
		switch e := errs[i]; {
		case e == nil:
			ok = append(ok, c.seq)
			if r.LogPublished {
				r.Log.Info("outbox published", "event_id", c.msg.ID, "topic", c.msg.Topic, "partition", msgs[i].Partition,
					"offset", msgs[i].Offset, "attempt", c.attempts, "owner", r.Owner)
			}
		case errors.Is(e, ErrFatal):
			r.Log.Error("outbox message quarantined", "event_id", c.msg.ID, "topic", c.msg.Topic, "err", e)
			if qerr := r.quarantine(sctx, c.seq, e); qerr != nil {
				r.Log.Error("outbox quarantine failed", "event_id", c.msg.ID, "publish_err", e, "db_err", qerr)
			}
			firstErr = cmp(firstErr, e)
		case ctx.Err() != nil:
			// Остановка оборвала ожидание ответа. Это не сбой брокера: пауза
			// перед повтором не нужна, аренду снимет Run.
			firstErr = cmp(firstErr, e)
		default:
			delay := r.backoff(c.attempts)
			if ferr := r.markFailed(sctx, c.seq, e, delay); ferr != nil {
				// Обе ошибки в журнал: запись вернётся сама, когда истечёт аренда.
				r.Log.Error("outbox mark failed", "event_id", c.msg.ID, "publish_err", e, "db_err", ferr)
			}
			firstErr = cmp(firstErr, e)
		}
	}
	if len(ok) > 0 {
		marked, err := r.markPublished(sctx, ok)
		if err != nil {
			return len(batch), err
		}
		if marked != len(ok) {
			// Аренда истекла и записи забрал другой экземпляр: они будут
			// опубликованы ещё раз — получатели идемпотентны (inbox).
			r.Log.Warn("outbox lease lost", "owner", r.Owner, "published", len(ok), "marked", marked)
		}
	}
	return len(batch), firstErr
}

func cmp(a, b error) error {
	if a != nil {
		return a
	}
	return b
}

// backoff — экспоненциальная пауза со случайным разбросом: 1, 2, 4… с,
// не больше MaxBackoff; разброс 50–100% — чтобы после сбоя брокера
// экземпляры не повторяли все одновременно.
func (r *Relay) backoff(attempts int) time.Duration {
	d := time.Second << min(max(attempts-1, 0), 5)
	d = min(d, r.MaxBackoff)
	return d/2 + time.Duration(rand.Int64N(int64(d/2)+1))
}

func (r *Relay) markPublished(ctx context.Context, seqs []int64) (int, error) {
	var n int64
	err := r.tx(ctx, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE outbox SET sent_at = clock_timestamp(), lease_owner = NULL, lease_until = NULL, last_error = NULL
		WHERE seq = ANY($1) AND lease_owner = $2 AND sent_at IS NULL`, seqs, r.Owner)
		n = tag.RowsAffected()
		return err
	})
	return int(n), err
}

func (r *Relay) markFailed(ctx context.Context, seq int64, cause error, delay time.Duration) error {
	return r.tx(ctx, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `UPDATE outbox SET next_attempt_at = clock_timestamp() + $3::bigint * interval '1 microsecond',
			last_error = left($4, 1000), lease_owner = NULL, lease_until = NULL
		WHERE seq = $1 AND lease_owner = $2 AND sent_at IS NULL`, seq, r.Owner, delay.Microseconds(), cause.Error())
		return err
	})
}

func (r *Relay) quarantine(ctx context.Context, seq int64, cause error) error {
	return r.tx(ctx, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `UPDATE outbox SET quarantined_at = clock_timestamp(), last_error = left($3, 1000),
			lease_owner = NULL, lease_until = NULL
		WHERE seq = $1 AND lease_owner = $2 AND sent_at IS NULL`, seq, r.Owner, cause.Error())
		return err
	})
}

func (r *Relay) tx(ctx context.Context, fn func(pgx.Tx) error) error {
	tctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return pgx.BeginFunc(tctx, r.Pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(tctx, `SELECT set_config('plenka.relay', 'on', true)`); err != nil {
			return err
		}
		return fn(tx)
	})
}

// Stats — метрики здоровья очереди.
type Stats struct {
	Pending     int           // ждут отправки (без карантина)
	OldestAge   time.Duration // возраст самой старой неотправленной записи
	MaxAttempts int           // больше всего попыток у неотправленной записи
	Quarantined int           // в карантине
}

// Stats читает метрики. Возраст старейшей записи — главный сигнал тревоги:
// если он растёт, значит что-то держит очередь (брокер, карантин версии,
// за которой стоят следующие версии того же агрегата).
func (r *Relay) Stats(ctx context.Context) (Stats, error) {
	var s Stats
	var age float64
	err := r.tx(ctx, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, `SELECT
			count(*) FILTER (WHERE quarantined_at IS NULL),
			coalesce(extract(epoch FROM clock_timestamp() - min(created_at)), 0),
			coalesce(max(attempts), 0),
			count(*) FILTER (WHERE quarantined_at IS NOT NULL)
		FROM outbox WHERE sent_at IS NULL`).Scan(&s.Pending, &age, &s.MaxAttempts, &s.Quarantined)
	})
	s.OldestAge = time.Duration(age * float64(time.Second))
	return s, err
}

func (r *Relay) logStats(ctx context.Context) {
	t := time.NewTicker(r.StatsEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		s, err := r.Stats(ctx)
		if err != nil {
			continue
		}
		lvl := slog.LevelInfo
		if s.OldestAge > time.Minute || s.Quarantined > 0 {
			lvl = slog.LevelError // сигнал для тревоги
		}
		r.Log.Log(ctx, lvl, "outbox stats", "pending", s.Pending, "oldest_age_ms", s.OldestAge.Milliseconds(),
			"max_attempts", s.MaxAttempts, "quarantined", s.Quarantined)
	}
}

// InboxSchema — таблица обработанных событий потребителя (РХД-5).
const InboxSchema = `
CREATE TABLE inbox (
    event_id     uuid PRIMARY KEY,
    event_type   text NOT NULL,
    handled_at   timestamptz NOT NULL DEFAULT now()
);`

// Seen отмечает событие обработанным; false — уже было.
func Seen(ctx context.Context, tx pgx.Tx, env events.Envelope) (bool, error) {
	tag, err := tx.Exec(ctx, `INSERT INTO inbox(event_id, event_type) VALUES ($1,$2) ON CONFLICT DO NOTHING`, env.ID, env.Type)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 0, nil
}
