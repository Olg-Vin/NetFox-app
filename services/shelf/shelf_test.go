package shelf_test

// Интеграционные тесты «Полок» на настоящем PostgreSQL: две отдельные
// схемы (как две базы), роли как в бою (TEST_PG_DSN — владелец/проектор,
// TEST_PG_APP_DSN — роль данных/чтения).

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"plenka/kit/pgkit"
	"plenka/kit/pgtest"
	"plenka/shelf/internal/command"
	"plenka/shelf/internal/commandpg"
	"plenka/shelf/internal/projection"
	"plenka/shelf/internal/query"
	"plenka/shelf/internal/querypg"
	"plenka/shelf/internal/shelf"
	"plenka/shelf/migrations"
)

var (
	anya  = uuid.MustParse("0a000000-0000-4000-8000-000000000001")
	boris = uuid.MustParse("0b000000-0000-4000-8000-000000000002")
)

type stand struct {
	cmd      pgkit.Pools
	qry      pgkit.Pools
	store    commandpg.Store
	commands command.Service
	queries  query.Service
	proj     projection.Projector
	retries  *atomic.Int64
	offset   int64
}

func setup(t *testing.T) *stand {
	t.Helper()
	cmd := pgtest.FreshPools(t, "shelf_cmd_test", migrations.Command, migrations.CommandDeny...)
	qry := pgtest.FreshPools(t, "shelf_query_test", migrations.Query, migrations.QueryDeny...)
	r := &atomic.Int64{}
	st := commandpg.Store{DB: cmd.App, Retries: r}
	return &stand{cmd: cmd, qry: qry, store: st, commands: command.Service{Writer: st},
		queries: query.Service{Reader: querypg.Store{DB: qry.App}}, proj: projection.Projector{DB: qry.Owner}, retries: r}
}

func (s *stand) shelf(t *testing.T, tenant, id uuid.UUID, max int) {
	t.Helper()
	if _, err := s.commands.CreateShelf(context.Background(), tenant, "key-shelf-"+id.String(), shelf.NewShelf{ID: id, Name: "Немое кино на выходные", MaxPlanned: max}); err != nil {
		t.Fatal(err)
	}
}

func (s *stand) add(tenant, sh, item uuid.UUID, key string) (command.Result, error) {
	return s.commands.AddItem(context.Background(), tenant, key, shelf.NewItem{ID: item, ShelfID: sh, TitleID: uuid.New(), TitleName: "Носферату", Priority: 2})
}

type outRow struct {
	key, typ string
	body     []byte
}

// outbox читает события так, как ретранслятор.
func (s *stand) outbox(t *testing.T) []outRow {
	t.Helper()
	var out []outRow
	err := pgx.BeginFunc(context.Background(), s.cmd.Owner, func(tx pgx.Tx) error {
		ctx := context.Background()
		if _, err := tx.Exec(ctx, `SELECT set_config('plenka.relay','on',true)`); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT msg_key, event_type, body FROM outbox ORDER BY seq`)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var r outRow
			if err := rows.Scan(&r.key, &r.typ, &r.body); err != nil {
				return err
			}
			out = append(out, r)
		}
		return rows.Err()
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// deliver — «брокер»: каждое событие outbox, которого ещё не было, в проектор.
func (s *stand) deliver(t *testing.T, rows []outRow) {
	t.Helper()
	for _, r := range rows {
		s.offset++
		if _, err := s.proj.Apply(context.Background(), []byte(r.key), r.body, projection.Position{Topic: "shelf.items.v1", Offset: s.offset}); err != nil {
			t.Fatal(err)
		}
	}
}

func count(t *testing.T, db *pgxpool.Pool, tenant uuid.UUID, q string, args ...any) int {
	t.Helper()
	var n int
	err := pgx.BeginFunc(context.Background(), db, func(tx pgx.Tx) error {
		if err := pgkit.AsUser(context.Background(), tx, tenant.String()); err != nil {
			return err
		}
		return tx.QueryRow(context.Background(), q, args...).Scan(&n)
	})
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// Идемпотентность команды: тот же ключ и тело — та же квитанция, одна строка,
// одно событие; тот же ключ с другим телом — конфликт.
func TestAddItemIdempotency(t *testing.T) {
	s := setup(t)
	sh, item := uuid.New(), uuid.New()
	s.shelf(t, anya, sh, 5)
	title := uuid.New()
	in := shelf.NewItem{ID: item, ShelfID: sh, TitleID: title, TitleName: "Метрополис", Priority: 1}
	ctx := context.Background()
	first, err := s.commands.AddItem(ctx, anya, "lab06-add-1", in)
	if err != nil || first.Outcome != command.Created || first.Receipt.Version != 1 {
		t.Fatalf("%+v %v", first, err)
	}
	again, err := s.commands.AddItem(ctx, anya, "lab06-add-1", in)
	t.Logf("первый ответ %s %+v; повтор %s %+v replay=%v", first.Outcome, first.Receipt, again.Outcome, again.Receipt, again.Replay)
	if err != nil || !again.Replay || again.Receipt != first.Receipt {
		t.Fatalf("replay %+v %v", again, err)
	}
	in.TitleName = "Метрополис (другое тело)"
	if _, err := s.commands.AddItem(ctx, anya, "lab06-add-1", in); !errors.Is(err, commandpg.ErrKeyReused) {
		t.Fatalf("same key, other body: %v", err)
	}
	if n := count(t, s.cmd.App, anya, `SELECT count(*) FROM items`); n != 1 {
		t.Fatalf("items=%d", n)
	}
	if n := len(s.outbox(t)); n != 1 {
		t.Fatalf("events=%d", n)
	}
}

// Инвариант лимита под конкуренцией: 10 одновременных добавлений на полку
// с лимитом 5. Принято не больше 5, остальные получают planned_limit или,
// если все 5 попыток транзакции съели конфликты сериализации, ErrBusy (503 с
// Retry-After) — это законный ответ, а не нарушение лимита. Других ошибок
// нет, и в базе запланировано ровно столько, сколько принято.
func TestPlannedLimitUnderConcurrency(t *testing.T) {
	s := setup(t)
	sh := uuid.New()
	s.shelf(t, anya, sh, 5)
	var ok, limited, busy, other atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, err := s.add(anya, sh, uuid.New(), fmt.Sprintf("lab06-race-%02d", i))
			switch {
			case err == nil:
				ok.Add(1)
			case errors.Is(err, shelf.ErrPlannedLimit):
				limited.Add(1)
			case errors.Is(err, command.ErrBusy):
				busy.Add(1)
			default:
				other.Add(1)
				t.Log(err)
			}
		}(i)
	}
	wg.Wait()
	t.Logf("принято %d, отказ planned_limit %d, занято (ErrBusy) %d, прочие %d, повторов транзакции %d",
		ok.Load(), limited.Load(), busy.Load(), other.Load(), s.retries.Load())
	if ok.Load() > 5 || other.Load() != 0 || ok.Load()+limited.Load()+busy.Load() != 10 {
		t.Fatal("limit violated or unexpected error")
	}
	if ok.Load() < 5 && busy.Load() == 0 {
		t.Fatal("fewer than 5 accepted without contention")
	}
	if n := count(t, s.cmd.App, anya, `SELECT count(*) FROM items WHERE status='planned'`); int64(n) != ok.Load() {
		t.Fatalf("planned=%d accepted=%d", n, ok.Load())
	}
}

// Переход planned → watched: ожидаемая версия, повтор ключа, устаревшая версия.
func TestMarkWatchedOptimistic(t *testing.T) {
	s := setup(t)
	sh, item := uuid.New(), uuid.New()
	s.shelf(t, anya, sh, 5)
	if _, err := s.add(anya, sh, item, "lab06-add-w"); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	w, err := s.commands.MarkWatched(ctx, anya, "lab06-watch-1", command.MarkWatched{ItemID: item, ExpectedVersion: 1})
	if err != nil || w.Outcome != command.Done || w.Receipt.Status != "watched" || w.Receipt.Version != 2 {
		t.Fatalf("%+v %v", w, err)
	}
	again, err := s.commands.MarkWatched(ctx, anya, "lab06-watch-1", command.MarkWatched{ItemID: item, ExpectedVersion: 1})
	if err != nil || again.Receipt != w.Receipt {
		t.Fatalf("replay %+v %v", again, err)
	}
	if _, err := s.commands.MarkWatched(ctx, anya, "lab06-watch-2", command.MarkWatched{ItemID: item, ExpectedVersion: 1}); !errors.Is(err, shelf.ErrStaleVersion) {
		t.Fatalf("stale: %v", err)
	}
	if _, err := s.commands.MarkWatched(ctx, boris, "lab06-watch-3", command.MarkWatched{ItemID: item, ExpectedVersion: 2}); !errors.Is(err, shelf.ErrNotFound) {
		t.Fatalf("foreign tenant: %v", err)
	}
	// Тот же ключ добавления, но другой фильм (add берёт новый title_id) —
	// конфликт ключа, а не новый пункт.
	if _, err := s.add(anya, sh, item, "lab06-add-w"); !errors.Is(err, commandpg.ErrKeyReused) {
		t.Fatalf("same key, other title: %v", err)
	}
	evs := s.outbox(t)
	if len(evs) != 2 || evs[1].typ != "shelf.item_watched" {
		t.Fatalf("events %+v", evs)
	}
}

// Сбой при записи события откатывает и пункт, и журнал команд.
func TestRollbackWhenOutboxFails(t *testing.T) {
	s := setup(t)
	sh := uuid.New()
	s.shelf(t, anya, sh, 5)
	ctx := context.Background()
	for _, q := range []string{
		`CREATE FUNCTION outbox_down() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'outbox is down'; END $$`,
		`CREATE TRIGGER outbox_down BEFORE INSERT ON outbox FOR EACH ROW EXECUTE FUNCTION outbox_down()`,
	} {
		if _, err := s.cmd.Owner.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.add(anya, sh, uuid.New(), "lab06-rollback"); err == nil || !strings.Contains(err.Error(), "outbox is down") {
		t.Fatalf("want failure, got %v", err)
	}
	items := count(t, s.cmd.App, anya, `SELECT count(*) FROM items`)
	reqs := count(t, s.cmd.App, anya, `SELECT count(*) FROM command_requests WHERE key='lab06-rollback'`)
	t.Logf("после сбоя outbox: пунктов %d, записей журнала %d", items, reqs)
	if items != 0 || reqs != 0 {
		t.Fatal("partial commit")
	}
}

// Чужая полка: зритель Б не может положить пункт на полку зрителя А —
// RLS скрывает полку, а составной внешний ключ не даёт сослаться на неё
// даже в обход проверки.
func TestForeignShelfIsInvisible(t *testing.T) {
	s := setup(t)
	sh := uuid.New()
	s.shelf(t, anya, sh, 5)
	if _, err := s.add(boris, sh, uuid.New(), "lab06-foreign"); !errors.Is(err, shelf.ErrNotFound) {
		t.Fatalf("foreign shelf: %v", err)
	}
	ctx := context.Background()
	err := pgx.BeginFunc(ctx, s.cmd.App, func(tx pgx.Tx) error {
		if err := pgkit.AsUser(ctx, tx, boris.String()); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `INSERT INTO items(id, tenant_id, shelf_id, title_id, title_name, status, version)
			VALUES ($1,$2,$3,$4,'x','planned',1)`, uuid.New(), boris, sh, uuid.New())
		return err
	})
	t.Logf("прямая вставка на чужую полку: %v", err)
	if pgkit.Constraint(err) != "items_shelf_fk" {
		t.Fatalf("want FK violation, got %v", err)
	}
}

// Проектор: повтор события, событие с изменённым телом, скачок версии.
func TestProjectorInboxAndVersionGap(t *testing.T) {
	s := setup(t)
	sh, item := uuid.New(), uuid.New()
	s.shelf(t, anya, sh, 5)
	if _, err := s.add(anya, sh, item, "lab06-p-add"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.commands.MarkWatched(context.Background(), anya, "lab06-p-watch", command.MarkWatched{ItemID: item, ExpectedVersion: 1}); err != nil {
		t.Fatal(err)
	}
	evs := s.outbox(t)
	ctx := context.Background()
	// версия 2 раньше версии 1 — поток стоит
	_, err := s.proj.Apply(ctx, []byte(evs[1].key), evs[1].body, projection.Position{Offset: 1})
	t.Logf("версия 2 раньше версии 1: %v", err)
	if !errors.Is(err, projection.ErrContract) || !strings.Contains(err.Error(), "version gap: have 0, received 2") {
		t.Fatal(err)
	}
	out1, err := s.proj.Apply(ctx, []byte(evs[0].key), evs[0].body, projection.Position{Offset: 2})
	out1b, err2 := s.proj.Apply(ctx, []byte(evs[0].key), evs[0].body, projection.Position{Offset: 3})
	out2, err3 := s.proj.Apply(ctx, []byte(evs[1].key), evs[1].body, projection.Position{Offset: 4})
	t.Logf("v1: %s, v1 ещё раз: %s, v2: %s", out1, out1b, out2)
	if err != nil || err2 != nil || err3 != nil || out1 != projection.Applied || out1b != projection.Duplicate || out2 != projection.Applied {
		t.Fatal(err, err2, err3)
	}
	// тот же event_id с другим телом
	var env map[string]any
	_ = json.Unmarshal(evs[1].body, &env)
	env["source"] = "tampered"
	changed, _ := json.Marshal(env)
	if _, err := s.proj.Apply(ctx, []byte(evs[1].key), changed, projection.Position{Offset: 5}); !errors.Is(err, projection.ErrContract) {
		t.Fatalf("changed payload: %v", err)
	}
	c, err := s.queries.Get(ctx, anya, item, 0)
	if err != nil || c.Status != "watched" || c.Version != 2 {
		t.Fatalf("%+v %v", c, err)
	}
}

// Модели чтения (РХД-06, вариант Б): три просмотренных пункта постранично
// по 2, сводка с has_open до и после просмотра последнего запланированного,
// чужой зритель. Ожидаемые числа заданы явно.
func TestQueryModels(t *testing.T) {
	s := setup(t)
	ctx := context.Background()
	sh := uuid.New()
	s.shelf(t, anya, sh, 5)
	ids := []uuid.UUID{
		uuid.MustParse("31000000-0000-4000-8000-000000000001"),
		uuid.MustParse("31000000-0000-4000-8000-000000000002"),
		uuid.MustParse("31000000-0000-4000-8000-000000000003"),
		uuid.MustParse("31000000-0000-4000-8000-000000000004"),
	}
	for i, id := range ids {
		if _, err := s.add(anya, sh, id, fmt.Sprintf("lab06-qm-add-%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	for i, id := range ids[:3] {
		if _, err := s.commands.MarkWatched(ctx, anya, fmt.Sprintf("lab06-qm-w-%d", i), command.MarkWatched{ItemID: id, ExpectedVersion: 1}); err != nil {
			t.Fatal(err)
		}
	}
	s.deliver(t, s.outbox(t))

	p1, err := s.queries.List(ctx, anya, sh, "watched", uuid.Nil, 2)
	if err != nil || len(p1.Items) != 2 || p1.NextAfter != ids[1].String() || p1.Projection != "v1" {
		t.Fatalf("page1 %+v %v", p1, err)
	}
	p2, err := s.queries.List(ctx, anya, sh, "watched", uuid.MustParse(p1.NextAfter), 2)
	if err != nil || len(p2.Items) != 1 || p2.Items[0].ItemID != ids[2] || p2.NextAfter != "" {
		t.Fatalf("page2 %+v %v", p2, err)
	}
	t.Logf("страница 1: %s %s, next_after=%s; страница 2: %s, next_after=%q",
		p1.Items[0].ItemID, p1.Items[1].ItemID, p1.NextAfter, p2.Items[0].ItemID, p2.NextAfter)

	sum, err := s.queries.Summary(ctx, anya, sh)
	if err != nil || sum != (query.Summary{Planned: 1, Watched: 3, HasOpen: true}) {
		t.Fatalf("summary before %+v %v", sum, err)
	}
	if _, err := s.commands.MarkWatched(ctx, anya, "lab06-qm-w-3", command.MarkWatched{ItemID: ids[3], ExpectedVersion: 1}); err != nil {
		t.Fatal(err)
	}
	s.deliver(t, s.outbox(t)[7:])
	after, err := s.queries.Summary(ctx, anya, sh)
	t.Logf("сводка до: %+v, после просмотра последнего: %+v", sum, after)
	if err != nil || after != (query.Summary{Planned: 0, Watched: 4, HasOpen: false}) {
		t.Fatalf("summary after %+v %v", after, err)
	}
	// чужой зритель: карточка 404, сводка нулевая, has_open=false, список пуст
	if _, err := s.queries.Get(ctx, boris, ids[0], 0); !errors.Is(err, query.ErrNotFound) {
		t.Fatalf("foreign card: %v", err)
	}
	foreign, err := s.queries.Summary(ctx, boris, sh)
	if err != nil || foreign != (query.Summary{Planned: 0, Watched: 0, HasOpen: false}) {
		t.Fatalf("foreign summary %+v %v", foreign, err)
	}
	fl, _ := s.queries.List(ctx, boris, sh, "", uuid.Nil, 10)
	if len(fl.Items) != 0 {
		t.Fatal("foreign list must be empty")
	}
	// неверные параметры
	if _, err := s.queries.List(ctx, anya, sh, "done", uuid.Nil, 2); !errors.Is(err, query.ErrInvalid) {
		t.Fatal(err)
	}
	if _, err := s.queries.List(ctx, anya, sh, "", uuid.Nil, 101); !errors.Is(err, query.ErrInvalid) {
		t.Fatal(err)
	}
}

// Права ролей базы чтения: роль чтения не меняет витрину даже с флагом
// проектора; без контекста зрителя RLS не отдаёт ни одной строки.
func TestReaderRoleCannotWrite(t *testing.T) {
	if !pgtest.Split() {
		t.Skip("нужен TEST_PG_APP_DSN")
	}
	s := setup(t)
	ctx := context.Background()
	sh, item := uuid.New(), uuid.New()
	s.shelf(t, anya, sh, 5)
	if _, err := s.add(anya, sh, item, "lab06-role"); err != nil {
		t.Fatal(err)
	}
	s.deliver(t, s.outbox(t))
	err := pgx.BeginFunc(ctx, s.qry.App, func(tx pgx.Tx) error {
		_, _ = tx.Exec(ctx, `SELECT set_config('plenka.projector','on',true)`)
		_, err := tx.Exec(ctx, `UPDATE item_projection SET status='watched'`)
		return err
	})
	t.Logf("роль чтения, UPDATE витрины: %v", err)
	if pgkit.Code(err) != "42501" {
		t.Fatalf("want 42501, got %v", err)
	}
	var n int
	if err := s.qry.App.QueryRow(ctx, `SELECT count(*) FROM item_projection`).Scan(&n); err != nil || n != 0 {
		t.Fatalf("without tenant context rows=%d err=%v", n, err)
	}
	// Флаг проектора у роли чтения ничего не открывает: политика записи
	// привязана к роли проектора (миграция query/002).
	var seen int
	err = pgx.BeginFunc(ctx, s.qry.App, func(tx pgx.Tx) error {
		if err := pgkit.AsUser(ctx, tx, boris.String()); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `SELECT set_config('plenka.projector','on',true)`); err != nil {
			return err
		}
		return tx.QueryRow(ctx, `SELECT count(*) FROM item_projection WHERE item_id = $1`, item).Scan(&seen)
	})
	t.Logf("роль чтения, контекст Бориса и plenka.projector=on: строк Ани %d", seen)
	if err != nil || seen != 0 {
		t.Fatalf("reader with projector flag sees foreign rows: %d %v", seen, err)
	}
}

// ПКП-7: квитанция команды даёт версию, карточка с min_version ждёт её.
// Пока событие не применено — NotReady {0, 1}, затем {1, 2}, затем карточка.
func TestReadYourOwnWrites(t *testing.T) {
	s := setup(t)
	ctx := context.Background()
	sh, item := uuid.New(), uuid.New()
	s.shelf(t, anya, sh, 5)
	add, err := s.add(anya, sh, item, "lab07-ryow-add")
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.queries.Get(ctx, anya, item, add.Receipt.Version)
	var nr *query.NotReady
	if !errors.As(err, &nr) || nr.Current != 0 || nr.Required != 1 {
		t.Fatalf("before projection: %v", err)
	}
	s.deliver(t, s.outbox(t))
	w, err := s.commands.MarkWatched(ctx, anya, "lab07-ryow-watch", command.MarkWatched{ItemID: item, ExpectedVersion: add.Receipt.Version})
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.queries.Get(ctx, anya, item, w.Receipt.Version)
	if !errors.As(err, &nr) || nr.Current != 1 || nr.Required != 2 {
		t.Fatalf("lagging: %v", err)
	}
	s.deliver(t, s.outbox(t)[1:])
	c, err := s.queries.Get(ctx, anya, item, w.Receipt.Version)
	t.Logf("квитанции: добавление v%d, просмотр v%d; карточка: %s v%d", add.Receipt.Version, w.Receipt.Version, c.Status, c.Version)
	if err != nil || c.Version != 2 || c.Status != "watched" {
		t.Fatal(c, err)
	}
}
