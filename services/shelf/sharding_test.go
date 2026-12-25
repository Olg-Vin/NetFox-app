package shelf_test

// РХД-07: интеграционные тесты на двух настоящих шардах PostgreSQL.
//   TEST_SHARD_A_DSN, TEST_SHARD_B_DSN         — владелец схемы на шарде (база shardtest)
//   TEST_SHARD_A_APP_DSN, TEST_SHARD_B_APP_DSN — роль данных
//   TEST_PG_DSN                                — каталог топологии (отдельная схема)

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"os"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"plenka/kit/outbox"
	"plenka/kit/pgkit"
	"plenka/kit/pgtest"
	"plenka/shelf/internal/command"
	"plenka/shelf/internal/commandpg"
	"plenka/shelf/internal/sharding"
	"plenka/shelf/internal/shelf"
	"plenka/shelf/migrations"
)

var vera = uuid.MustParse("0c000000-0000-4000-8000-000000000003") // бакет 13 → shard-a

type shardStand struct {
	owner, app map[string]*pgxpool.Pool
	router     *sharding.Router
	catalog    *pgxpool.Pool
	store      commandpg.Store
	commands   command.Service
}

func withSchema(dsn, schema string) string {
	u, _ := url.Parse(dsn)
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	return u.String()
}

func shardSetup(t *testing.T) *shardStand {
	t.Helper()
	env := map[string][2]string{
		"shard-a": {os.Getenv("TEST_SHARD_A_DSN"), os.Getenv("TEST_SHARD_A_APP_DSN")},
		"shard-b": {os.Getenv("TEST_SHARD_B_DSN"), os.Getenv("TEST_SHARD_B_APP_DSN")},
	}
	for _, v := range env {
		if v[0] == "" || v[1] == "" {
			t.Skip("TEST_SHARD_*_DSN не заданы")
		}
	}
	ctx := context.Background()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	st := &shardStand{owner: map[string]*pgxpool.Pool{}, app: map[string]*pgxpool.Pool{}}
	const schema = "shard_it"
	for id, dsn := range env {
		admin, err := pgkit.Open(ctx, log, dsn[0], 2)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := admin.Exec(ctx, `DROP SCHEMA IF EXISTS `+schema+` CASCADE; CREATE SCHEMA `+schema); err != nil {
			t.Fatal(err)
		}
		admin.Close()
		pools, err := pgkit.OpenPools(ctx, log, withSchema(dsn[0], schema), withSchema(dsn[1], schema), 8, migrations.Command, migrations.CommandDeny...)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(pools.Close)
		if err := pgkit.Migrate(ctx, pools.Owner, migrations.Shard); err != nil {
			t.Fatal(err)
		}
		var role string
		_ = pools.App.QueryRow(ctx, `SELECT current_user`).Scan(&role)
		if err := pgkit.GrantApp(ctx, pools.Owner, role, migrations.ShardDeny...); err != nil {
			t.Fatal(err)
		}
		if _, err := pools.Owner.Exec(ctx, `INSERT INTO local_shard_identity(shard_id) VALUES ($1)`, id); err != nil {
			t.Fatal(err)
		}
		st.owner[id], st.app[id] = pools.Owner, pools.App
	}
	// барьеры: Галя и Вера — на shard-a, Денис — на shard-b, эпоха 1
	for _, f := range []struct {
		shard  string
		tenant uuid.UUID
	}{{"shard-a", anya}, {"shard-a", vera}, {"shard-b", boris}} {
		if _, err := st.owner[f.shard].Exec(ctx, `INSERT INTO tenant_fences(tenant_id, epoch, writable) VALUES ($1, 1, true)`, f.tenant); err != nil {
			t.Fatal(err)
		}
	}
	cat := pgtest.FreshPools(t, "routing_it", migrations.Routing)
	st.catalog = cat.Owner
	for _, tn := range []uuid.UUID{anya, boris, vera} {
		if _, err := cat.Owner.Exec(ctx, `INSERT INTO tenant_placements(tenant_id, bucket_id) VALUES ($1, $2)`, tn, sharding.BucketFor(tn)); err != nil {
			t.Fatal(err)
		}
	}
	st.router = sharding.NewRouter(sharding.Catalog{DB: cat.Owner}, st.app)
	if err := st.router.Reload(ctx); err != nil {
		t.Fatal(err)
	}
	st.store = commandpg.Store{Router: st.router}
	st.commands = command.Service{Writer: st.store}
	return st
}

// Шаг 10: маршрутизатор ведёт зрителя на его шард, и база это подтверждает.
func TestShardPhysicalPlacement(t *testing.T) {
	st := shardSetup(t)
	ctx := context.Background()
	for _, c := range []struct {
		name   string
		tenant uuid.UUID
		want   string
	}{{"Галя", anya, "shard-a"}, {"Денис", boris, "shard-b"}, {"Вера", vera, "shard-a"}} {
		r, err := st.router.RouteTenant(c.tenant)
		if err != nil {
			t.Fatal(err)
		}
		var observed string
		err = sharding.WithRouteTx(ctx, r, pgx.TxOptions{}, func(tx pgx.Tx) error {
			return tx.QueryRow(ctx, `SELECT shard_id FROM local_shard_identity WHERE singleton`).Scan(&observed)
		})
		t.Logf("%-5s bucket=%-3d route=%s observed=%s", c.name, r.Bucket, r.ShardID, observed)
		if err != nil || r.ShardID != c.want || observed != c.want {
			t.Fatal(err)
		}
	}
}

// Вариант А, п. 4: зритель Галя + полка Дениса. Запрос уходит на шард Гали,
// где полки Дениса нет: команда — not found, прямая вставка — отказ
// составного внешнего ключа. Данные Дениса на его шарде не тронуты.
func TestShardForeignShelfRejected(t *testing.T) {
	st := shardSetup(t)
	ctx := context.Background()
	anyaShelf, borisShelf := uuid.New(), uuid.New()
	for _, c := range []struct {
		tenant, shelfID uuid.UUID
	}{{anya, anyaShelf}, {boris, borisShelf}} {
		if _, err := st.commands.CreateShelf(ctx, c.tenant, "key-shelf-"+c.shelfID.String(), shelf.NewShelf{ID: c.shelfID, Name: "Полка"}); err != nil {
			t.Fatal(err)
		}
	}
	_, err := st.commands.AddItem(ctx, anya, "lab07-foreign-add", shelf.NewItem{ID: uuid.New(), ShelfID: borisShelf, TitleID: uuid.New(), TitleName: "Чужая полка"})
	t.Logf("Галя кладёт фильм на полку Дениса: %v", err)
	if !errors.Is(err, shelf.ErrNotFound) {
		t.Fatal(err)
	}
	r, _ := st.router.RouteTenant(anya)
	err = sharding.WithRouteTx(ctx, r, pgx.TxOptions{}, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `INSERT INTO items(id, tenant_id, shelf_id, title_id, title_name, status, version)
			VALUES ($1, $2, $3, $4, 'x', 'planned', 1)`, uuid.New(), anya, borisShelf, uuid.New())
		return err
	})
	t.Logf("прямая вставка на shard-a со ссылкой на полку Дениса: %v", err)
	if pgkit.Constraint(err) != "items_shelf_fk" {
		t.Fatal(err)
	}
	// и под чужим зрителем в контексте RLS строк Дениса на shard-a не видно
	var n int
	_ = pgx.BeginFunc(ctx, st.app["shard-a"], func(tx pgx.Tx) error {
		_ = pgkit.AsUser(ctx, tx, boris.String())
		return tx.QueryRow(ctx, `SELECT count(*) FROM shelves`).Scan(&n)
	})
	if n != 0 {
		t.Fatalf("boris rows on shard-a: %d", n)
	}
}

// Барьер: закрытая запись или другая эпоха — команда не проходит, хотя
// снимок в памяти всё ещё ведёт зрителя на этот шард.
func TestShardFenceRejectsStaleRoute(t *testing.T) {
	st := shardSetup(t)
	ctx := context.Background()
	sh := uuid.New()
	if _, err := st.commands.CreateShelf(ctx, anya, "key-fence-shelf", shelf.NewShelf{ID: sh, Name: "Полка"}); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		sql  string
		name string
	}{
		{`UPDATE tenant_fences SET writable = false WHERE tenant_id = $1`, "запись закрыта"},
		{`UPDATE tenant_fences SET writable = true, epoch = 2 WHERE tenant_id = $1`, "эпоха 2, маршрут с эпохой 1"},
	} {
		if _, err := st.owner["shard-a"].Exec(ctx, c.sql, anya); err != nil {
			t.Fatal(err)
		}
		_, err := st.commands.AddItem(ctx, anya, "lab07-fence-"+c.name, shelf.NewItem{ID: uuid.New(), ShelfID: sh, TitleID: uuid.New(), TitleName: "x"})
		t.Logf("%s: %v", c.name, err)
		if !errors.Is(err, sharding.ErrStaleRoute) {
			t.Fatal(err)
		}
	}
}

type countPub struct{ keys []string }

func (p *countPub) Publish(_ context.Context, msgs []outbox.Message) []error {
	for _, m := range msgs {
		p.keys = append(p.keys, m.Key)
	}
	return make([]error, len(msgs))
}

// Шаг 9: ретранслятор шарда берёт события только зрителей с открытым барьером.
func TestShardRelayRespectsFences(t *testing.T) {
	st := shardSetup(t)
	ctx := context.Background()
	for _, tn := range []uuid.UUID{anya, vera} {
		sh := uuid.New()
		if _, err := st.commands.CreateShelf(ctx, tn, "key-relay-"+tn.String(), shelf.NewShelf{ID: sh, Name: "Полка"}); err != nil {
			t.Fatal(err)
		}
		if _, err := st.commands.AddItem(ctx, tn, "key-relay-item-"+tn.String(), shelf.NewItem{ID: uuid.New(), ShelfID: sh, TitleID: uuid.New(), TitleName: "x"}); err != nil {
			t.Fatal(err)
		}
	}
	// Вера «переезжает»: запись на shard-a закрыта
	if _, err := st.owner["shard-a"].Exec(ctx, `UPDATE tenant_fences SET writable = false WHERE tenant_id = $1`, vera); err != nil {
		t.Fatal(err)
	}
	pub := &countPub{}
	r := &outbox.Relay{Pool: st.owner["shard-a"], Pub: pub, Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Where: "AND EXISTS (SELECT 1 FROM tenant_fences f WHERE f.tenant_id = o.tenant_id AND f.writable)"}
	n, err := r.Once(ctx)
	var left []string
	_ = pgx.BeginFunc(ctx, st.owner["shard-a"], func(tx pgx.Tx) error {
		_, _ = tx.Exec(ctx, `SELECT set_config('plenka.relay','on',true)`)
		rows, _ := tx.Query(ctx, `SELECT tenant_id::text FROM outbox WHERE sent_at IS NULL`)
		left, _ = pgx.CollectRows(rows, pgx.RowTo[string])
		return nil
	})
	t.Logf("взято %d событий, неотправленные остались у: %v", n, left)
	if err != nil || n != 1 || fmt.Sprint(left) != "["+vera.String()+"]" {
		t.Fatal(n, err, left)
	}
}
