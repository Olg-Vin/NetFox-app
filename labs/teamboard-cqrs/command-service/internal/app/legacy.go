package app

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Это административная операция владельца команд, а не доступ query-service
// к чужой базе. Старые таблицы не изменяются; полные строки сохраняются в архиве.
func ImportLegacy(ctx context.Context, target *pgxpool.Pool, legacyDSN string) error {
	source, err := Pool(ctx, legacyDSN, "postgres")
	if err != nil {
		return err
	}
	defer source.Close()
	src, err := source.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
	if err != nil {
		return err
	}
	defer Rollback(src)
	if _, err = src.Exec(ctx, "lock table tenants,projects,tasks,command_requests,outbox_events in share mode"); err != nil {
		return err
	}
	dst, err := target.Begin(ctx)
	if err != nil {
		return err
	}
	defer Rollback(dst)
	if _, err = dst.Exec(ctx, "select pg_advisory_xact_lock(7100)"); err != nil {
		return err
	}
	var paused bool
	var count int
	if err = dst.QueryRow(ctx, "select paused from control for update").Scan(&paused); err != nil {
		return err
	}
	if !paused {
		return errors.New("freeze target before import")
	}
	if err = dst.QueryRow(ctx, "select (select count(*) from tasks)+(select count(*) from command_requests)+(select count(*) from outbox_events)+(select count(*) from legacy_archive)").Scan(&count); err != nil {
		return err
	}
	if count != 0 {
		return errors.New("target must have no tasks, commands, events or previous import")
	}
	statements := map[string]string{
		"tenants":          `insert into tenants select (r->>'id')::uuid,r->>'name' from (select $1::jsonb r) x on conflict(id) do update set name=excluded.name`,
		"projects":         `insert into projects select (r->>'tenant_id')::uuid,(r->>'id')::uuid,r->>'name',(r->>'open_task_limit')::int from (select $1::jsonb r) x on conflict(tenant_id,id) do update set name=excluded.name,open_task_limit=excluded.open_task_limit`,
		"tasks":            `insert into tasks(tenant_id,id,project_id,title,status,priority,version,updated_at) select (r->>'tenant_id')::uuid,(r->>'id')::uuid,(r->>'project_id')::uuid,r->>'title',r->>'status',(r->>'priority')::smallint,(r->>'version')::bigint,(r->>'updated_at')::timestamptz from (select $1::jsonb r) x`,
		"command_requests": `insert into command_requests(tenant_id,key,operation,request_hash,response,completed_at) select (r->>'tenant_id')::uuid,r->>'key',r->>'operation',r->>'request_hash',r->'response',(r->>'completed_at')::timestamptz from (select $1::jsonb r) x`,
		"outbox_events":    `insert into outbox_events(tenant_id,event_id,aggregate_id,aggregate_version,envelope,created_at) select (r->>'tenant_id')::uuid,(r->>'event_id')::uuid,(r->>'aggregate_id')::uuid,(r->>'aggregate_version')::bigint,jsonb_build_object('tenant_id',r->'tenant_id','event_id',r->'event_id','event_type',r->'event_type','schema_version',r->'schema_version','aggregate_type',r->'aggregate_type','aggregate_id',r->'aggregate_id','aggregate_version',r->'aggregate_version','occurred_at',r->'occurred_at','payload',r->'payload'),(r->>'created_at')::timestamptz from (select $1::jsonb r) x`,
	}
	for _, table := range []string{"tenants", "projects", "tasks", "command_requests", "outbox_events"} {
		order := ""
		if table == "outbox_events" {
			order = " order by tenant_id,aggregate_id,aggregate_version"
		}
		rows, err := src.Query(ctx, "select row_to_json(t) from "+table+" t"+order)
		if err != nil {
			return err
		}
		for rows.Next() {
			var raw []byte
			if err = rows.Scan(&raw); err != nil {
				rows.Close()
				return err
			}
			if _, err = dst.Exec(ctx, "insert into legacy_archive values($1,$2)", table, raw); err != nil {
				rows.Close()
				return err
			}
			if _, err = dst.Exec(ctx, statements[table], raw); err != nil {
				rows.Close()
				return fmt.Errorf("import %s: %w", table, err)
			}
			count++
			if count > 200000 {
				rows.Close()
				return errors.New("educational import limit 200000 rows")
			}
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
	}
	if err = dst.Commit(ctx); err != nil {
		return err
	}
	fmt.Printf("imported %d legacy rows; source unchanged, target remains frozen\n", count)
	return src.Commit(ctx)
}
