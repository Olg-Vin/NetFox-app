// Package migrations — схемы двух баз «Полок»: записи и чтения.
package migrations

import (
	"embed"
	"io/fs"

	"plenka/kit/pgkit"
)

//go:embed command/*.sql query/*.sql shard/*.sql routing/*.sql
var all embed.FS

// Command и Query — миграции каждой базы отдельно.
var (
	Command, _ = fs.Sub(all, "command")
	Query, _   = fs.Sub(all, "query")
	// Shard — дополнительно к Command, только на шардах (РХД-07).
	Shard, _ = fs.Sub(all, "shard")
	// Routing — каталог топологии в управляющей базе (РХД-07).
	Routing, _ = fs.Sub(all, "routing")
)

// ShardDeny — барьеры и имя шарда роль данных только читает.
var ShardDeny = []pgkit.Deny{
	{Table: "outbox", Privs: "SELECT, UPDATE, DELETE"},
	{Table: "tenant_fences", Privs: "INSERT, UPDATE, DELETE"},
	{Table: "local_shard_identity", Privs: "INSERT, UPDATE, DELETE"},
}

// CommandDeny — роль данных сервиса команд в outbox только добавляет.
var CommandDeny = []pgkit.Deny{{Table: "outbox", Privs: "SELECT, UPDATE, DELETE"}}

// QueryDeny — роль чтения не может менять витрину, inbox и поколение:
// пишет их только проектор (роль-владелец схемы чтения).
var QueryDeny = []pgkit.Deny{
	{Table: "item_projection", Privs: "INSERT, UPDATE, DELETE"},
	{Table: "projection_meta", Privs: "INSERT, UPDATE, DELETE"},
	{Table: "inbox", Privs: "SELECT, INSERT, UPDATE, DELETE"},
}
