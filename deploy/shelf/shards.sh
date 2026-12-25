#!/bin/bash
# РХД-07: перевод записи «Полок» на два шарда. Шаги — как в методичке,
# в предметной области «Плёнки». Каждая команда печатается перед выполнением.
#   ./shards.sh step1 … step5   (или ./shards.sh all)
#   ./shards.sh place <id зрителя>   — разместить нового зрителя
#   ./shards.sh old_binary           — запустить сервис команд прежней версии
#                                      (bin/old) с прежним DSN
# PROJECT — имя compose-проекта (по умолчанию orlova-shelf).
set -u
cd "$(dirname "$0")"
P=${PROJECT:-orlova-shelf}
DC="docker compose -p $P -f compose.yaml -f compose.shards.yaml"
ANYA=0a000000-0000-4000-8000-000000000001
BORIS=0b000000-0000-4000-8000-000000000002
run() { echo "\$ $*"; bash -c "$*"; echo; }

step0() { # сервис команд с миграцией 002 (tenant_id в outbox) — до переезда
  run "./make-bin.sh && docker compose -p $P up -d --force-recreate shelf-command 2>&1 | tail -n 1"
  sleep 4
  run "docker compose -p $P exec -T command-db psql -U postgres -d shelfcmd -c \"SELECT name FROM shelf.kit_migrations ORDER BY name\""
}

step1() { # два физических сервера
  run "$DC up -d --wait shard-a shard-b 2>&1 | tail -n 2"
  run "$DC ps --format '{{.Service}} {{.Status}}' shard-a shard-b command-db"
}

step2() { # роли и схема без данных
  local roles="DO \\\$\\\$ BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='shelf_owner') THEN CREATE ROLE shelf_owner LOGIN PASSWORD 'shelf_owner_local' NOSUPERUSER NOCREATEDB NOCREATEROLE; END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='shelf_app') THEN CREATE ROLE shelf_app LOGIN PASSWORD 'shelf_app_local' NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOBYPASSRLS; END IF;
  END \\\$\\\$;"
  for s in shard-a shard-b; do
    run "$DC exec -T $s psql -v ON_ERROR_STOP=1 -U postgres -d shelfcmd -c \"$roles\" -c 'REVOKE CREATE ON SCHEMA public FROM PUBLIC'"
    run "$DC exec -T command-db pg_dump -U postgres -d shelfcmd --schema=shelf --schema-only | $DC exec -T $s psql -v ON_ERROR_STOP=1 -q -U postgres -d shelfcmd"
    # какие миграции применены: сервис сверяет это, прежде чем подключить шард
    run "$DC exec -T command-db pg_dump -U postgres -d shelfcmd --data-only -t shelf.kit_migrations | $DC exec -T $s psql -v ON_ERROR_STOP=1 -q -U postgres -d shelfcmd"
    # отдельная база для интеграционных тестов на том же сервере
    run "$DC exec -T $s psql -U postgres -c 'CREATE DATABASE shardtest OWNER shelf_owner' 2>&1 | tail -n 1"
  done
  for s in command-db shard-a shard-b; do
    run "$DC exec -T $s psql -U postgres -d shelfcmd -Atc \"SELECT '$s: ' || count(*) FROM pg_tables WHERE schemaname='shelf'\""
  done
}

step3() { # самоидентификация шарда и барьеры
  for s in shard-a shard-b; do
    run "$DC exec -T -e PGOPTIONS=--search_path=shelf $s psql -v ON_ERROR_STOP=1 -U shelf_owner -d shelfcmd < ../../services/shelf/migrations/shard/101_shard_local.sql"
    run "$DC exec -T -e PGOPTIONS=--search_path=shelf $s psql -v ON_ERROR_STOP=1 -U shelf_owner -d shelfcmd < ../../services/shelf/migrations/shard/102_shard_rights.sql"
    run "$DC exec -T $s psql -U postgres -d shelfcmd -c \"INSERT INTO shelf.local_shard_identity(shard_id) VALUES ('$s')\""
  done
}

step4() { # каталог топологии в прежней базе команд
  run "$DC exec -T command-db psql -v ON_ERROR_STOP=1 -U postgres -d shelfcmd -c 'CREATE SCHEMA routing AUTHORIZATION postgres; GRANT USAGE ON SCHEMA routing TO shelf_owner'"
  run "$DC exec -T -e PGOPTIONS=--search_path=routing command-db psql -v ON_ERROR_STOP=1 -q -U postgres -d shelfcmd < ../../services/shelf/migrations/routing/001_routing.sql"
  run "$DC exec -T command-db psql -U postgres -d shelfcmd -c 'GRANT SELECT ON ALL TABLES IN SCHEMA routing TO shelf_owner'"
  # бакет считается тем же контрактом, что BucketFor: 8-й байт SHA-256 от 16 байт UUID, младшие 7 бит
  run "$DC exec -T command-db psql -v ON_ERROR_STOP=1 -U postgres -d shelfcmd -c \"INSERT INTO routing.tenant_placements(tenant_id, bucket_id) SELECT DISTINCT tenant_id, get_byte(sha256(uuid_send(tenant_id)), 7) % 128 FROM shelf.shelves ON CONFLICT DO NOTHING\""
  run "$DC exec -T command-db psql -U postgres -d shelfcmd -c \"SELECT p.tenant_id, p.bucket_id, coalesce(p.dedicated_shard_id, b.shard_id) AS shard_id, p.epoch FROM routing.tenant_placements p JOIN routing.bucket_placements b USING (bucket_id) ORDER BY p.tenant_id\""
}

copy_tenant() { # $1 — зритель, $2 — целевой шард; порядок — по внешним ключам
  for t in shelves items command_requests outbox; do
    run "$DC exec -T command-db psql -U postgres -d shelfcmd -c \"\\copy (SELECT * FROM shelf.$t WHERE tenant_id='$1') TO STDOUT WITH (FORMAT csv)\" | $DC exec -T $2 psql -v ON_ERROR_STOP=1 -U postgres -d shelfcmd -c \"\\copy shelf.$t FROM STDIN WITH (FORMAT csv)\""
  done
}

step5() { # холодное копирование при остановленной записи
  run "docker compose -p $P stop shelf-command 2>&1 | tail -n 1"
  copy_tenant $ANYA shard-a
  copy_tenant $BORIS shard-b
  for s in shard-a shard-b; do
    run "$DC exec -T $s psql -U postgres -d shelfcmd -c \"SELECT setval('shelf.outbox_seq_seq', (SELECT coalesce(max(seq), 1) FROM shelf.outbox))\" -Atq"
  done
  run "$DC exec -T shard-a psql -U postgres -d shelfcmd -c \"INSERT INTO shelf.tenant_fences VALUES ('$ANYA', 1, true, clock_timestamp())\""
  run "$DC exec -T shard-b psql -U postgres -d shelfcmd -c \"INSERT INTO shelf.tenant_fences VALUES ('$BORIS', 1, true, clock_timestamp())\""
  for s in command-db shard-a shard-b; do
    run "$DC exec -T $s psql -U postgres -d shelfcmd -Atc \"SELECT '$s: shelves=' || (SELECT count(*) FROM shelf.shelves) || ' items=' || (SELECT count(*) FROM shelf.items) || ' requests=' || (SELECT count(*) FROM shelf.command_requests) || ' outbox=' || (SELECT count(*) FROM shelf.outbox)\""
  done
  run "$DC exec -T command-db psql -v ON_ERROR_STOP=1 -U postgres -d shelfcmd -c 'REVOKE INSERT, UPDATE, DELETE ON shelf.shelves, shelf.items, shelf.command_requests, shelf.outbox FROM shelf_app; REVOKE UPDATE, DELETE ON shelf.outbox FROM shelf_owner'"
  step5b
}

step5b() { # прежняя схема shelf больше не принадлежит shelf_owner
  # REVOKE мало: shelf_owner — владелец таблиц, и сервис прежней версии при
  # старте (pgkit.OpenPools → GrantApp) снова выдаёт права роли данных.
  # Владельцем схемы и таблиц становится postgres, у shelf_owner остаётся
  # только USAGE: ни выдать права, ни создать таблицу, ни прочитать строки.
  run "$DC exec -T command-db psql -v ON_ERROR_STOP=1 -U postgres -d shelfcmd -c 'ALTER SCHEMA shelf OWNER TO postgres' -c \"DO \\\$\\\$ DECLARE t text; BEGIN FOR t IN SELECT tablename FROM pg_tables WHERE schemaname = 'shelf' LOOP EXECUTE format('ALTER TABLE shelf.%I OWNER TO postgres', t); END LOOP; END \\\$\\\$\" -c 'REVOKE ALL ON ALL TABLES IN SCHEMA shelf FROM shelf_owner, shelf_app' -c 'REVOKE ALL ON ALL SEQUENCES IN SCHEMA shelf FROM shelf_owner, shelf_app' -c 'GRANT USAGE ON SCHEMA shelf TO shelf_owner'"
  run "$DC exec -T command-db psql -U postgres -d shelfcmd -c \"SELECT (SELECT nspowner::regrole FROM pg_namespace WHERE nspname = 'shelf') AS schema_owner, string_agg(DISTINCT tableowner, ',') AS table_owner, bool_or(has_table_privilege('shelf_app', 'shelf.' || tablename, 'INSERT')) AS app_insert, bool_or(has_table_privilege('shelf_owner', 'shelf.' || tablename, 'SELECT')) AS owner_select FROM pg_tables WHERE schemaname = 'shelf'\""
}

old_binary() { # сервис команд прежней версии (до РХД-07) с прежним DSN, без SHARDS
  run "docker compose -p $P run --rm --no-deps -T -v ./bin/old:/old:ro shelf-command /old/shelf-command > old.log 2>&1 & sleep 8; docker compose -p $P ps -a --format '{{.Name}} {{.State}}' | grep run- ; grep -o 'shelf-command: .*\\|\"msg\":\"[^\"]*\"' old.log | head -n 5"
  run "$DC exec -T command-db psql -U postgres -d shelfcmd -Atc \"SELECT 'shelf_app INSERT shelf.items: ' || has_table_privilege('shelf_app', 'shelf.items', 'INSERT')\""
  docker compose -p $P ps -a --format '{{.Name}}' | grep run- | xargs -r docker rm -f > /dev/null
}

place() { # новый зритель: размещение в каталоге, барьер на шарде, версия +1
  local t=$1 b shard
  b=$($DC exec -T command-db psql -U postgres -d shelfcmd -Atc "SELECT get_byte(sha256(uuid_send('$t'::uuid)), 7) % 128")
  shard=$($DC exec -T command-db psql -U postgres -d shelfcmd -Atc "SELECT shard_id FROM routing.bucket_placements WHERE bucket_id = $b")
  run "$DC exec -T $shard psql -U postgres -d shelfcmd -c \"INSERT INTO shelf.tenant_fences VALUES ('$t', 1, true, clock_timestamp())\""
  run "$DC exec -T command-db psql -v ON_ERROR_STOP=1 -U postgres -d shelfcmd -c \"BEGIN; INSERT INTO routing.tenant_placements(tenant_id, bucket_id) VALUES ('$t', $b); UPDATE routing.topology_meta SET version = version + 1, updated_at = clock_timestamp() RETURNING version; COMMIT\""
}

case "${1:-all}" in
  all) step0; step1; step2; step3; step4; step5 ;;
  *) "$@" ;;
esac
