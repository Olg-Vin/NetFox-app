#!/bin/bash
# Один узел против двух шардов, у каждого узла половина ядра (РХД-7), с видами
# ошибок. Вывод серии пишется без фильтра.
#   flock /tmp/zam-heavy.lock scripts/kp/09-shard-bench.sh
source "$(dirname "$0")/lib.sh"
CONTAINERS="orlova-kp-bench-shard-a-1 orlova-kp-bench-shard-b-1"
infra_down
i=$ROOT/deploy/shelf/init-command.sql
pg bench-shard-a-1 25737 shelfcmd -v "$i:/docker-entrypoint-initdb.d/01.sql:ro"
pg bench-shard-b-1 25738 shelfcmd -v "$i:/docker-entrypoint-initdb.d/01.sql:ro"
for c in $CONTAINERS; do
  for _ in $(seq 60); do docker exec "$c" pg_isready -h 127.0.0.1 -U postgres >/dev/null 2>&1 && break; sleep 1; done
  docker exec "$c" psql -q -U postgres -d shelfcmd -c 'CREATE DATABASE shardtest OWNER shelf_owner'
done
(cd "$ROOT" && go build -o "$BIN/shard-bench" ./services/shelf/cmd/shard-bench) || exit 1
export P=orlova-kp-bench BENCH=$BIN/shard-bench RUNS=${RUNS:-5} DUR=${DUR:-30s}
export SHARD_A_DSN=$(dsn shelf_owner shelf_owner_local 25737 shardtest) SHARD_A_APP_DSN=$(dsn shelf_app shelf_app_local 25737 shardtest)
export SHARD_B_DSN=$(dsn shelf_owner shelf_owner_local 25738 shardtest) SHARD_B_APP_DSN=$(dsn shelf_app shelf_app_local 25738 shardtest)
out 09-shard-bench.txt
note "стенд: $(nproc) CPU $(awk -F: '/model name/{print $2; exit}' /proc/cpuinfo | xargs); квота узла — 0,5 CPU"
quiet
"$ROOT/scripts/shard-bench-series.sh" >> "$OUT" 2>&1
infra_down
