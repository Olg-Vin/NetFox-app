#!/bin/bash
# Откуда в простое лишние транзакции и обращения к индексам (ПКП-6, к
# scripts/outbox-idle.sh). Две проверки на той же базе:
#  1) запрос захвата как подготовленный оператор: сколько idx_scan по
#     billing.outbox даёт каждое из первых 8 выполнений в одном соединении
#     (pg_stat_xact_user_tables — счётчики своей транзакции);
#  2) журнал операторов роли billing (log_statement = all только для неё):
#     что ретранслятор отправляет в базу за 30 с в режимах 1000 мс и NOTIFY.
#
#   RELAY=bin/outbox-relay PG_CONTAINER=orlova-fix-pg DB=plenka6 scripts/outbox-idle-check.sh
set -u
RELAY=${RELAY:-bin/outbox-relay}
PGC=${PG_CONTAINER:-orlova-test-pg-1}
DB=${DB:-plenka6}
export DATABASE_URL=${DATABASE_URL:-postgres://billing:billing_pw@localhost:25432/$DB?sslmode=disable}
export KAFKA_BROKERS=${KAFKA_BROKERS:-localhost:29092} OUTBOX_STATS_EVERY=0
LOGDIR=${LOGDIR:-/tmp}

echo "# 1. idx_scan по billing.outbox после каждого выполнения запроса захвата (нарастающим итогом, одно соединение)"
{
  echo "PREPARE claim(text, bigint, int) AS
WITH candidates AS (
  SELECT o.seq FROM outbox o
  WHERE o.sent_at IS NULL AND o.quarantined_at IS NULL
    AND o.next_attempt_at <= clock_timestamp()
    AND (o.lease_until IS NULL OR o.lease_until < clock_timestamp())
    AND NOT EXISTS (SELECT 1 FROM outbox earlier WHERE earlier.aggregate_id = o.aggregate_id
                    AND earlier.sent_at IS NULL AND earlier.aggregate_version < o.aggregate_version)
  ORDER BY o.seq LIMIT \$3 FOR UPDATE SKIP LOCKED)
UPDATE outbox o SET lease_owner = \$1, lease_until = clock_timestamp() + \$2::bigint * interval '1 microsecond',
  attempts = o.attempts + 1
FROM candidates c WHERE o.seq = c.seq RETURNING o.seq;"
  echo '\o /dev/null'
  for i in 1 2 3 4 5 6 7 8; do
    echo "BEGIN; SELECT set_config('plenka.relay', 'on', true); EXECUTE claim('check', 30000000, 50);"
    echo '\o'
    echo "SELECT 'выполнение $i: idx_scan=' || idx_scan || ', seq_scan=' || seq_scan FROM pg_stat_xact_user_tables WHERE relname = 'outbox';"
    echo '\o /dev/null'
    echo 'ROLLBACK;'
  done
} | docker exec -i "$PGC" psql -U billing -d "$DB" -At

echo
echo "# 2. операторы ретранслятора за 30 с (log_statement = all для роли billing)"
docker exec "$PGC" psql -U postgres -d "$DB" -qc "ALTER ROLE billing SET log_statement = 'all'"
for mode in 1000ms notify; do
  poll=0; [ "$mode" != notify ] && poll=$mode
  OUTBOX_POLL=$poll "$RELAY" > /dev/null 2>&1 &
  pid=$!
  sleep 40   # тот же прогрев, что в outbox-idle.sh
  since=$(date -u +%FT%T.%NZ)
  sleep 30
  until=$(date -u +%FT%T.%NZ)
  kill -TERM $pid; wait $pid 2>/dev/null
  f=$LOGDIR/outbox-idle-check-$mode.log
  docker logs --since "$since" --until "$until" "$PGC" > "$f" 2>&1
  printf '%-7s за 30 с: запросов захвата %s, begin %s, commit %s, «-- ping» %s, всего операторов %s\n' "$mode" \
    "$(grep -c 'WITH candidates' "$f")" "$(grep -c 'statement: begin' "$f")" "$(grep -c 'statement: commit' "$f")" \
    "$(grep -c 'statement: -- ping' "$f")" "$(grep -c 'LOG:  \(statement\|execute\)' "$f")"
  echo "    первые пять операторов окна (один цикл захвата):"
  awk '/LOG:  statement: / { sub(/.*LOG:  /, ""); print "    " $0; n++ }
       /LOG:  execute / { sub(/.*LOG:  /, ""); sub(/stmtcache_[0-9a-f]+/, "stmtcache_..."); getline nx;
                          gsub(/^[ \t]+/, "", nx); print "    " $0 nx " ..."; n++ }
       n >= 5 { exit }' "$f"
done
docker exec "$PGC" psql -U postgres -d "$DB" -qc "ALTER ROLE billing RESET log_statement"
