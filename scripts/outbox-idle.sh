#!/bin/bash
# Нагрузка ретранслятора outbox на PostgreSQL в простое (ПКП-6, вариант B).
# Запускает только cmd/outbox-relay (без billing), по очереди в режимах
# NOTIFY и опрос 50/250/1000 мс. На каждый режим: прогрев WARMUP (40 с), окно WINDOW (60 с).
# В начале и в конце окна снимаются:
#   pg_stat_database    xact_commit + xact_rollback — транзакции всей базы;
#   pg_stat_user_tables seq_scan, idx_scan по billing.outbox — обращения к очереди;
#   pg_current_wal_lsn  — байты WAL;
#   claims              — запросы захвата ретранслятора (SIGUSR1 → строка
#                         «relay claims» в его журнале).
# Все числа «в секунду» считаются по одному и тому же окну.
#
#   RELAY=bin/outbox-relay PG_CONTAINER=orlova-fix-pg DB=plenka6 scripts/outbox-idle.sh
set -u
RELAY=${RELAY:-bin/outbox-relay}
PGC=${PG_CONTAINER:-orlova-test-pg-1}
DB=${DB:-plenka6}
WINDOW=${WINDOW:-60}
WARMUP=${WARMUP:-40}
LOGDIR=${LOGDIR:-/tmp}
export DATABASE_URL=${DATABASE_URL:-postgres://billing:billing_pw@localhost:25432/$DB?sslmode=disable}
export KAFKA_BROKERS=${KAFKA_BROKERS:-localhost:29092} OUTBOX_STATS_EVERY=0
Q="SELECT (SELECT xact_commit + xact_rollback FROM pg_stat_database WHERE datname = current_database()),
  (SELECT seq_scan FROM pg_stat_user_tables WHERE schemaname = 'billing' AND relname = 'outbox'),
  (SELECT idx_scan FROM pg_stat_user_tables WHERE schemaname = 'billing' AND relname = 'outbox'),
  pg_current_wal_lsn() - '0/0'::pg_lsn"
snap() { docker exec "$PGC" psql -U postgres -d "$DB" -AtF' ' -c "$Q"; }
claims() { # последнее значение claims из журнала после SIGUSR1
  local before n
  before=$(grep -c '"relay claims"' "$1")
  kill -USR1 "$2"
  for _ in $(seq 50); do
    n=$(grep -c '"relay claims"' "$1")
    [ "$n" -gt "$before" ] && break
    sleep 0.1
  done
  grep -o '"msg":"relay claims".*"claims":[0-9]*' "$1" | tail -1 | grep -o '[0-9]*$'
}
echo "# окно $WINDOW с после $WARMUP с прогрева; до/после: транзакции базы, seq_scan и idx_scan billing.outbox, WAL (байты), claims"
SUM=""
line() { # режим, 8 счётчиков, claims до и после
  awk -v m="$1" -v w="$WINDOW" -v x0="$2" -v s0="$3" -v i0="$4" -v w0="$5" -v x1="$6" -v s1="$7" -v i1="$8" -v w1="$9" \
      -v c0="${10}" -v c1="${11}" 'BEGIN {
    c = (c0 == "-") ? "нет" : sprintf("%.2f/с", (c1 - c0) / w)
    printf "# %-7s транзакций %.2f/с, сканов outbox %.2f/с, запросов захвата %s, WAL %.0f Б/с\n",
      m, (x1 - x0) / w, ((s1 - s0) + (i1 - i0)) / w, c, (w1 - w0) / w }'
}
read x0 s0 i0 w0 <<< "$(snap)"; sleep "$WINDOW"; read x1 s1 i1 w1 <<< "$(snap)"
echo "none    до: $x0 $s0 $i0 $w0  после: $x1 $s1 $i1 $w1  (ретранслятор не запущен, фон базы)"
SUM+=$(line none $x0 $s0 $i0 $w0 $x1 $s1 $i1 $w1 - -)$'\n'
for mode in notify 50ms 250ms 1000ms; do
  poll=0; [ "$mode" != notify ] && poll=$mode
  log=$LOGDIR/outbox-idle-$mode.log
  OUTBOX_POLL=$poll "$RELAY" > "$log" 2>&1 &
  pid=$!
  sleep "$WARMUP"
  read x0 s0 i0 w0 <<< "$(snap)"; c0=$(claims "$log" $pid)
  sleep "$WINDOW"
  read x1 s1 i1 w1 <<< "$(snap)"; c1=$(claims "$log" $pid)
  kill -TERM $pid; wait $pid 2>/dev/null
  echo "$mode до: $x0 $s0 $i0 $w0 claims=$c0  после: $x1 $s1 $i1 $w1 claims=$c1"
  SUM+=$(line $mode $x0 $s0 $i0 $w0 $x1 $s1 $i1 $w1 $c0 $c1)$'\n'
done
echo
echo "# в секунду за окно $WINDOW с (после − до) / $WINDOW:"
printf '%s' "$SUM"
