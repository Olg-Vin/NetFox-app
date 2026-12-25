#!/bin/bash
# Серия замеров причины шардирования «Полок» (РХД-07): RUNS пар опытов
# «один узел» / «два шарда» по DUR, у каждого узла квота 0,5 CPU.
# На каждый опыт, кроме строк shard-bench (итог и виды ошибок), по каждому шарду:
#   CPU     — cpuacct.usage контейнера за опыт / длительность (ядер);
#   троттлинг — доля периодов планировщика, в которых квота кончилась
#             (cpu.stat nr_throttled / nr_periods), и суммарное время простоя;
#   WAL     — pg_stat_wal: байт в секунду, fsync в секунду и среднее время fsync.
# В конце — средние и разброс по опытам (строки «# итог»).
#
#   P=orlova-shelf RUNS=5 DUR=30s scripts/shard-bench-series.sh
set -u
P=${P:-orlova-shelf}
RUNS=${RUNS:-5}
DUR=${DUR:-30s}
BENCH=${BENCH:-deploy/shelf/bin/shard-bench}
export SHARD_A_DSN=${SHARD_A_DSN:-postgres://shelf_owner:shelf_owner_local@localhost:25433/shardtest?sslmode=disable}
export SHARD_A_APP_DSN=${SHARD_A_APP_DSN:-postgres://shelf_app:shelf_app_local@localhost:25433/shardtest?sslmode=disable}
export SHARD_B_DSN=${SHARD_B_DSN:-postgres://shelf_owner:shelf_owner_local@localhost:25434/shardtest?sslmode=disable}
export SHARD_B_APP_DSN=${SHARD_B_APP_DSN:-postgres://shelf_app:shelf_app_local@localhost:25434/shardtest?sslmode=disable}
A=$P-shard-a-1
B=$P-shard-b-1

snap() { # cpuacct.usage(нс) nr_periods nr_throttled throttled_time(нс) wal_bytes wal_sync wal_sync_time(мс)
  docker exec "$1" sh -c 'cat /sys/fs/cgroup/cpuacct/cpuacct.usage; awk "/^nr_periods|^nr_throttled|^throttled_time/ {print \$2}" /sys/fs/cgroup/cpu/cpu.stat' | tr '\n' ' '
  docker exec "$1" psql -U postgres -Atc "SELECT wal_bytes, wal_sync, wal_sync_time FROM pg_stat_wal" | tr '|' ' '
}
res() { # имя, длительность, снимок до, снимок после
  awk -v n="$1" -v t="$2" -v a="$3" -v b="$4" 'BEGIN {
    split(a, x, " "); split(b, y, " ")
    per = y[2] - x[2]; thr = y[3] - x[3]; sync = y[6] - x[6]
    printf "  %s: CPU %.2f ядра, троттлинг %.0f%% периодов (%.1f с), WAL %.2f МБ/с, fsync %.0f/с по %.2f мс\n", n,
      (y[1] - x[1]) / 1e9 / t, per ? 100 * thr / per : 0, (y[4] - x[4]) / 1e9,
      (y[5] - x[5]) / t / 1048576, sync / t, sync ? (y[7] - x[7]) / sync : 0 }'
}

run() { echo "\$ $*"; bash -c "$*"; }
run "docker update --cpus 0.5 $A $B >/dev/null"
for c in $A $B; do
  run "docker exec $c psql -U postgres -qAtc 'ALTER SYSTEM SET track_wal_io_timing = on' -c 'SELECT pg_reload_conf()'"
done
echo "\$ for i in \$(seq $RUNS); do for mode in one two; do $BENCH -mode \$mode -workers 16 -tenants 400 -duration $DUR; done; done"
raw=$(mktemp)
for i in $(seq "$RUNS"); do
  for mode in one two; do
    sa=$(snap $A); sb=$(snap $B); t0=$(date +%s.%N)
    "$BENCH" -mode $mode -workers 16 -tenants 400 -duration "$DUR" 2>&1
    t1=$(date +%s.%N); ea=$(snap $A); eb=$(snap $B)
    t=$(echo "$t1 - $t0" | bc)
    res shard-a "$t" "$sa" "$ea"
    res shard-b "$t" "$sb" "$eb"
  done
done | tee "$raw"
echo
awk '
  $1 ~ /^mode=/ { m = substr($1, 6); n[m]++
                  for (j = 1; j < NF; j++) { if ($j == "=") R[m, n[m]] = $(j + 1) + 0; if ($j ~ /^p50=/) Q[m, n[m]] = substr($j, 5) + 0 } }
  $1 == "shard-a:" { CA[m, n[m]] = $3 + 0; TA[m, n[m]] = $6 + 0 }
  $1 == "shard-b:" { CB[m, n[m]] = $3 + 0; TB[m, n[m]] = $6 + 0 }
  END {
    for (k = 1; k <= 2; k++) { m = (k == 1) ? "one" : "two"
      sr = sq = sc = sa = sb = 0; rmin = qmin = 1e9; rmax = qmax = 0
      for (i = 1; i <= n[m]; i++) { sr += R[m, i]; sq += Q[m, i]; sc += CA[m, i] + CB[m, i]; sa += TA[m, i]; sb += TB[m, i]
        if (R[m, i] < rmin) rmin = R[m, i]; if (R[m, i] > rmax) rmax = R[m, i]
        if (Q[m, i] < qmin) qmin = Q[m, i]; if (Q[m, i] > qmax) qmax = Q[m, i] }
      printf "# итог %s: %d опытов; команд/с %.0f (%d-%d); медиана пары %.1f мс (%.1f-%.1f); CPU узлов вместе %.2f ядра; троттлинг shard-a %.0f%%, shard-b %.0f%%\n",
        m, n[m], sr / n[m], rmin, rmax, sq / n[m], qmin, qmax, sc / n[m], sa / n[m], sb / n[m] }
  }' "$raw"
rm -f "$raw"
run "docker update --cpus 0 $A $B >/dev/null"
