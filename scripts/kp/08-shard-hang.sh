#!/bin/bash
# Один шард завис под потоком команд, второй должен работать. Затем сервис
# команд перезапускается, пока шард недоступен.
#   flock /tmp/zam-heavy.lock scripts/kp/08-shard-hang.sh
source "$(dirname "$0")/lib.sh"
system_up
ST=$WORK/load.json
load() { python3 "$ROOT/scripts/kp/shard_load.py" "$ST" "$@"; }
# разместить зрителей из списка id, вернуть «id шард»
place_ids() {
  local t b s
  while read -r t; do
    b=$(bucket "$t"); s=$(sql cmd "SELECT shard_id FROM routing.bucket_placements WHERE bucket_id = $b")
    sql "$s" "INSERT INTO shelf.tenant_fences(tenant_id, epoch, writable) VALUES ('$t', 1, true)" >/dev/null
    sql cmd "INSERT INTO routing.tenant_placements(tenant_id, bucket_id) VALUES ('$t', $b)" >/dev/null
    echo "$t $s"
  done
  sql cmd 'UPDATE routing.topology_meta SET version = version + 1' >/dev/null
}
once() { local s; for s in shard-a shard-b; do echo "$s: $(sql $s "SELECT 'полок ' || (SELECT count(*) FROM shelf.shelves) || ', записей журнала ' || (SELECT count(*) FROM shelf.command_requests)")"; done; }
restart() { # перезапуск сервиса команд: сколько ждать готовности
  local s i; stop shelf-command; s=$(date +%s%N); start shelf-command
  for i in $(seq 160); do [ "$(probe shelf-command readyz)" = 200 ] && break; kill -0 "${PIDS[shelf-command]}" 2>/dev/null || { echo 'процесс вышел сам'; break; }; sleep 0.5; done
  echo "через $(( ($(date +%s%N) - s) / 1000000 )) мс: readyz $(probe shelf-command readyz)"
}
logs() { jq -cR 'fromjson? | select(.msg | startswith("shard"))' "$LOGS/shelf-command.log"; }
journal() { logs | jq -r ' "\(.time[11:19]) \(.msg) \(.shard_id)"' | tail -n "$1"; }
attached() { local i; for i in $(seq 60); do journal 1 | grep -q 'attached shard-a' && break; sleep 0.5; done; journal 1; }

out 08-shard-hang.txt; stand_info
note "ожидание: зрители зависшего shard-a получают 503, зрители shard-b пишут как обычно; после возвращения shard-a повтор с тем же ключом проходит, двойных полок нет"
load prepare 24 > "$WORK/ids"; place_ids < "$WORK/ids" > "$WORK/shards"
run "load shards < \$WORK/shards; sleep 11"
run "load flow 5 20 4"
run "docker pause orlova-kp-shard-a; date +%T"
run "load flow 20 20 4; echo \"readyz \$(probe shelf-command readyz)\""
run "docker unpause orlova-kp-shard-a; date +%T; sleep 3"
run "load retry"
run "load flow 5 20 4"
run "once"

out 08-shard-restart.txt; stand_info
note "ожидание: сервис команд стартует с одним живым шардом; второй закрыт (503 shard_unavailable), пока не поднимется и не пройдёт проверки"
for how in 'pause unpause' 'stop start'; do
  set -- $how
  run "docker $1 orlova-kp-shard-a"
  run "restart; journal 2"
  run "load flow 5 4 4"
  run "docker $2 orlova-kp-shard-a; attached"
  run "load retry"
  run "load flow 5 4 4"
done
system_down
