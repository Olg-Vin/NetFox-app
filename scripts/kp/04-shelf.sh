#!/bin/bash
# «Полки» целиком: шлюз → команды на двух шардах → outbox → Kafka → витрина.
# РХД-6, ПКП-7: квитанция с версией, min_version, чтение при остановленной
# записи, команда при остановленной проекции. РХД-7: размещение, чужой ключ,
# отказ одного шарда.
#   flock /tmp/zam-heavy.lock scripts/kp/04-shelf.sh
source "$(dirname "$0")/lib.sh"
system_up; seed
SH=11111111-0000-4000-8000-000000000001   # полка Анны
I1=22222222-0000-4000-8000-000000000001; I2=22222222-0000-4000-8000-000000000002; I3=22222222-0000-4000-8000-000000000003
SHB=11111111-0000-4000-8000-00000000000b  # полка второго зрителя
F1=$(film_id Генерал); F2=$(film_id Малыш); F3=$(film_id 'Шерлок-младший')
# Зрители нужны на разных шардах: Анна на shard-b, Борис на shard-a. id зрителя
# случайный, поэтому заводим аккаунт заново, пока бакет не попадёт куда надо.
on_shard() { # КТО ПОЛОВИНА_БАКЕТОВ
  local k
  for k in 1 2 3 4 5; do
    api "$1" POST /api/auth/register "{\"email\":\"$1$k@netfox.local\",\"password\":\"parol-2026-$1\",\"display_name\":\"$1\",\"birth_date\":\"1990-01-01\"}" > "$JAR/$1.txt"
    [ $(($(bucket "$(uid "$1")") / 64)) = "$2" ] && return
  done
  echo "$1 не попал на свой шард — запустить ещё раз" >&2; system_down; exit 1
}
B=boris; on_shard anna 1; on_shard $B 0
create() { api "$1" POST /api/shelf/v1/shelves "{\"shelf_id\":\"$2\",\"name\":\"$3\",\"max_planned\":${4:-5}}" -H "Idempotency-Key: $5"; }
add() { api "$1" POST "/api/shelf/v1/shelves/$2/items" "{\"item_id\":\"$3\",\"title_id\":\"$4\",\"title_name\":\"$5\"}" -H "Idempotency-Key: $6"; }
watched() { api "$1" POST "/api/shelf/v1/items/$2/watched" "{\"expected_version\":$3}" -H "Idempotency-Key: $4"; }
card() { api "$1" GET "/api/shelf/v1/items/$2${3:+?min_version=$3}"; }
until_version() { local i s; for i in $(seq 80); do s=$(card "$1" "$2" "$3" | head -n 1); echo "$(date +%T.%1N) $s"; [[ $s == "HTTP 200"* ]] && break; sleep 0.5; done; }
rows() { local s; for s in shard-a shard-b; do echo "$s: $(sql $s "SELECT 'полок ' || (SELECT count(*) FROM shelf.shelves WHERE tenant_id = '$1') || ', фильмов ' || (SELECT count(*) FROM shelf.items WHERE tenant_id = '$1') || ', записей журнала ' || (SELECT count(*) FROM shelf.command_requests WHERE tenant_id = '$1') || ', событий ' || (SELECT count(*) FROM shelf.outbox WHERE tenant_id = '$1')")"; done; }
procs() { local n; for n in shelf-command shelf-query; do echo "$n $(probe $n livez)"; done; docker ps -a --filter name=orlova-kp --format '{{.Names}} {{.State}}' | grep -v 'kp-pg' | sort; }

out 04a-command.txt; stand_info
note "ожидание: без размещения команда получает 403; после размещения проходит, квитанция несёт версию; карточка с min_version сначала 409, потом 200"
run "create anna $SH 'Немое кино на выходные' 2 kp-shelf-1"
run "place anna; place $B; sleep 11"
run "create anna $SH 'Немое кино на выходные' 2 kp-shelf-1"
run "add anna $SH $I1 $F1 Генерал kp-add-0001; card anna $I1 1"
run "until_version anna $I1 1; card anna $I1 1"
note "тот же ключ: повтор возвращает ту же квитанцию, другое тело — конфликт"
run "add anna $SH $I1 $F1 Генерал kp-add-0001"
run "add anna $SH $I1 $F2 Малыш kp-add-0001"
note "лимит полки — 2 запланированных фильма"
run "add anna $SH $I2 $F2 Малыш kp-add-0002"
run "add anna $SH $I3 $F3 'Шерлок-младший' kp-add-0003"
run "watched anna $I1 1 kp-watch-0001"
run "add anna $SH $I3 $F3 'Шерлок-младший' kp-add-0004"
run "sleep 2; api anna GET '/api/shelf/v1/shelves/$SH/items?limit=2'"
run "api anna GET /api/shelf/v1/shelves/$SH/summary"

out 04b-shards.txt; stand_info
note "ожидание: строки каждого зрителя лежат только на его шарде; чужая полка для команды и для чтения — «не найдено»"
run "create $B $SHB 'Полка на вечер' 5 kp-shelf-b"
run "echo anna; rows \$(uid anna)"
run "echo $B; rows \$(uid $B)"
run "add $B $SH 22222222-0000-4000-8000-0000000000ff $F3 'Шерлок-младший' kp-foreign-1"
run "card $B $I1"

out 04c-write-down.txt; stand_info
note "ожидание: сервис команд и все базы записи остановлены; карточка, список и сводка отвечают, команда — 503"
run "stop shelf-command; docker stop orlova-kp-shard-a orlova-kp-shard-b orlova-kp-cmd"
run procs
run "card anna $I1 2"
run "api anna GET '/api/shelf/v1/shelves/$SH/items?limit=1'"
run "api anna GET /api/shelf/v1/shelves/$SH/summary"
run "watched anna $I2 1 kp-watch-0002"
run "docker start orlova-kp-cmd orlova-kp-shard-a orlova-kp-shard-b"
start shelf-command; ready shelf-command
note "сервис готов, когда подключён первый шард; второй подключается следом, поэтому повторяем с тем же ключом"
run "for i in \$(seq 20); do r=\$(watched anna $I2 1 kp-watch-0002); echo \"\$r\" | head -n 1; [[ \$r == 'HTTP 200'* ]] && break; sleep 0.5; done; echo \"\$r\" | tail -n 1"

out 04d-projection-down.txt; stand_info
note "ожидание: пока Kafka стоит, команда принята, чтение живо, но отстаёт: без min_version — прежняя версия, с ней — 409"
run "until_version anna $I2 2 | tail -n 1"
run "docker pause orlova-kp-kafka"
run "watched anna $I3 1 kp-watch-0003"
run "card anna $I3"
run "card anna $I3 2"
run "docker unpause orlova-kp-kafka; until_version anna $I3 2"
note "сервис запросов остановлен целиком: команда всё равно проходит"
run "stop shelf-query"
run "add anna $SH 22222222-0000-4000-8000-000000000004 $(film_id Метрополис) Метрополис kp-add-0005"
run "card anna $I1"
start shelf-query; ready shelf-query
run "until_version anna 22222222-0000-4000-8000-000000000004 1"

out 04e-shard-down.txt; stand_info
S=$(sql cmd "SELECT b.shard_id FROM routing.tenant_placements p JOIN routing.bucket_placements b USING (bucket_id) WHERE p.tenant_id = '$(uid $B)'")
note "ожидание: стоит шард зрителя $B ($S); Анна пишет, $B получает 503, чтение работает у обоих"
run "docker stop orlova-kp-$S; echo \"readyz \$(probe shelf-command readyz)\""
run "add anna $SH 22222222-0000-4000-8000-000000000005 $(film_id 'Призрак оперы') 'Призрак оперы' kp-add-0006"
run "add $B $SHB 22222222-0000-4000-8000-00000000000c $F1 Генерал kp-add-b001"
run "api $B GET /api/shelf/v1/shelves/$SHB/summary"
run "docker start orlova-kp-$S; for i in \$(seq 20); do r=\$(add $B $SHB 22222222-0000-4000-8000-00000000000c $F1 Генерал kp-add-b001); echo \"\$r\" | head -n 1; [[ \$r == 'HTTP 201'* ]] && break; sleep 1; done; echo \"\$r\" | tail -n 1"
system_down
