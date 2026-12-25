# Стенд всей системы NetFox для опытов курсового проекта (подключается через source).
#
# Базы и Kafka — контейнеры orlova-kp-*, шесть сервисов и шлюз — процессы на
# хосте из этого репозитория. Порты 257xx. Запросы опытов идут через шлюз,
# как из браузера.
#
#   orlova-kp-pg       25732  основная база: identity, catalog, billing, playback
#   orlova-kp-cmd      25733  каталог топологии «Полок» (routing)
#   orlova-kp-query    25734  витрина «Полок»
#   orlova-kp-shard-a  25735  шард, бакеты 0–63
#   orlova-kp-shard-b  25736  шард, бакеты 64–127
#   orlova-kp-kafka    25792
#
# run 'команда' печатает «$ команда» и её вывод в $OUT. Вывод руками не правится.
set -u
ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
EV=$ROOT/docs/evidence/kp
export PATH=$PATH:/usr/local/go/bin NO_PROXY='*' no_proxy='*'
BIN=/tmp/orlova-kp/bin
mkdir -p "$BIN" /tmp/orlova-kp/media "$EV"
WORK=$(mktemp -d /tmp/orlova-kp/run.XXXXXX) # журналы и cookie этого запуска
LOGS=$WORK/logs; JAR=$WORK/jar
mkdir -p "$LOGS" "$JAR"
GW=http://127.0.0.1:25700
export INTERNAL_KEY=kp-internal-key KAFKA_BROKERS=localhost:25792
CONTAINERS="orlova-kp-pg orlova-kp-cmd orlova-kp-query orlova-kp-shard-a orlova-kp-shard-b orlova-kp-kafka"
declare -A PIDS

run() { echo "\$ $*" >> "$OUT"; eval "$@" >> "$OUT" 2>&1; echo >> "$OUT"; }
note() { echo "# $*" >> "$OUT"; }
out() { OUT=$EV/$1; : > "$OUT"; note "снято $(date '+%d.%m.%Y %T'), коммит $(git -C "$ROOT" rev-parse --short HEAD)$(git -C "$ROOT" diff --quiet HEAD -- services kit tools contracts || echo ' + незакоммиченный код')"; }

build() {
  (cd "$ROOT" && for s in identity catalog billing playback gateway; do go build -o "$BIN/$s" "./services/$s/cmd" || exit 1; done
   go build -o "$BIN/" ./services/shelf/cmd/shelf-command ./services/shelf/cmd/shelf-query && go build -o "$BIN/loadgen" ./tools/loadgen) || exit 1
}

pg() { # pg ИМЯ ПОРТ БАЗА [том…]
  local n=$1 p=$2 d=$3; shift 3
  docker run -d --name "orlova-kp-$n" -e POSTGRES_PASSWORD=postgres -e POSTGRES_DB="$d" -p "127.0.0.1:$p:5432" "$@" \
    postgres:16-alpine -c max_connections=300 >/dev/null
}
# sql КОНТЕЙНЕР ЗАПРОС — от имени postgres
sql() { local d; case $1 in pg) d=plenka;; query) d=shelfview;; *) d=shelfcmd;; esac; docker exec "orlova-kp-$1" psql -U postgres -d "$d" -At -F ' | ' -c "$2"; }

infra_down() { docker container rm --force --volumes $CONTAINERS >/dev/null 2>&1; }
infra_up() {
  infra_down
  pg pg 25732 plenka -v "$ROOT/deploy/init.sql:/docker-entrypoint-initdb.d/01.sql:ro" -v "$ROOT/deploy/test/init-test.sql:/docker-entrypoint-initdb.d/02.sql:ro"
  local i=$ROOT/deploy/shelf/init-command.sql
  pg cmd 25733 shelfcmd -v "$i:/docker-entrypoint-initdb.d/01.sql:ro"
  pg shard-a 25735 shelfcmd -v "$i:/docker-entrypoint-initdb.d/01.sql:ro"
  pg shard-b 25736 shelfcmd -v "$i:/docker-entrypoint-initdb.d/01.sql:ro"
  pg query 25734 shelfview -v "$ROOT/deploy/shelf/init-query.sql:/docker-entrypoint-initdb.d/01.sql:ro"
  docker run -d --name orlova-kp-kafka -p 127.0.0.1:25792:25792 \
    -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
    -e KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093,HOST://:25792 \
    -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092,HOST://localhost:25792 \
    -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT,HOST:PLAINTEXT \
    -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
    -e KAFKA_INTER_BROKER_LISTENER_NAME=PLAINTEXT -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
    -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 -e KAFKA_AUTO_CREATE_TOPICS_ENABLE=true \
    -e KAFKA_HEAP_OPTS="-Xmx512m -Xms256m" apache/kafka:3.8.0 >/dev/null
  local c n
  for c in pg cmd query shard-a shard-b; do
    # временный сервер образа слушает только сокет — ждём именно TCP
    for n in $(seq 90); do docker exec "orlova-kp-$c" pg_isready -h 127.0.0.1 -U postgres >/dev/null 2>&1 && break; sleep 1; done
  done
  for n in $(seq 60); do topics --list >/dev/null 2>&1 && break; sleep 2; done
  topics --create --if-not-exists --topic shelf.items.v1 --partitions 3 --config retention.ms=-1 >/dev/null
}
topics() { docker exec orlova-kp-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 "$@"; }
group() { docker exec orlova-kp-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group "$1" 2>/dev/null | awk 'NF && $2 != "" {print $2, $3, $4, $5, $6}'; }

dsn() { echo "postgres://$1:$2@localhost:$3/$4?sslmode=disable${5:+&search_path=$5}"; }

# start ИМЯ [ПЕРЕМЕННАЯ=значение…] — запустить сервис, журнал в $LOGS/ИМЯ.log
start() {
  local n=$1; shift
  local e=() m=25732
  case $n in
    identity) e=(HTTP_ADDR=:25701 GRPC_ADDR=:25711 ADMIN_EMAIL=admin@netfox.local ADMIN_PASSWORD=admin12345) ;;
    catalog) e=(HTTP_ADDR=:25702) ;;
    billing) e=(HTTP_ADDR=:25703 GRPC_ADDR=:25713) ;;
    playback) e=(HTTP_ADDR=:25704 BILLING_GRPC=localhost:25713 STREAM_KEY=kp-stream-key MEDIA_DIR=/tmp/orlova-kp/media) ;;
    shelf-command) e=(HTTP_ADDR=:25705 SHARDS=shard-a,shard-b "CATALOG_DATABASE_URL=$(dsn shelf_owner shelf_owner_local 25733 shelfcmd routing)"
        "SHARD_SHARD_A_DATABASE_URL=$(dsn shelf_owner shelf_owner_local 25735 shelfcmd shelf)" "SHARD_SHARD_A_APP_DATABASE_URL=$(dsn shelf_app shelf_app_local 25735 shelfcmd shelf)"
        "SHARD_SHARD_B_DATABASE_URL=$(dsn shelf_owner shelf_owner_local 25736 shelfcmd shelf)" "SHARD_SHARD_B_APP_DATABASE_URL=$(dsn shelf_app shelf_app_local 25736 shelfcmd shelf)") ;;
    shelf-query) e=(HTTP_ADDR=:25706 "PROJECTOR_DATABASE_URL=$(dsn shelf_projector shelf_projector_local 25734 shelfview shelf)" "DATABASE_URL=$(dsn shelf_reader shelf_reader_local 25734 shelfview shelf)") ;;
    gateway) e=(HTTP_ADDR=:25700 IDENTITY_GRPC=localhost:25711 IDENTITY_URL=http://localhost:25701 CATALOG_URL=http://localhost:25702 BILLING_URL=http://localhost:25703
        PLAYBACK_URL=http://localhost:25704 SHELF_COMMAND_URL=http://localhost:25705 SHELF_QUERY_URL=http://localhost:25706) ;;
  esac
  case $n in identity|catalog|billing|playback) e+=("DATABASE_URL=$(dsn "$n" "${n}_pw" $m plenka)" "APP_DATABASE_URL=$(dsn "${n}_app" "${n}_app_pw" $m plenka)") ;; esac
  env "${e[@]}" "$@" "$BIN/$n" >> "$LOGS/$n.log" 2>&1 &
  PIDS[$n]=$!
}
port() { case $1 in gateway) echo 25700;; identity) echo 25701;; catalog) echo 25702;; billing) echo 25703;; playback) echo 25704;; shelf-command) echo 25705;; shelf-query) echo 25706;; esac; }
probe() { curl -s -o /dev/null -w '%{http_code}' "http://127.0.0.1:$(port "$1")/$2"; }
ready() { local n; for n in "$@"; do for _ in $(seq 90); do [ "$(probe "$n" readyz)" = 200 ] && break; sleep 0.5; done; done; }
stop() { local n p; for n in "$@"; do p=${PIDS[$n]:-}; [ -z "$p" ] && continue; kill "$p" 2>/dev/null; wait "$p" 2>/dev/null; echo "$n: код выхода $?"; unset "PIDS[$n]"; done; }

# Пустые шарды: схема команд, барьеры, имя шарда; каталог топологии — в orlova-kp-cmd.
shards_init() {
  local s p pid
  for s in shard-a:25735 shard-b:25736; do
    p=${s#*:}; s=${s%:*}
    # миграции и права роли данных накатывает сам сервис команд в режиме одной базы
    env HTTP_ADDR=:25709 "DATABASE_URL=$(dsn shelf_owner shelf_owner_local "$p" shelfcmd shelf)" "APP_DATABASE_URL=$(dsn shelf_app shelf_app_local "$p" shelfcmd shelf)" \
      SHUTDOWN_DRAIN=0s "$BIN/shelf-command" >> "$LOGS/shards-init.log" 2>&1 &
    pid=$!
    for _ in $(seq 60); do [ "$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:25709/readyz)" = 200 ] && break; sleep 0.5; done
    kill $pid; wait $pid
    docker exec -i -e PGOPTIONS=--search_path=shelf "orlova-kp-$s" psql -q -v ON_ERROR_STOP=1 -U shelf_owner -d shelfcmd < <(cat "$ROOT"/services/shelf/migrations/shard/*.sql)
    sql "$s" "INSERT INTO shelf.local_shard_identity(shard_id) VALUES ('$s')" >/dev/null
  done
  sql cmd 'CREATE SCHEMA routing; GRANT USAGE ON SCHEMA routing TO shelf_owner' >/dev/null
  docker exec -i -e PGOPTIONS=--search_path=routing orlova-kp-cmd psql -q -v ON_ERROR_STOP=1 -U postgres -d shelfcmd < "$ROOT/services/shelf/migrations/routing/001_routing.sql"
  sql cmd 'GRANT SELECT ON ALL TABLES IN SCHEMA routing TO shelf_owner' >/dev/null
}

system_up() {
  build; infra_up; shards_init
  start identity; start catalog; start billing; ready identity catalog billing
  start playback; start shelf-command; start shelf-query; start gateway
  ready playback shelf-command shelf-query gateway
}
system_down() { stop "${!PIDS[@]}" >/dev/null; infra_down; }

# api КТО МЕТОД ПУТЬ [JSON] [опции curl…] — запрос через шлюз с cookie этого
# пользователя; печатает код, время и тело ответа.
api() {
  local who=$1 m=$2 path=$3 body=${4:-}; shift 3; [ $# -gt 0 ] && shift
  local a=(-sS -b "$JAR/$who" -c "$JAR/$who" -X "$m" -H 'X-Plenka-Client: kp' -H 'Content-Type: application/json' -w '\nHTTP %{http_code}, %{time_total} с')
  [ -n "$body" ] && a+=(--data "$body")
  curl "${a[@]}" "$@" "$GW$path" | awk '{l[NR]=$0} END {print l[NR]; for (i=1; i<NR; i++) if (l[i] != "") print l[i]}'
}
register() { api "$1" POST /api/auth/register "{\"email\":\"$1@netfox.local\",\"password\":\"parol-2026-$1\",\"display_name\":\"$1\",\"birth_date\":\"1990-01-01\"}" > "$JAR/$1.txt"; }
uid() { api "$1" GET /api/me | tail -n 1 | jq -r .id; }
seed() { (cd "$ROOT" && python3 scripts/seed.py "$GW" admin@netfox.local admin12345) > "$LOGS/seed.txt" 2>&1; }
film_id() { sql pg "SELECT id FROM catalog.titles WHERE name = '$1'"; }
bucket() { sql cmd "SELECT get_byte(sha256(uuid_send('$1'::uuid)), 7) % 128"; }
# place КТО — разместить зрителя: барьер на шарде его бакета, строка в каталоге, версия топологии +1
place() {
  local t b s
  t=$(uid "$1"); b=$(bucket "$t"); s=$(sql cmd "SELECT shard_id FROM routing.bucket_placements WHERE bucket_id = $b")
  sql "$s" "INSERT INTO shelf.tenant_fences(tenant_id, epoch, writable) VALUES ('$t', 1, true)" >/dev/null
  sql cmd "BEGIN; INSERT INTO routing.tenant_placements(tenant_id, bucket_id) VALUES ('$t', $b); UPDATE routing.topology_meta SET version = version + 1; COMMIT" >/dev/null
  echo "$1: бакет $b, $s, версия топологии $(sql cmd 'SELECT version FROM routing.topology_meta')"
}
# idle — доля простоя процессора за 5 с, 100 % — вся машина
idle() { local a b c d; read -r a b < <(awk '/^cpu /{print $2+$3+$4+$5+$6+$7+$8, $5+$6}' /proc/stat); sleep 5; read -r c d < <(awk '/^cpu /{print $2+$3+$4+$5+$6+$7+$8, $5+$6}' /proc/stat); echo $((100 * (d - b) / (c - a))); }
# quiet — перед замером ждать, пока стенд сам по себе простаивает (до 5 мин)
quiet() { local i n; for i in $(seq 100); do n=$(idle); [ "$n" -ge 90 ] && break; done; note "простой процессора за 5 с до замера: $n %"; }
stand_info() {
  note "стенд: $(nproc) CPU $(awk -F: '/model name/{print $2; exit}' /proc/cpuinfo | xargs), $(free -m | awk '/Mem/{print $2}') МБ памяти; $(go version | cut -d' ' -f3), PostgreSQL $(sql pg 'SHOW server_version'), Kafka 3.8.0; средняя загрузка перед опытом $(cut -d' ' -f1-3 /proc/loadavg)"
}
