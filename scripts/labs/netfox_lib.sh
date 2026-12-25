# Общий стенд NetFox для опытов ПКП-4 и ПКП-5 (подключается через source).
#
# PostgreSQL и Kafka — в Docker (контейнеры orlova-nf-pg и orlova-nf-kafka,
# порты 35432 и 39092). Сервисы catalog, billing и playback — процессы на
# хосте, собранные из этого репозитория (репозиторий plenka) в $NF_BIN.
# Журналы сервисов пишутся в каталог опыта по ходу работы (*.log.txt).
#
# В сырой вывод (*.txt) попадает каждая команда со строкой «$ …» и её вывод.
set -u
ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
NF_BIN=${NF_BIN:-/tmp/nf/bin}
PG=orlova-nf-pg
KAFKA=orlova-nf-kafka
export INTERNAL_KEY=lab-internal-key
CATALOG=http://127.0.0.1:18081
BILLING=http://127.0.0.1:18082
PB=http://127.0.0.1:18083
export GW=http://127.0.0.1:18079
IDENTITY=http://127.0.0.1:18078
declare -A PIDS

# run «команда» — печатает «$ команда» и её вывод в текущий файл $OUT.
run() {
  echo "\$ $*" >> "$OUT"
  eval "$@" >> "$OUT" 2>&1
  echo >> "$OUT"
}
note() { echo "# $*" >> "$OUT"; }

psql_nf() { docker exec "$PG" psql -U postgres -d plenka -AtF' ' -c "$1"; }

build_bins() {
  mkdir -p "$NF_BIN"
  for s in catalog billing playback identity gateway; do
    (cd "$ROOT" && go build -o "$NF_BIN/$s" "./services/$s/cmd") || return 1
  done
}

stand_up() {
  docker rm -f "$PG" "$KAFKA" >/dev/null 2>&1
  docker run -d --name "$PG" -e POSTGRES_PASSWORD=postgres -e POSTGRES_DB=plenka -p 35432:5432 \
    -v "$ROOT/deploy/init.sql:/docker-entrypoint-initdb.d/01-init.sql:ro" \
    -v "$ROOT/deploy/test/init-test.sql:/docker-entrypoint-initdb.d/02-test.sql:ro" \
    postgres:16-alpine -c max_connections=300 -c log_lock_waits=on -c log_min_duration_statement=1000 >/dev/null
  docker run -d --name "$KAFKA" -p 39092:39092 \
    -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
    -e KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093,HOST://:39092 \
    -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092,HOST://localhost:39092 \
    -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT,HOST:PLAINTEXT \
    -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
    -e KAFKA_INTER_BROKER_LISTENER_NAME=PLAINTEXT -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
    -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 -e KAFKA_AUTO_CREATE_TOPICS_ENABLE=false \
    -e KAFKA_HEAP_OPTS="-Xmx512m -Xms256m" apache/kafka:3.8.0 >/dev/null
  for _ in $(seq 60); do
    docker exec "$PG" pg_isready -U postgres -d plenka >/dev/null 2>&1 &&
      docker exec "$KAFKA" /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list >/dev/null 2>&1 && return 0
    sleep 2
  done
  return 1
}

# svc имя лог [ENV=...] — запуск сервиса на хосте, журнал в файл.
svc() {
  local name=$1 log=$2; shift 2
  local bin=${name%%[0-9_]*}  # playback2, playback_crash → playback
  env "$@" "$NF_BIN/$bin" >> "$log" 2>&1 &
  PIDS[$name]=$!
}

catalog_up() {
  svc catalog "$1" HTTP_ADDR=:18081 KAFKA_BROKERS=localhost:39092 \
    DATABASE_URL="postgres://catalog:catalog_pw@localhost:35432/plenka?sslmode=disable" \
    APP_DATABASE_URL="postgres://catalog_app:catalog_app_pw@localhost:35432/plenka?sslmode=disable"
}
billing_up() {
  svc billing "$1" HTTP_ADDR=:18082 GRPC_ADDR=:18090 KAFKA_BROKERS=localhost:39092 \
    DATABASE_URL="postgres://billing:billing_pw@localhost:35432/plenka?sslmode=disable" \
    APP_DATABASE_URL="postgres://billing_app:billing_app_pw@localhost:35432/plenka?sslmode=disable"
}
# playback_up имя лог порт [ENV=...]
playback_up() {
  local name=$1 log=$2 port=$3; shift 3
  mkdir -p /tmp/nf/media
  svc "$name" "$log" HTTP_ADDR=:$port BILLING_GRPC=localhost:18090 KAFKA_BROKERS=localhost:39092 \
    STREAM_KEY=lab-stream-key MEDIA_DIR=/tmp/nf/media \
    DATABASE_URL="postgres://playback:playback_pw@localhost:35432/plenka?sslmode=disable" \
    APP_DATABASE_URL="postgres://playback_app:playback_app_pw@localhost:35432/plenka?sslmode=disable" "$@"
}

identity_up() {
  svc identity "$1" HTTP_ADDR=:18078 GRPC_ADDR=:18091 \
    DATABASE_URL="postgres://identity:identity_pw@localhost:35432/plenka?sslmode=disable" \
    APP_DATABASE_URL="postgres://identity_app:identity_app_pw@localhost:35432/plenka?sslmode=disable"
}
gateway_up() {
  svc gateway "$1" HTTP_ADDR=:18079 IDENTITY_GRPC=localhost:18091 IDENTITY_URL=$IDENTITY \
    CATALOG_URL=$CATALOG BILLING_URL=$BILLING PLAYBACK_URL=$PB
}

ready() { # ready URL — ждать /health/ready
  for _ in $(seq 60); do
    [ "$(curl --noproxy '*' -s -o /dev/null -w '%{http_code}' "$1/health/ready")" = 200 ] && return 0
    sleep 1
  done
  return 1
}

stop_all() {
  for p in "${PIDS[@]}"; do kill -CONT "$p" 2>/dev/null; kill "$p" 2>/dev/null; done
  wait 2>/dev/null
}

# film ИМЯ ЦЕНА_РУБ — создать и опубликовать фильм (не в подписке), печатает id.
film() {
  local js id rev
  js=$(PCURL_ROLE=admin "$ROOT/scripts/pcurl.py" 0a000000-0000-4000-8000-0000000000ad -H Content-Type:application/json \
    --data "{\"kind\":\"film\",\"name\":\"$1\",\"original_name\":\"$1\",\"year\":1925,\"age_rating\":0,\"genres\":[\"драма\"],\"duration_sec\":3600,\"in_subscription\":false,\"price_kopecks\":$(( $2 * 100 )),\"poster_hue\":10,\"description\":\"Немой фильм для опытов со стендом NetFox.\",\"media\":\"lab.mp4\"}" \
    "$CATALOG/api/admin/titles")
  id=$(jq -r .id <<< "$js"); rev=$(jq -r .revision <<< "$js")
  PCURL_ROLE=admin "$ROOT/scripts/pcurl.py" 0a000000-0000-4000-8000-0000000000ad -o /dev/null -H Content-Type:application/json \
    --data "{\"revision\":$rev}" "$CATALOG/api/admin/titles/$id/publish"
  echo "$id"
}

# replicas ID — ждать, пока фильм дойдёт до billing и playback (через Kafka).
replicas() {
  for _ in $(seq 60); do
    [ "$(psql_nf "SELECT (SELECT count(*) FROM billing.title_replica WHERE id='$1') + (SELECT count(*) FROM playback.title_replica WHERE id='$1')")" = 2 ] && return 0
    sleep 0.5
  done
  return 1
}

# buy ЗРИТЕЛЬ ФИЛЬМ — покупка через billing (карта 4242…): код HTTP и заказ.
buy() {
  local r
  r=$("$ROOT/scripts/pcurl.py" "$1" -w '\n%{http_code}' -H Content-Type:application/json -H "Idempotency-Key: buy-$1-$2" \
    --data "{\"kind\":\"purchase\",\"title_id\":\"$2\",\"card_number\":\"4242424242424242\"}" "$BILLING/api/billing/checkout")
  echo "$(tail -n 1 <<< "$r") $(head -n -1 <<< "$r" | jq -c '{id, kind, status, amount_kopecks}')"
}

group() { # group ИМЯ — смещения группы потребителей
  docker exec "$KAFKA" /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group "$1" 2>/dev/null |
    awk 'NF && $2 != "" {print $2, $3, $4, $5, $6}'
}
