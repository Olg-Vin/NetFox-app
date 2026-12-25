#!/bin/bash
# ПКП-5 в NetFox: возврат денег при двух копиях playback. Кэш решений о доступе
# лежит в памяти каждой копии; проверяем, на каких копиях возврат закрывает фильм.
#   flock /tmp/zam-heavy.lock scripts/labs/pkp05_refund.sh КАТАЛОГ
# КАТАЛОГ — подкаталог docs/evidence/pkp05 (refund-before — код до правки,
# refund-after — после). NF_BIN задаёт готовые бинарники, SKIP_BUILD=1 — не собирать.
source "$(dirname "$0")/netfox_lib.sh"
EV=$ROOT/docs/evidence/pkp05/${1:?каталог}
mkdir -p "$EV"; rm -f "${EV:?}"/*.txt
cd "$ROOT"
trap 'docker unpause $KAFKA >/dev/null 2>&1; stop_all' EXIT
PB2=http://127.0.0.1:18084
uid() { printf '0a000000-0000-4000-8000-%012d' "$1"; }
kcli() { docker exec -i "$KAFKA" /opt/kafka/bin/"$@"; }
refund() { # refund ЗРИТЕЛЬ — возврат администратором: код HTTP, статус заказа
  local id; id=$(psql_nf "SELECT id FROM billing.orders WHERE user_id='$1'")
  PCURL_ROLE=admin scripts/pcurl.py 0a000000-0000-4000-8000-0000000000ad -w ' %{http_code}' -H Content-Type:application/json \
    --data '{"reason":"опыт ПКП-5"}' "$BILLING/api/billing/admin/orders/$id/refund" | sed 's/.*"status":"\([a-z]*\)".*} *\([0-9]*\)$/\2 \1/;s/.*\n//' | tr -d '\n'; echo
}
feed() { psql_nf "SELECT status, revision FROM playback.order_feed WHERE user_id='$1'"; }
starts() { # старт просмотра на обеих копиях
  echo -n "копия 1: "; PB=$PB scripts/labs/nf_play.py "$1=$2" -- "$FILM"
  echo -n "копия 2: "; PB=$PB2 scripts/labs/nf_play.py "$1=$2" -- "$FILM"
}

[ -n "${SKIP_BUILD:-}" ] || build_bins || exit 1
stand_up || { echo "stand failed"; exit 1; }
catalog_up "$EV/catalog.log.txt"; billing_up "$EV/billing.log.txt"
playback_up playback "$EV/playback.log.txt" 18083; ready $PB
playback_up playback2 "$EV/playback2.log.txt" 18084; ready $PB2
ready $CATALOG && ready $BILLING || { echo "services not ready"; exit 1; }
FILM=$(film "Опыт с возвратом" 149); replicas "$FILM" || exit 1
sleep 8

OUT=$EV/01-refund.txt
note "код: $(git rev-parse --short HEAD)$([ -n "$(git status --porcelain services kit contracts)" ] && echo ' + правка в рабочей копии'); две копии playback, порты 18083 и 18084"
for n in 1 2 3 4; do
  U=$(uid $((520 + n)))
  note "зритель $n: U=$U"
  run "buy \$U \$FILM | cut -c1-3; starts v$n \$U"
  run "refund \$U; for i in \$(seq 50); do [ \"\$(feed \$U)\" = 'refunded 4' ] && break; sleep 0.1; done; feed \$U; sleep 3; starts v$n \$U"
done

OUT=$EV/02-order.txt
run "kcli kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic billing.orders.v1 --from-beginning --timeout-ms 5000 --property print.partition=true --property print.offset=true --property print.key=true 2>/dev/null | while IFS=\$'\\t' read -r p o k v; do echo \"\$p \$o \${k:0:8} \$(jq -r '.data | @base64d | fromjson | .status' <<< \"\$v\")\"; done | sort -t: -k2,2n -k3,3n"

OUT=$EV/03-kafka-gap.txt
U=$(uid 530)
note "Kafka недоступна (docker pause), возврат проходит в billing, событие ждёт в outbox. U=$U"
run "buy \$U \$FILM | cut -c1-3; starts gap \$U"
run "docker pause $KAFKA; refund \$U; sleep 3; starts gap \$U"
run "docker unpause $KAFKA; for i in \$(seq 300); do [ \"\$(feed \$U)\" = 'refunded 4' ] && break; sleep 0.2; done; feed \$U; sleep 3; starts gap \$U"
docker logs $PG > "$EV/postgres.log.txt" 2>&1
echo done
