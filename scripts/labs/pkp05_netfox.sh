#!/bin/bash
# ПКП-5 в NetFox: поток фактов billing.orders.v1 (владелец — billing),
# потребитель — группа playback. Опыты: (а) отправка и обработка события,
# порядок по ключу; (б) падение потребителя после коммита в базу и до
# фиксации смещения; (в) ребаланс, лишняя копия без раздела, бэклог;
# (г) битая запись → .dlq. Сырые выводы и журналы — docs/evidence/pkp05.
#   flock /tmp/zam-heavy.lock scripts/labs/pkp05_netfox.sh
source "$(dirname "$0")/netfox_lib.sh"
EV=$ROOT/docs/evidence/pkp05
mkdir -p "$EV"; rm -f "${EV:?}"/*.txt
cd "$ROOT"
trap stop_all EXIT
uid() { printf '0a000000-0000-4000-8000-%012d' "$1"; }   # зритель по номеру
kcli() { docker exec -i "$KAFKA" /opt/kafka/bin/"$@"; }
members() { # участники группы: id (обрезан), число разделов, разделы topic(p)
  { kcli kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group "$1" --members --verbose 2>/dev/null |
      awk -v g="$1" '$1 == g {print "M", $2, $5}'
    kcli kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group "$1" 2>/dev/null |
      awk -v g="$1" '$1 == g && $7 != "-" {print "P", $7, $2 "(" $3 ")"}' | sort -k3; } |
    awk '$1 == "M" {n[$2] = $3; o[++k] = $2} $1 == "P" {a[$2] = a[$2] " " $3}
      END {for (i = 1; i <= k; i++) {c = o[i]; printf "%s… %s%s\n", substr(c, 1, 12), n[c], (a[c] == "" ? " -" : a[c])}}'
}
orders() { # записи billing.orders.v1: раздел, смещение, ключ, статус, время
  kcli kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic billing.orders.v1 --from-beginning \
    --timeout-ms 5000 --property print.partition=true --property print.offset=true --property print.key=true 2>/dev/null |
    while IFS=$'\t' read -r p o k v; do
      echo "$p $o key=${k#Key:} $(jq -r '.data | @base64d | fromjson | "\(.status) \(.changed_at[11:23])"' <<< "$v" 2>/dev/null)"
    done | sort -t: -k2,2n -k3,3n
}
lag_sum() { group "$1" | awk 'NR > 1 && $5 ~ /^[0-9]+$/ {s += $5} END {print s + 0}'; }
drain() { # drain ПРЕФИКС N — ждать N завершённых заказов в ленте playback
  until [ "$(psql_nf "SELECT count(*) FROM playback.order_feed WHERE status='completed' AND user_id::text LIKE '$1%'")" = "$2" ]; do sleep 0.2; done
}
span() { # span ПРЕФИКС T0 — событий применено; первое и последнее через … с после T0; от первого до последнего, с
  psql_nf "SELECT count(*), extract(epoch FROM min(i.handled_at) - to_timestamp($2))::numeric(6,3), extract(epoch FROM max(i.handled_at) - to_timestamp($2))::numeric(6,3),
    extract(epoch FROM max(i.handled_at) - min(i.handled_at))::numeric(6,3) FROM playback.inbox i JOIN billing.outbox o USING (event_id)
    JOIN billing.orders b ON b.id::text = o.aggregate_id WHERE b.user_id::text LIKE '$1%'"
}
shares() { # сколько записей бэклога досталось каждой копии
  kcli kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group playback 2>/dev/null |
    awk '$2 == "billing.orders.v1" {s[$7] += $6} END {for (c in s) printf "%s%d", (n++ ? "+" : ""), s[c]}'
}
round() { # round НОМЕР КОПИЙ — заморозить копии, 300 покупок (600 событий), продолжить, замерить
  local pfx pids t0 i sh
  pfx=0a000000-0000-4000-8000-$(printf '%09d' "$1"); pids=${PIDS[playback]}; [ "$2" = 2 ] && pids+=" ${PIDS[playback2]}"
  kill -STOP $pids
  for i in $(seq 0 299); do buy "$pfx$(printf '%03d' "$i")" "$FILM"; done | grep -vc '^201' >> "$EV/05-errors.txt"
  sh=$(shares); t0=$(date +%s.%N); kill -CONT $pids
  drain "$pfx" 300
  echo "$1 $2 $sh $(span "$pfx" "$t0")"
}

build_bins || exit 1
stand_up || { echo "stand failed"; exit 1; }
catalog_up "$EV/catalog.log.txt"; billing_up "$EV/billing.log.txt"
playback_up playback "$EV/playback.log.txt" 18083
ready $CATALOG && ready $BILLING && ready $PB || { echo "services not ready"; exit 1; }
FILM=$(film "Опыт ПКП-5" 149)
replicas "$FILM" || { echo "replica timeout"; exit 1; }

# ---------- топики ----------
OUT=$EV/01-topics.txt
note "buy, film, psql_nf, group — функции из scripts/labs/netfox_lib.sh; kcli, members, orders, lag_sum, round — из pkp05_netfox.sh"
note "FILM=$FILM (фильм за 149 ₽)"
run "for t in catalog.titles.v1 billing.orders.v1; do kcli kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic \$t | tr -s '\\t ' ' '; done"
run "kcli kafka-configs.sh --bootstrap-server localhost:9092 --describe --all --entity-type topics --entity-name billing.orders.v1 | grep -o ' \\(retention.ms\\|retention.bytes\\|min.insync.replicas\\|cleanup.policy\\)=[^ ]*'"
run "kcli kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list | sort"
run "grep -n 'AllISRAcks\\|DisableAutoCommit\\|CommitRecords(' kit/bus/bus.go"

# ---------- (а) событие от billing до playback, порядок по ключу ----------
OUT=$EV/02-flow.txt
CARL=$(uid 501)
note "CARL=$CARL"
run "buy \$CARL \$FILM"
ORD=$(psql_nf "SELECT id FROM billing.orders WHERE user_id='$CARL'")
note "ORD=$ORD (заказ Карла)"
sleep 2
run "psql_nf \"SELECT aggregate_version, event_type, created_at::time(3), sent_at::time(3) FROM billing.outbox WHERE aggregate_id='\$ORD' ORDER BY seq\""
for i in 502 503 504 505 506; do buy "$(uid $i)" "$FILM" >/dev/null; done
sleep 3
note "ещё пять зрителей купили фильм: 0a000000-0000-4000-8000-000000000502 … 506"
run "orders"
run "psql_nf \"SELECT status, revision FROM playback.order_feed WHERE order_id='\$ORD'\"; psql_nf \"SELECT count(*) AS inbox_rows FROM playback.inbox i JOIN billing.outbox o USING (event_id) WHERE o.aggregate_id='\$ORD'\""
run "group playback"

# ---------- (б) падение потребителя после коммита в базу ----------
OUT=$EV/03-crash.txt
DINA=$(uid 507)
note "DINA=$DINA"
run "kill \${PIDS[playback]}; wait \${PIDS[playback]}; echo \"playback stopped: \$?\""
playback_up playback_crash "$EV/playback-crash.log.txt" 18083 CRASH_AFTER_DB_COMMIT=1
ready $PB
note "playback запущен с CRASH_AFTER_DB_COMMIT=1, журнал playback-crash.log.txt"
run "buy \$DINA \$FILM"
run "wait \${PIDS[playback_crash]}; echo \"exit code: \$?\""
run "grep CRASH \$EV/playback-crash.log.txt | jq -c '{time: .time[11:23], msg, topic, partition, offset}'"
DORD=$(psql_nf "SELECT id FROM billing.orders WHERE user_id='$DINA'")
note "DORD=$DORD (заказ Дины)"
run "group playback"
run "psql_nf \"SELECT o.aggregate_version AS ver, i.handled_at::time(3) FROM playback.inbox i JOIN billing.outbox o USING (event_id) WHERE o.aggregate_id='\$DORD' ORDER BY 1\"; psql_nf \"SELECT status, revision FROM playback.order_feed WHERE order_id='\$DORD'\""
playback_up playback "$EV/playback.log.txt" 18083
ready $PB
note "playback запущен обычным образом в $(date +%T)"
run "members playback"
run "for i in \$(seq 30); do [ \"\$(lag_sum playback)\" = 0 ] && break; sleep 1; done; date +%T; group playback"
run "psql_nf \"SELECT o.aggregate_version AS ver, i.handled_at::time(3) FROM playback.inbox i JOIN billing.outbox o USING (event_id) WHERE o.aggregate_id='\$DORD' ORDER BY 1\"; psql_nf \"SELECT count(*), max(status), max(revision) FROM playback.order_feed WHERE order_id='\$DORD'\""

# ---------- (в) ребаланс, лишняя копия ----------
OUT=$EV/04-rebalance.txt
note "участник (id обрезан), число разделов, разделы"
run "members playback"
playback_up playback2 "$EV/playback2.log.txt" 18084
ready http://127.0.0.1:18084; sleep 8
note "запущена вторая копия playback (порт 18084)"
run "members playback"
for n in 3 4 5 6 7; do playback_up playback$n "$EV/playback$n.log.txt" 1808$((n + 2)); ready http://127.0.0.1:1808$((n + 2)); done; sleep 10
note "запущены копии 3–7 (порты 18085–18089): семь участников на шесть разделов (два топика по три)"
run "members playback"
for n in 3 4 5 6 7; do kill "${PIDS[playback$n]}"; done; sleep 10
note "копии 3–7 остановлены"
run "members playback"

# ---------- (в) бэклог ----------
# Копии замораживаем SIGSTOP на время 300 покупок (около 20 с, меньше срока
# сессии 45 с) и продолжаем SIGCONT: ребаланса нет, замер — чистый разбор.
# Варианты чередуются: 1, 2, 1, 2 … копии, по пять прогонов.
OUT=$EV/05-backlog.txt
note "round НОМЕР КОПИЙ: бэклог 600 событий. Колонки: прогон, копий, записей у каждой копии, событий, первое и последнее применены через … с после SIGCONT, от первого до последнего, с"
for r in 11 12 13 14 15; do
  kill "${PIDS[playback2]}"; wait "${PIDS[playback2]}"; sleep 5
  run "round ${r} 1 | tee -a \$EV/05-rounds.txt"
  playback_up playback2 "$EV/playback2.log.txt" 18084; ready http://127.0.0.1:18084; sleep 8
  run "round $((r + 10)) 2 | tee -a \$EV/05-rounds.txt"
done
note "среднее (мин–макс) по пяти прогонам: последнее событие от SIGCONT; от первого до последнего"
run "awk '{k = \$2; l = \$6; s = \$7; n[k]++; L[k] += l; S[k] += s; if (n[k] == 1 || l < a[k]) a[k] = l; if (l > b[k]) b[k] = l; if (n[k] == 1 || s < c[k]) c[k] = s; if (s > d[k]) d[k] = s} END {for (k = 1; k <= 2; k++) printf \"копий %d, прогонов %d: %.2f (%.2f–%.2f) с; %.2f (%.2f–%.2f) с\\n\", k, n[k], L[k] / n[k], a[k], b[k], S[k] / n[k], c[k], d[k]}' \$EV/05-rounds.txt"
run "sort \$EV/05-errors.txt | uniq -c"

# ---------- (г) битая запись → .dlq ----------
OUT=$EV/06-dlq.txt
BAD=$(printf '{"order_id":"not-a-uuid","user_id":"%s","kind":"purchase","status":"completed"}' "$(uid 901)" | base64 -w0)
note "две записи кладём в billing.orders.v1 руками: не JSON и конверт с order_id не-UUID"
run "echo 'bad-1|{не json' | kcli kafka-console-producer.sh --bootstrap-server localhost:9092 --topic billing.orders.v1 --property parse.key=true --property key.separator='|'"
run "echo \"bad-2|{\\\"id\\\":\\\"0b0b0b0b-0000-4000-8000-000000000001\\\",\\\"type\\\":\\\"order.status_changed\\\",\\\"revision\\\":2,\\\"data\\\":\\\"\$BAD\\\"}\" | kcli kafka-console-producer.sh --bootstrap-server localhost:9092 --topic billing.orders.v1 --property parse.key=true --property key.separator='|'"
ERIN=$(uid 902)
note "ERIN=$ERIN — обычная покупка после битых записей"
run "buy \$ERIN \$FILM"
sleep 4
run "grep -h '\"msg\":\"event to DLQ\"' \$EV/playback.log.txt \$EV/playback2.log.txt | jq -c '{time: .time[11:23], topic, offset, err}'"
run "kcli kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic billing.orders.v1.dlq --from-beginning --timeout-ms 5000 --property print.key=true --property print.headers=true --property print.partition=true 2>/dev/null | cut -c1-230"
run "psql_nf \"SELECT status FROM playback.order_feed WHERE user_id='\$ERIN'\"; group playback"

# ---------- тесты kit/bus на этом же стенде ----------
OUT=$EV/07-tests.txt
run "(cd kit && TEST_KAFKA_BROKERS=localhost:39092 TEST_PG_DSN='postgres://plenka_test:plenka_test@localhost:35432/plenka_test?sslmode=disable' TEST_PG_APP_DSN='postgres://plenka_test_app:plenka_test_app@localhost:35432/plenka_test?sslmode=disable' go test -race -count=1 -v ./bus/ 2>&1) | grep -E '^(--- |ok|FAIL|PASS)'"
echo done
