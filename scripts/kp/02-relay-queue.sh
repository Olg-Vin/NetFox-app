#!/bin/bash
# ПКП-3: фоновый участок — ретранслятор outbox в billing. Kafka замирает,
# зрители покупают, очередь растёт на диске; Kafka возвращается — очередь
# уходит. Глубину и возраст старшего события сервис пишет сам (OUTBOX_STATS).
#   flock /tmp/zam-heavy.lock scripts/kp/02-relay-queue.sh [stop]
# stop — только второй опыт: остановка billing с непустой очередью.
source "$(dirname "$0")/lib.sh"
system_up; seed
FILM=$(film_id Метрополис)
load() { "$BIN/loadgen" -base "$GW" -identity http://127.0.0.1:25701 -mix checkout -paid "$FILM" -workers 8 -requests "$1" -runs 1 -timeout 120s; }
stats() { grep -h '"outbox stats"' "$LOGS/billing.log" | jq -r '"\(.time[11:19])  в очереди \(.pending), старшему \(.oldest_age_ms) мс, попыток до \(.max_attempts), в карантине \(.quarantined)"'; }
rss() { echo "память billing: $(( $(ps -o rss= -p "${PIDS[billing]}") / 1024 )) МБ"; }
depth() { sql pg "SELECT count(*) FROM billing.outbox WHERE sent_at IS NULL"; }
totals() { sql pg "SELECT 'событий billing.outbox ' || (SELECT count(*) FROM billing.outbox) || ', неотправленных ' || (SELECT count(*) FROM billing.outbox WHERE sent_at IS NULL) || '; отметок inbox в playback ' || (SELECT count(*) FROM playback.inbox WHERE event_type = 'order.status_changed') || '; заказов в billing ' || (SELECT count(*) FROM billing.orders) || ', в ленте ' || (SELECT count(*) FROM playback.order_feed) || ', из них completed ' || (SELECT count(*) FROM playback.order_feed WHERE status = 'completed')"; }

leased() { sql pg "SELECT count(*) FROM billing.outbox WHERE sent_at IS NULL AND lease_until > clock_timestamp()"; }
settled() { # ждать, пока сверка доведёт заказы, которые остались в charging после 503
  local i; for i in $(seq 120); do [ "$(sql pg "SELECT count(*) FROM billing.orders WHERE status = 'charging'")" = 0 ] && break; sleep 0.5; done; echo "заказов в charging: $(sql pg "SELECT count(*) FROM billing.orders WHERE status = 'charging'")"; }

caught() { # ждать, пока лента догонит заказы
  local i; for i in $(seq 120); do [ "$(sql pg "SELECT (SELECT count(*) FROM billing.outbox) - (SELECT count(*) FROM playback.inbox WHERE event_type = 'order.status_changed')")" = 0 ] && break; sleep 0.5; done
  echo "лента догнала очередь через $((i / 2)) с"
}

if [ "${1:-}" != stop ]; then
out 02a-queue.txt; stand_info
note "ожидание: покупки проходят и без Kafka с той же задержкой; очередь растёт на 2 события с заказа; после возврата Kafka очередь уходит, порядок и число событий сходятся"
stop billing >/dev/null; start billing OUTBOX_STATS=1s; ready billing
note "первые покупки идут на пустой таблице заказов"
run "load 500"
run "settled; caught; totals; rss"
run "docker pause orlova-kp-kafka; date +%T"
run "load 500"
run "echo \"в очереди \$(depth)\"; rss"
run "load 500"
run "echo \"в очереди \$(depth)\"; rss"
run "sql pg \"SELECT 'строка outbox вместе с индексами: ' || pg_total_relation_size('billing.outbox') / (SELECT count(*) FROM billing.outbox) || ' байт'\""
run "docker unpause orlova-kp-kafka; date +%T.%3N"
run "for i in \$(seq 240); do n=\$(depth); [ \$((i % 4)) = 1 ] && echo \"\$(date +%T.%1N) в очереди \$n\"; [ \"\$n\" = 0 ] && break; sleep 0.25; done; echo \"\$(date +%T.%1N) в очереди \$n\""
run "caught; totals; rss"
run "stats | uniq -f 1 | tail -n 45"

fi

out 02b-stop-with-queue.txt; stand_info
note "ожидание: billing выходит, не дожидаясь пустой очереди; события остаются в таблице, аренда с них снята; после запуска уходят все сразу, повторы отсекает inbox"
run "docker pause orlova-kp-kafka"
run "load 200"
run "echo \"в очереди \$(depth), из них в аренде \$(leased)\""
run "s=\$(date +%s%N); stop billing; echo \"остановка заняла \$(( (\$(date +%s%N) - s) / 1000000 )) мс\""
run "echo \"в очереди \$(depth), из них в аренде \$(leased)\""
run "docker unpause orlova-kp-kafka; sleep 2; date +%T.%1N"
start billing OUTBOX_STATS=1s; ready billing
run "for i in \$(seq 240); do n=\$(depth); [ \$((i % 8)) = 1 ] && echo \"\$(date +%T.%1N) в очереди \$n, из них в аренде \$(leased)\"; [ \"\$n\" = 0 ] && break; sleep 0.25; done; echo \"\$(date +%T.%1N) в очереди \$n\""
run "caught; totals"
run "sql pg \"SELECT 'после запуска отправлено ' || count(*) || ' событий, от первого до последнего ' || round(extract(epoch FROM max(sent_at) - min(sent_at))::numeric, 1) || ' с' FROM billing.outbox WHERE sent_at > (SELECT max(created_at) FROM billing.outbox)\""
run "group playback"
system_down
