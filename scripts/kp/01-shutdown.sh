#!/bin/bash
# ПКП-1: проверка настроек при запуске, /livez и /readyz, остановка billing с
# активной покупкой. Медленный запрос — покупка картой 4000…0259: банк-симулятор
# списывает деньги и молчит, billing ждёт его CHARGE_TIMEOUT (3 с) и отвечает 202.
#   flock /tmp/zam-heavy.lock scripts/kp/01-shutdown.sh
source "$(dirname "$0")/lib.sh"
system_up; seed; register anna; register boris
FILM=$(film_id Метрополис)
slow() { api "$1" POST /api/billing/checkout "{\"kind\":\"purchase\",\"title_id\":\"$FILM\",\"card_number\":\"4000000000000259\"}" -H "Idempotency-Key: $2" --max-time 20; }
order() { sql pg "SELECT o.status, (SELECT count(*) FROM billing.paysim_charges c WHERE c.ref = o.id::text) || ' списание' FROM billing.orders o WHERE o.idem_key = '$1'"; }
journal() { grep -hE '"(draining|stopped|shutdown budget exhausted)"' "$LOGS/billing.log" | tail -n "$1" | jq -c '{time: .time[11:23], msg, active, grace, waited_ms} | del(..|nulls)'; tail -n 3 "$LOGS/billing.log" | grep '^billing:'; }

out 01a-config.txt; stand_info
note "ожидание: сервис не запускается, код выхода 1, в тексте — имя переменной и причина"
for v in 0s -5s 10 2m; do
  run "SHUTDOWN_TIMEOUT=$v $BIN/billing; echo \"код выхода \$?\""
done
run "DATABASE_URL= INTERNAL_KEY= SHUTDOWN_TIMEOUT=скоро $BIN/billing; echo \"код выхода \$?\""

out 01b-probes.txt; stand_info
note "ожидание: без базы /livez остаётся 200, /readyz становится 503; после возврата базы /readyz снова 200 без перезапуска сервиса"
run "echo \"livez \$(probe billing livez), readyz \$(probe billing readyz)\""
run "docker stop orlova-kp-pg"
run "echo \"livez \$(probe billing livez), readyz \$(probe billing readyz)\"; curl -s http://127.0.0.1:25703/readyz"
run "docker start orlova-kp-pg; for i in \$(seq 20); do sleep 1; r=\$(probe billing readyz); echo \"+\$i с: livez \$(probe billing livez), readyz \$r\"; [ \$r = 200 ] && break; done"

timeline() { # состояние проб раз в 0,5 с, пока процесс жив
  local p=$1 t0; t0=$(date +%s%N)
  while kill -0 "$p" 2>/dev/null; do
    echo "+$(( ($(date +%s%N) - t0) / 1000000 )) мс: livez $(probe billing livez), readyz $(probe billing readyz)"; sleep 0.5
  done
}
experiment() { # ЗРИТЕЛЬ КЛЮЧ
  local p=${PIDS[billing]} t0
  slow "$1" "$2" > "$WORK/answer.txt" 2>&1 & local c=$!
  sleep 0.5
  echo "запрос отправлен 0,5 с назад; $(date +%T.%3N) SIGTERM"
  t0=$(date +%s%N); kill "$p"; timeline "$p" & local w=$!
  wait "$p"; local code=$?
  echo "процесс вышел через $(( ($(date +%s%N) - t0) / 1000000 )) мс, код выхода $code"
  wait $c; wait $w; echo "ответ клиенту: $(head -c 400 "$WORK/answer.txt" | tr '\n' ' ')"
}

out 01c-stop-enough.txt; stand_info
note "расчёт: к SIGTERM от запроса осталось 2,5 с. Пауза 2 с, затем до 10 с ожидания: хватает"
note "ожидание: клиент получает 202, код выхода 0, всего около 2,5 с; в паузе /livez 200, /readyz 503"
stop billing >/dev/null; start billing SHUTDOWN_DRAIN=2s SHUTDOWN_TIMEOUT=10s; ready billing
run "experiment anna kp-stop-enough-1"
run "journal 2"

out 01d-stop-short.txt; stand_info
note "расчёт: осталось 2,5 с, пауза 0, ожидание 1 с: не хватает 1,5 с"
note "ожидание: код выхода 1 через 1 с, клиент получает 503 от шлюза, заказ остаётся в charging; после запуска сверка находит списание и доводит заказ до completed, списание одно"
start billing SHUTDOWN_DRAIN=0s SHUTDOWN_TIMEOUT=1s; ready billing
run "experiment boris kp-stop-short-1"
run "journal 2"
run "order kp-stop-short-1"
start billing; ready billing
run "for i in \$(seq 25); do s=\$(order kp-stop-short-1); echo \"+\$i с: \$s\"; [[ \$s == completed* ]] && break; sleep 1; done"
run "slow boris kp-stop-short-1"
run "order kp-stop-short-1"
system_down
