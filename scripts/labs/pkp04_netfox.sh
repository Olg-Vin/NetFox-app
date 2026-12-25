#!/bin/bash
# ПКП-4 в NetFox: синхронный вызов playback → billing (gRPC Access.Check).
# Опыты а–в идут прямо в playback, без шлюза; опыт г и часть замера — через шлюз.
# (а) billing работает; (б) billing завис (SIGSTOP): бюджет 500 мс,
# breaker, кэш решений; (в) billing вернулся (SIGCONT): breaker закрывается;
# (г) 200 одновременных стартов через шлюз.
# Сырые выводы и журналы — docs/evidence/pkp04. Запуск из корня репозитория:
#   flock /tmp/zam-heavy.lock scripts/labs/pkp04_netfox.sh
source "$(dirname "$0")/netfox_lib.sh"
EV=$ROOT/docs/evidence/pkp04
mkdir -p "$EV"; rm -f "${EV:?}"/*.txt
cd "$ROOT"
ANN=0a000000-0000-4000-8000-0000000004a1
BOB=0a000000-0000-4000-8000-0000000004b2
trap stop_all EXIT

build_bins || exit 1
stand_up || { echo "stand failed"; exit 1; }

# ---------- стенд ----------
OUT=$EV/01-stand.txt
note "buy, film, psql_nf, group — функции из scripts/labs/netfox_lib.sh"
run "docker ps --filter name=orlova-nf- --format '{{.Names}} {{.Image}} {{.Ports}}'"
catalog_up "$EV/catalog.log.txt"; billing_up "$EV/billing.log.txt"
playback_up playback "$EV/playback.log.txt" 18083
ready $CATALOG && ready $BILLING && ready $PB || { echo "services not ready"; exit 1; }
run "for u in $CATALOG $BILLING $PB; do echo \"\$u \$(curl --noproxy '*' -s \$u/health/ready)\"; done"
FILM=$(film "Опыт ПКП-4" 199)
replicas "$FILM" || { echo "replica timeout"; exit 1; }
note "FILM=$FILM (фильм за 199 ₽, не в подписке), ANN=$ANN, BOB=$BOB"
run "psql_nf \"SELECT 'billing', status, price_kopecks FROM billing.title_replica WHERE id='\$FILM' UNION ALL SELECT 'playback', status, revision FROM playback.title_replica WHERE id='\$FILM'\""
run "buy \$ANN \$FILM; buy \$ANN \$FILM"

# ---------- (а) billing работает ----------
OUT=$EV/02-billing-up.txt
TA=$(date +%s)
run "scripts/labs/nf_play.py ann=\$ANN bob=\$BOB -- \$FILM"
run "grep '\"path\":\"/api/playback/start\"' \$EV/playback.log.txt | jq -r '[.time[11:23], .status, .ms] | @tsv'"

# ---------- (б) billing завис ----------
OUT=$EV/03-billing-hung.txt
BPID=${PIDS[billing]}
note "billing (pid $BPID) останавливаем сигналом SIGSTOP: порт открыт, вызов принят, ответа нет"
run "kill -STOP \$BPID; ps -o pid,stat,comm -p \$BPID"
run "scripts/labs/nf_play.py ann=\$ANN -- \$FILM"
run "scripts/labs/nf_play.py bob=\$BOB -- \$FILM 10"
run "scripts/labs/nf_play.py ann=\$ANN -- \$FILM"
run "grep '\"msg\":\"request failed\"' \$EV/playback.log.txt | jq -r '[.time[11:23], (.err | split(\": \") | .[-1])] | @tsv'"
note "ждём, пока решение для Ани станет несвежим: 5 мин 10 с после её первого старта"
run "while [ \$(date +%s) -lt \$((TA + 310)) ]; do sleep 5; done; date +%T"
run "scripts/labs/nf_play.py ann=\$ANN bob=\$BOB -- \$FILM"
run "grep '\"msg\":\"request failed\"' \$EV/playback.log.txt | tail -n 1 | jq -r '[.time[11:23], (.err | split(\": \") | .[-1])] | @tsv'"

# ---------- (в) billing вернулся ----------
OUT=$EV/04-billing-back.txt
run "kill -CONT \$BPID; ps -o pid,stat,comm -p \$BPID; date +%T"
run "UNTIL_NOT=503 scripts/labs/nf_play.py bob=\$BOB -- \$FILM 30 1"
run "buy \$BOB \$FILM"
run "scripts/labs/nf_play.py bob=\$BOB ann=\$ANN -- \$FILM"
run "grep -c '\"msg\":\"request failed\"' \$EV/playback.log.txt; grep '\"msg\":\"request failed\"' \$EV/playback.log.txt | jq -r '.err | split(\": \") | .[-1]' | sort | uniq -c"

# ---------- сколько стоит вызов, пока billing работает ----------
OUT=$EV/05-latency.txt
CAT=0a000000-0000-4000-8000-0000000004c3
identity_up "$EV/identity.log.txt"; ready $IDENTITY && gateway_up "$EV/gateway.log.txt" && ready $GW || { echo "gateway not ready"; exit 1; }
note "cat фильм не покупала: каждый старт — чтение тайтла и вызов billing. ann — решение из кэша: чтение тайтла и прогресса, запись истории, без billing"
run "scripts/labs/nf_load.py direct cat=$CAT \$FILM 1000"
run "scripts/labs/nf_load.py direct ann=\$ANN \$FILM 1000"
note "то же через шлюз: cookie, сессия из кэша шлюза, подпись, проксирование"
run "scripts/labs/nf_load.py gate gate0 \$FILM 250"

# ---------- (г) одновременные старты через шлюз ----------
OUT=$EV/06-gateway.txt
fails() { grep '"msg":"request failed"' "$EV/playback.log.txt" | tail -n +$((F0 + 1)) | jq -r '.err | split(": ") | .[-1]' | sort | uniq -c; }
mark() { F0=$(grep -c '"msg":"request failed"' "$EV/playback.log.txt"); }
note "billing работает"
run "scripts/labs/nf_load.py wave gate1 \$FILM 200"
sleep 1; mark
note "billing заморожен (SIGSTOP), breaker замкнут"
run "kill -STOP \$BPID; scripts/labs/nf_load.py wave gate2 \$FILM 200; fails"
mark
note "сразу после: breaker разомкнут"
run "scripts/labs/nf_load.py wave gate3 \$FILM 200; fails"
run "kill -CONT \$BPID; sleep 16; scripts/labs/nf_load.py wave gate4 \$FILM 200"

# ---------- тесты ----------
OUT=$EV/07-tests.txt
run "(cd services/playback && go test -race -count=1 -v ./internal/adapter/access/) | grep -v '^=== RUN'"
run "(cd kit && go test -race -count=1 -v ./resil/) | grep -v '^=== RUN'"
run "(cd services/gateway && go test -race -count=1 -v -run 'TestBulkhead|TestIdentityDown' ./internal/edge/) | grep -v '^=== RUN'"
echo done
