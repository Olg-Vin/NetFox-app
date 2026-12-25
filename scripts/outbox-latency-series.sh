#!/bin/bash
# Серия замеров задержки публикации outbox (ПКП-6, вариант B): billing со
# встроенным ретранслятором в режимах опрос 50/250/1000 мс и NOTIFY, по три
# опыта cmd/outbox-latency на режим (20 покупок/с по HTTP, 30 с).
#   BIN=bin scripts/outbox-latency-series.sh > docs/evidence/pkp06/10-latency.txt
# Окружение billing (DATABASE_URL, APP_DATABASE_URL, INTERNAL_KEY, KAFKA_BROKERS,
# HTTP_ADDR=:28083, GRPC_ADDR=:28093) задаётся снаружи.
BIN=${BIN:-bin}
OWNER=${OWNER_DSN:-postgres://billing:billing_pw@localhost:25432/plenka6?sslmode=disable}
ADMIN=${ADMIN_DSN:-postgres://postgres:postgres@localhost:25432/plenka6?sslmode=disable}
echo "# стенд: billing (HTTP :28083), ретранслятор внутри процесса, PostgreSQL 16 + Kafka 3.8 в Docker; 20 покупок/с, 30 с; простой 20 с; $(date -u +%F)"
for mode in 50ms 250ms 1000ms notify; do
  poll=0; [ "$mode" != notify ] && poll=$mode
  OUTBOX_POLL=$poll "$BIN/billing" > billing-$mode.log 2>&1 &
  pid=$!
  until curl -s --noproxy '*' -o /dev/null localhost:28083/healthz; do sleep 1; done; sleep 2
  for run in 1 2 3; do
    "$BIN/outbox-latency" -label "$mode#$run" -rate 20 -duration 30s -idle 20s -dsn "$OWNER" -admin "$ADMIN"
  done
  kill -TERM $pid; wait $pid 2>/dev/null
done
echo done
