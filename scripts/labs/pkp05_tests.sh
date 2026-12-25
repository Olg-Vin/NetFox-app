#!/bin/bash
# ПКП-5: тесты сброса кэша решений при возврате (playback) и задержка ленты по
# данным, оставшимся в базе стенда после pkp05_netfox.sh. Опыты не повторяет:
# контейнеры orlova-nf-pg и orlova-nf-kafka должны быть запущены.
#   flock /tmp/zam-heavy.lock scripts/labs/pkp05_tests.sh
source "$(dirname "$0")/netfox_lib.sh"
EV=$ROOT/docs/evidence/pkp05
cd "$ROOT"
export TEST_KAFKA_BROKERS=localhost:39092
export TEST_PG_DSN='postgres://plenka_test:plenka_test@localhost:35432/plenka_test?sslmode=disable'
export TEST_PG_APP_DSN='postgres://plenka_test_app:plenka_test_app@localhost:35432/plenka_test?sslmode=disable'
OUT=$EV/08-playback-tests.txt; : > "$OUT"
run "date '+%F %T'"
run "cd services/playback && go test -race -count=1 -v -run 'TestRefundClosesTitleOnEveryCopy|TestForgetDuringCheck' . ./internal/adapter/access/ | grep -v '^=== RUN'; cd ../.."
OUT=$EV/09-feed-delay.txt; : > "$OUT"
note "база стенда после опытов pkp05_netfox.sh; снято $(date '+%F %T'). Заказы опыта а: зрители 501–506"
run "psql_nf \"SELECT left(o.aggregate_id::text, 8), o.aggregate_version, o.created_at::time(3), o.sent_at::time(3), i.handled_at::time(3), round(extract(epoch FROM i.handled_at - o.created_at) * 1000) || ' мс' FROM billing.outbox o JOIN playback.inbox i USING (event_id) JOIN billing.orders b ON b.id::text = o.aggregate_id::text WHERE right(b.user_id::text, 12)::bigint BETWEEN 501 AND 506 ORDER BY o.seq\""
