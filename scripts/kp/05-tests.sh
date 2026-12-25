#!/bin/bash
# Все тесты с детектором гонок на настоящих PostgreSQL и Kafka, без кэша.
#   flock /tmp/zam-heavy.lock scripts/kp/05-tests.sh
source "$(dirname "$0")/lib.sh"
build; infra_up; shards_init
for s in shard-a shard-b; do docker exec "orlova-kp-$s" psql -q -U postgres -d shelfcmd -c 'CREATE DATABASE shardtest OWNER shelf_owner'; done
export TEST_KAFKA_BROKERS=localhost:25792
export TEST_PG_DSN=$(dsn plenka_test plenka_test 25732 plenka_test) TEST_PG_APP_DSN=$(dsn plenka_test_app plenka_test_app 25732 plenka_test)
export TEST_PG_ADMIN_DSN=$(dsn postgres postgres 25732 plenka)
export TEST_SHARD_A_DSN=$(dsn shelf_owner shelf_owner_local 25735 shardtest) TEST_SHARD_A_APP_DSN=$(dsn shelf_app shelf_app_local 25735 shardtest)
export TEST_SHARD_B_DSN=$(dsn shelf_owner shelf_owner_local 25736 shardtest) TEST_SHARD_B_APP_DSN=$(dsn shelf_app shelf_app_local 25736 shardtest)
tests() { # МОДУЛЬ [аргументы go test] — прогон с -race без кэша
  local m=$1; shift; (cd "$ROOT/$m" && go test -race -count=1 "$@" 2>&1 | grep -vE '^=== |no test files'); }
out 05a-all.txt; stand_info
for m in kit tools services/identity services/catalog services/billing services/playback services/gateway services/shelf; do
  run "(cd \$ROOT/$m && go vet ./... && echo 'vet: замечаний нет')"
  (cd "$ROOT/$m" && go test -race -count=1 -v ./... > "$WORK/t.txt" 2>&1)
  run "tests $m ./..."
  cp "$WORK/t.txt" "$LOGS/$(basename $m).v.txt"
done
note "второй прогон с -v: верхний уровень тестов"
run "for f in kit tools identity catalog billing playback gateway shelf; do echo \"\$f: PASS \$(grep -c '^--- PASS' $LOGS/\$f.v.txt), FAIL \$(grep -c '^--- FAIL' $LOGS/\$f.v.txt), SKIP \$(grep -c '^--- SKIP' $LOGS/\$f.v.txt)\"; done"
out 05b-domain.txt
run "tests services/billing -v -run 'TestOrder' ./internal/core"
run "tests tools -v ./archtest"
out 05c-write-skew.txt
run "tests services/billing -v -run TestPurchaseWriteSkewExperiment ."
run "tests services/billing -v -run 'TestConcurrentCheckoutWriteSkew|TestOutboxConflictUnderSameKey' ."
run "tests services/shelf -v -run TestPlannedLimitUnderConcurrency ."
out 05d-tenancy.txt
run "tests services/playback -v -run TestNegative ."
run "tests tools -v ./isolation"
out 05e-outbox.txt
run "tests services/billing -v -run TestOutbox ."
out 05f-delivery.txt
run "tests services/playback -v -run 'OrderFeed|ForeignUser' ."
run "tests kit -v -run 'Poison|CrashAfterCommitRereads|RepeatedDelivery|DeadlineExceeded|Silent' ./bus"
out 05g-shelf.txt
run "tests services/shelf -v -run 'AddItemIdempotency|MarkWatched|RollbackWhen|ProjectorInbox|QueryModels|ReadYourOwn|ReaderRole' ."
out 05h-sharding.txt
run "tests services/shelf -v -run 'Bucket|Validate|RouteTenant|ConcurrentRoute' ./internal/sharding"
run "tests services/shelf -v -run TestShard ."
run "tests services/shelf -v -run 'TestHung|TestStart|TestWrong' ."
out 05i-backlog.txt
run "tests kit -v -run 'Backlog|TestStop' ./outbox"
run "tests kit -v -run GrantApp ./pgkit"
infra_down
