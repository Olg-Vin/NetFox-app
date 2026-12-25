#!/bin/bash
# РХД-1: паспорт нагрузки. Весь путь через шлюз; 1, 8 и 32 потока, по три
# прогона, в файл идут все. Перед опытом залито 100 000 оплаченных заказов.
#   flock /tmp/zam-heavy.lock scripts/kp/03-workload.sh
source "$(dirname "$0")/lib.sh"
system_up; seed
PAID=$(film_id Метрополис); SUB=$(film_id Генерал)
L="$BIN/loadgen -base $GW -identity http://127.0.0.1:25701 -runs 3"
sql pg "WITH o AS (INSERT INTO billing.orders(id, user_id, kind, title_id, title_name, amount_kopecks, status, card_last4, idem_key, request_hash, created_at, updated_at)
  SELECT gen_random_uuid(), gen_random_uuid(), 'purchase', '$PAID', 'Метрополис', 19900, 'completed', '4242', 'fill-' || g, 'fill', now() - g * interval '20 seconds', now() - g * interval '20 seconds'
  FROM generate_series(1, 100000) g RETURNING *),
  p AS (INSERT INTO billing.purchases(user_id, title_id, order_id, purchased_at) SELECT user_id, title_id, id, created_at FROM o)
  INSERT INTO billing.paysim_charges(ref, amount_kopecks, card_last4, status, created_at) SELECT id::text, amount_kopecks, '4242', 'succeeded', created_at FROM o" >/dev/null
sql pg "VACUUM ANALYZE billing.orders, billing.purchases, billing.paysim_charges" >/dev/null
volume() { sql pg "SELECT 'заказов ' || (SELECT count(*) FROM billing.orders) || ', покупок ' || (SELECT count(*) FROM billing.purchases) || ', подписок ' || (SELECT count(*) FROM billing.subscriptions) || ', событий outbox ' || (SELECT count(*) FROM billing.outbox) || ', строк прогресса ' || (SELECT count(*) FROM playback.progress) || ', лента заказов ' || (SELECT count(*) FROM playback.order_feed) || ', аккаунтов ' || (SELECT count(*) FROM identity.accounts)"; }

out 03a-watch.txt; stand_info
note "пулы: playback 20, billing 15, identity и catalog 10; 200 зрителей с подпиской; запись/чтение 80/20"
run volume
quiet
for w in 1 8 32; do run "$L -mix watch -film $SUB -workers $w -requests 2000"; done
out 03b-checkout.txt; stand_info
note "каждая покупка — новый зритель, все покупают один фильм"
note "после серии ждём ленту и считаем задержку событий этой серии: от записи в outbox до отметки inbox в playback"
caught() { local i; for i in $(seq 120); do [ "$(sql pg "SELECT (SELECT count(*) FROM billing.outbox) - (SELECT count(*) FROM playback.inbox WHERE event_type = 'order.status_changed')")" = 0 ] && break; sleep 0.5; done; }
delay() { sql pg "SELECT 'событий ' || count(*) || ', в секунду ' || round(count(*) / extract(epoch FROM max(o.created_at) - min(o.created_at))) || '; задержка ленты, мс: p50 ' || round(1000 * percentile_disc(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM i.handled_at - o.created_at))) || ', p95 ' || round(1000 * percentile_disc(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM i.handled_at - o.created_at))) || ', макс ' || round(1000 * max(extract(epoch FROM i.handled_at - o.created_at))) FROM billing.outbox o JOIN playback.inbox i USING (event_id) WHERE o.seq > $1"; }
quiet
for w in 1 8 32; do
  SEQ=$(sql pg "SELECT coalesce(max(seq), 0) FROM billing.outbox")
  run "$L -mix checkout -paid $PAID -workers $w -requests 1000 -timeout 120s"
  run "caught; delay $SEQ"
done
run volume

out 03c-cpu.txt; stand_info
note "длинный прогон при 32 потоках; доля процессора по /proc от конца подготовки до конца прогона, 200 % — вся машина"
ticks() { local p s=0 t; for p in $(ps -eo pid=,comm= | awk -v n="$1" '$2 ~ n {print $1}'); do t=$(awk '{print $14 + $15}' "/proc/$p/stat" 2>/dev/null) && s=$((s + ${t:-0})); done; echo $s; }
cpu_total() { awk '/^cpu /{print $2+$3+$4+$5+$6+$7+$8, $5+$6}' /proc/stat; }
measure() {
  local names="postgres playback gateway loadgen java" n t0 i0 t1 i1 pid
  declare -A a b
  "$@" > "$WORK/m.txt" & pid=$!
  until grep -q 'подготовка закончена' "$WORK/m.txt" 2>/dev/null; do sleep 0.1; done
  read -r t0 i0 < <(cpu_total); for n in $names; do a[$n]=$(ticks "^$n"); done
  while kill -0 $pid 2>/dev/null; do # последняя отметка до выхода генератора
    for n in $names; do local v; v=$(ticks "^$n"); [ "$v" -gt 0 ] && b[$n]=$v; done
    kill -0 $pid 2>/dev/null && read -r t1 i1 < <(cpu_total); sleep 0.3
  done
  for n in $names; do awk -v n="$n" -v d=$((b[$n] - a[$n])) -v t=$((t1 - t0)) -v c="$(nproc)" 'BEGIN {printf "  %-9s %5.1f %%\n", n, 100 * c * d / t}'; done
  awk -v d=$((i1 - i0)) -v t=$((t1 - t0)) -v c="$(nproc)" 'BEGIN {printf "  простой   %5.1f %%\n", 100 * c * d / t}'
  grep -A 3 '^run=' "$WORK/m.txt"
}
quiet
run "measure $BIN/loadgen -base $GW -identity http://127.0.0.1:25701 -mix watch -film $SUB -workers 32 -requests 40000 -runs 1 -timeout 120s"

out 03d-explain.txt; stand_info
note "план чтения ленты «Продолжить» под ролью playback_app в контексте зрителя"
U=$(sql pg "SELECT user_id FROM playback.progress LIMIT 1")
run "docker exec -e PGPASSWORD=playback_app_pw orlova-kp-pg psql -h 127.0.0.1 -U playback_app -d plenka -qAt -c \"BEGIN; SELECT 'зритель ' || left(set_config('plenka.user_id', '$U', true), 8)\" -c \"EXPLAIN (ANALYZE, BUFFERS, COSTS OFF) SELECT p.title_id, p.position_sec, t.name FROM progress p JOIN title_replica t ON t.id = p.title_id WHERE p.user_id = '$U' ORDER BY p.updated_at DESC LIMIT 20\""

out 03e-invariants.txt; stand_info
check() { echo "$1: нарушений $(sql pg "$2")"; }
run volume
run "check 'покупка без завершённого заказа' \"SELECT count(*) FROM billing.purchases p LEFT JOIN billing.orders o ON o.id = p.order_id AND o.status = 'completed' WHERE o.id IS NULL\""
run "check 'завершённый заказ без списания' \"SELECT count(*) FROM billing.orders o LEFT JOIN billing.paysim_charges c ON c.ref = o.id::text AND c.status = 'succeeded' WHERE o.status = 'completed' AND c.ref IS NULL\""
run "check 'фильм оплачен дважды' \"SELECT count(*) FROM (SELECT 1 FROM billing.orders WHERE kind = 'purchase' AND status = 'completed' GROUP BY user_id, title_id HAVING count(*) > 1) x\""
run "check 'заказ завис дольше минуты' \"SELECT count(*) FROM billing.orders WHERE status IN ('charging', 'refunding') AND updated_at < now() - interval '1 minute'\""
run "check 'неотправленное событие' \"SELECT count(*) FROM billing.outbox WHERE sent_at IS NULL\""
run "check 'заказ с событием не дошёл до ленты' \"SELECT count(*) FROM (SELECT DISTINCT aggregate_id FROM billing.outbox) b LEFT JOIN playback.order_feed f ON f.order_id::text = b.aggregate_id WHERE f.order_id IS NULL\""
system_down
