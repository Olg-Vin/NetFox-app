#!/bin/bash
# Поиск прежней ошибки: 22.12.2026 первый возврат на новом стенде вернул 500
# (statement timeout, 57014, 4343 мс). Пять раз поднимаем стенд заново и делаем
# покупку и сразу возврат, 40 раз. PostgreSQL пишет в журнал запросы дольше 1 с
# и ожидание блокировок дольше 1 с.
#   flock /tmp/zam-heavy.lock scripts/labs/pkp05_refund500.sh
source "$(dirname "$0")/netfox_lib.sh"
EV=$ROOT/docs/evidence/pkp05/refund-500
mkdir -p "$EV"; rm -f "${EV:?}"/*.txt
cd "$ROOT"; trap stop_all EXIT
uid() { printf '0a000000-0000-4000-8000-%012d' "$1"; }
OUT=$EV/01-refund500.txt
build_bins || exit 1
for s in 1 2 3 4 5; do
  stand_up || exit 1
  catalog_up "$EV/catalog.log.txt"; billing_up "$EV/billing.log.txt"; playback_up playback "$EV/playback.log.txt" 18083
  ready $CATALOG && ready $BILLING && ready $PB || exit 1
  FILM=$(film "Возврат" 149); replicas "$FILM" || exit 1
  for i in $(seq 40); do
    U=$(uid $((s * 100 + i))); buy "$U" "$FILM" > /dev/null
    id=$(psql_nf "SELECT id FROM billing.orders WHERE user_id='$U'")
    PCURL_ROLE=admin scripts/pcurl.py 0a000000-0000-4000-8000-0000000000ad -o /dev/null -w '%{http_code} %{time_total}\n' \
      -H Content-Type:application/json --data '{"reason":"проверка"}' "$BILLING/api/billing/admin/orders/$id/refund"
  done > "$EV/stand$s.txt"
  echo "стенд $s: $(awk '{n[$1]++; ms = $2 * 1000; if (ms > m) m = ms; if (NR == 1) f = ms} END {for (c in n) printf "%d x %s, ", n[c], c; printf "первый %.0f мс, самый долгий %.0f мс", f, m}' "$EV/stand$s.txt"); запросов дольше 1 с и ожиданий блокировок в журнале PostgreSQL: $(docker logs $PG 2>&1 | grep -c 'duration:\|still waiting')" >> "$OUT"
  stop_all; PIDS=()
done
cat "$OUT"
