#!/bin/bash
# Проверка stand.sh: чистая копия репозитория, одна команда, вся система с
# «Полками» отвечает, Ctrl+C всё убирает.
#   flock /tmp/zam-heavy.lock scripts/kp/07-stand.sh
R=$(cd "$(dirname "$0")/../.." && pwd); OUT=$R/docs/evidence/kp/07-stand.txt
D=$(mktemp -d /tmp/netfox-clean.XXXXXX); L=$D/stand.log; J=$D/cookie
export NO_PROXY="${NO_PROXY:-},127.0.0.1,localhost"
run() { echo "\$ $*" >> "$OUT"; eval "$@" >> "$OUT" 2>&1; echo >> "$OUT"; }
UI=http://localhost:25780
req() { curl --noproxy '*' -sS -b "$J" -c "$J" -H 'X-Plenka-Client: web' -H 'Content-Type: application/json' -w '\nHTTP %{http_code}\n' "$@" | cut -c1-230; }
echo "# снято $(date '+%d.%m.%Y %T'), коммит $(git -C "$R" rev-parse --short HEAD), чистая копия репозитория" > "$OUT"
run "git clone -q $R $D/plenka && ls $D/plenka/frontend | grep -c -E 'dist|node_modules'"
# своя группа процессов и обычная реакция на SIGINT — как у команды в терминале
python3 -c 'import os,signal,sys; os.setsid(); signal.signal(signal.SIGINT, signal.SIG_DFL); os.execv(sys.argv[1], sys.argv[1:])' "$D/plenka/scripts/kp/stand.sh" > "$L" 2>&1 & P=$!
s=$(date +%s); for _ in $(seq 280); do grep -q 'Ctrl+C' "$L" && break; kill -0 $P 2>/dev/null || break; sleep 2; done
echo "# scripts/kp/stand.sh поднял систему за $(($(date +%s) - s)) с, вместе со сборкой" >> "$OUT"
run "sed -n '/^сервисы/,\$p' $L"
run "req $UI/ | grep -o '<title>.*</title>'"
run "req -X POST $UI/api/auth/login -d '{\"email\":\"anna@netfox.local\",\"password\":\"parol-2026-anna\"}'"
F=$(req "$UI/api/titles?limit=50" >/dev/null; curl --noproxy '*' -s -b "$J" "$UI/api/titles?limit=50" | jq -r '.items[] | select(.name == "Метрополис") | .id')
run "curl --noproxy '*' -s -b $J '$UI/api/titles?limit=50' | jq '.items | length'"
run "req -X POST $UI/api/billing/checkout -H 'Idempotency-Key: stand-buy-1' -d '{\"kind\":\"purchase\",\"title_id\":\"$F\",\"card_number\":\"4242424242424242\"}'"
run "req -X POST $UI/api/playback/start -d '{\"title_id\":\"$F\"}'"
S=11111111-0000-4000-8000-0000000000aa; I=22222222-0000-4000-8000-0000000000aa
run "req -X POST $UI/api/shelf/v1/shelves -H 'Idempotency-Key: stand-shelf-1' -d '{\"shelf_id\":\"$S\",\"name\":\"На вечер\",\"max_planned\":5}'"
run "req -X POST $UI/api/shelf/v1/shelves/$S/items -H 'Idempotency-Key: stand-item-1' -d '{\"item_id\":\"$I\",\"title_id\":\"$F\",\"title_name\":\"Метрополис\"}'"
run "sleep 2; req '$UI/api/shelf/v1/items/$I?min_version=1'"
run "req -X POST $UI/api/auth/register -d '{\"email\":\"new@netfox.local\",\"password\":\"parol-2026-new\",\"display_name\":\"new\",\"birth_date\":\"1990-01-01\"}' | tail -n 1; $D/plenka/scripts/kp/stand.sh place new@netfox.local"
run "kill -INT -$P; wait $P; docker ps -a --format '{{.Names}}' | grep -c orlova-kp-; for p in 25700 25703 25780; do curl --noproxy '*' -s -o /dev/null -w \"порт \$p: %{http_code}\\n\" http://127.0.0.1:\$p/; done"
