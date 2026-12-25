#!/bin/bash
# Вся система NetFox для показа: пять баз, Kafka, шесть сервисов, шлюз и
# интерфейс. Каталог наполнен, зритель anna размещён на шарде. Работает, пока
# не нажать Ctrl+C, затем всё убирает за собой. UI_DIST — сборка интерфейса из
# репозитория netfox-front; без неё берётся прежний интерфейс из frontend.
#   scripts/kp/stand.sh             — поднять
#   scripts/kp/stand.sh place ПОЧТА — разместить нового зрителя (из второго терминала)
F=$(cd "$(dirname "$0")/../../frontend" && pwd)
[ "${1:-}" = place ] || [ -n "${UI_DIST:-}" ] || [ -d "$F/dist" ] || (cd "$F" && npm ci && npm run build) || exit 1
source "$(dirname "$0")/lib.sh"
if [ "${1:-}" = place ]; then
  uid() { sql pg "SELECT id FROM identity.accounts WHERE email = '$1'"; }
  [ -n "$(uid "${2:?почта}")" ] || { echo "нет зрителя $2" >&2; exit 1; }
  place "$2"; echo "команды «Полок» заработают через 10 с"; exit
fi
trap 'echo; echo "убираю стенд"; system_down; exit' INT TERM
system_up; seed; tail -n 1 "$LOGS/seed.txt"
node "$ROOT/scripts/kp/ui_proxy.mjs" 25780 "$GW" & PIDS[ui]=$!
register anna; place anna; sleep 11
cat <<T
сервисы: $(for n in identity catalog billing playback shelf-command shelf-query gateway; do printf '%s %s  ' "$n" "$(probe "$n" readyz)"; done)
интерфейс       http://localhost:25780
шлюз            $GW, «Полки» — $GW/api/shelf/v1
администратор   admin@netfox.local / admin12345
зритель         anna@netfox.local / parol-2026-anna
журналы         $LOGS
Ctrl+C — остановить и убрать
T
while :; do sleep 1; done
