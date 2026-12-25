#!/bin/bash
# Снимки интерфейса на стенде всей системы (UI_DIST — сборка интерфейса;
# для записки это dist репозитория netfox-front, без UI_DIST берётся frontend/dist).
#   flock /tmp/zam-heavy.lock scripts/kp/06-ui.sh
source "$(dirname "$0")/lib.sh"
system_up; seed
node "$ROOT/scripts/kp/ui_proxy.mjs" 25780 "$GW" & PIDS[ui]=$!
sleep 1
python3 "$ROOT/scripts/kp/ui_shots.py" http://127.0.0.1:25780 "$ROOT/docs/reports/kp/images"
system_down
