#!/usr/bin/env python3
"""Старт просмотра в playback от имени зрителей (ПКП-4, NetFox).

    scripts/labs/nf_play.py ИМЯ=id_зрителя ... -- id_фильма [повторов] [пауза_с]

Каждый вызов — POST /api/playback/start с подписанными заголовками личности,
как их ставит gateway. Строка вывода: время, имя, код HTTP, via или code из
ответа, сколько миллисекунд ждал клиент. Адрес playback — PB (по умолчанию
http://127.0.0.1:18083), ключ подписи — INTERNAL_KEY. UNTIL_NOT=503 — повторять,
пока код равен 503, и остановиться на первом другом.
"""
import hashlib
import hmac
import json
import os
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime

args = sys.argv[1:]
sep = args.index('--')
users = [a.split('=', 1) for a in args[:sep]]
rest = args[sep + 1:]
title = rest[0]
repeat = int(rest[1]) if len(rest) > 1 else 1
pause = float(rest[2]) if len(rest) > 2 else 0
base = os.environ.get('PB', 'http://127.0.0.1:18083')
key = os.environ.get('INTERNAL_KEY', 'lab-internal-key').encode()
path = '/api/playback/start'
opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

for i in range(repeat):
    for name, uid in users:
        ts = str(int(time.time()))
        sig = hmac.new(key, '\n'.join(['POST', path, uid, 'viewer', '0', ts]).encode(), hashlib.sha256).hexdigest()
        req = urllib.request.Request(base + path, data=json.dumps({'title_id': title}).encode(), method='POST', headers={
            'Content-Type': 'application/json', 'X-Plenka-User': uid, 'X-Plenka-Role': 'viewer',
            'X-Plenka-Birth': '0', 'X-Plenka-Ts': ts, 'X-Plenka-Sig': sig})
        at = datetime.now().strftime('%H:%M:%S.%f')[:-3]
        t0 = time.monotonic()
        try:
            with opener.open(req, timeout=10) as r:
                code, body = r.status, json.load(r)
        except urllib.error.HTTPError as e:
            code, body = e.code, json.load(e)
        ms = (time.monotonic() - t0) * 1000
        what = 'via=' + body['via'] if code == 200 else 'code=' + body.get('code', '?')
        print('%s %-4s %d %-26s %4.0f ms' % (at, name, code, what, ms), flush=True)
        if os.environ.get('UNTIL_NOT') and code != int(os.environ['UNTIL_NOT']):
            sys.exit(0)
    if pause and i < repeat - 1:
        time.sleep(pause)
