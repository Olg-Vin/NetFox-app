#!/usr/bin/env python3
"""Старты просмотра сериями (ПКП-4, NetFox).

    scripts/labs/nf_load.py direct ИМЯ=id_зрителя id_фильма N — N стартов подряд прямо в playback (PB)
    scripts/labs/nf_load.py gate ИМЯ id_фильма N              — регистрация зрителя и N стартов подряд через шлюз (GW)
    scripts/labs/nf_load.py wave ИМЯ id_фильма N              — то же, но N стартов одновременно

Вывод: сколько каких ответов и сколько ждал клиент (мин, p50, p95, макс, мс).
"""
import hashlib
import hmac
import http.client
import json
import os
import sys
import threading
import time
import uuid
from collections import defaultdict
from datetime import datetime
from urllib.parse import urlparse

mode, who, film, n = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4])
PATH = '/api/playback/start'
base = urlparse(os.environ.get('PB', 'http://127.0.0.1:18083') if mode == 'direct' else os.environ.get('GW', 'http://127.0.0.1:18079'))
headers = {'Content-Type': 'application/json', 'X-Plenka-Client': 'lab'}


def post(conn, path, body, h):
    conn.request('POST', path, json.dumps(body), h)
    r = conn.getresponse()
    return r.status, json.loads(r.read() or b'{}'), r.headers


if mode == 'direct':
    name, uid = who.split('=')

    def sign():
        ts = str(int(time.time()))
        mac = hmac.new(os.environ['INTERNAL_KEY'].encode(), '\n'.join(['POST', PATH, uid, 'viewer', '0', ts]).encode(), hashlib.sha256)
        return {**headers, 'X-Plenka-User': uid, 'X-Plenka-Role': 'viewer', 'X-Plenka-Birth': '0', 'X-Plenka-Ts': ts, 'X-Plenka-Sig': mac.hexdigest()}
else:
    name = who
    st, js, h = post(http.client.HTTPConnection(base.netloc, timeout=10), '/api/auth/register', {
        'email': '%s-%s@lab.local' % (who, uuid.uuid4().hex[:6]), 'password': 'lab-pass-2026', 'display_name': 'Зритель', 'birth_date': '1990-01-01'}, headers)
    assert st in (200, 201), (st, js)
    cookie = h['Set-Cookie'].split(';')[0]

    def sign():
        return {**headers, 'Cookie': cookie}

results, lock = [], threading.Lock()


def one(conn):
    t0 = time.monotonic()
    st, js, _ = post(conn, PATH, {'title_id': film}, sign())
    ms = (time.monotonic() - t0) * 1000
    with lock:
        results.append(('%d %s' % (st, 'via=' + js['via'] if st == 200 else js.get('code')), ms))


at = datetime.now().strftime('%H:%M:%S.%f')[:-3]
if mode == 'wave':
    gate = threading.Barrier(n)

    def run():
        conn = http.client.HTTPConnection(base.netloc, timeout=10)
        conn.connect()
        gate.wait()
        one(conn)
    threads = [threading.Thread(target=run) for _ in range(n)]
    [t.start() for t in threads]
    [t.join() for t in threads]
else:
    conn = http.client.HTTPConnection(base.netloc, timeout=10)
    for _ in range(n):
        one(conn)

groups = defaultdict(list)
for k, ms in results:
    groups[k].append(ms)
print('%s %s: %d стартов %s' % (at, name, n, 'одновременно' if mode == 'wave' else 'подряд'))
for k, v in sorted(groups.items()):
    v.sort()
    print('  %4d x %-26s мин %.1f  p50 %.1f  p95 %.1f  макс %.1f мс' % (len(v), k, v[0], v[len(v) // 2], v[min(len(v) - 1, int(len(v) * .95))], v[-1]))
