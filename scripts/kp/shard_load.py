"""Поток команд «Полок» через шлюз для опыта 08.

  prepare N          — завести N зрителей, печатает их id (cookie — в файл)
  flow СЕК A/С B/С   — A команд в секунду зрителям shard-a и B — зрителям shard-b
  retry              — повторить с теми же ключами команды, которые flow не довёл

Каждая команда — новая полка со своим Idempotency-Key. Зрители обходятся по
кругу, чтобы никто не упёрся в личный предел шлюза (300 запросов в минуту).
"""
import collections
import http.client
import json
import sys
import threading
import time
import uuid

STATE, cmd, args = sys.argv[1], sys.argv[2], sys.argv[3:]


def call(port, method, path, body, cookie=None, key=None):
    c = http.client.HTTPConnection('127.0.0.1', port, timeout=15)
    h = {'Content-Type': 'application/json', 'X-Plenka-Client': 'kp'}
    if cookie:
        h['Cookie'] = cookie
    if key:
        h['Idempotency-Key'] = key
    t = time.time()
    try:
        c.request(method, path, json.dumps(body), h)
        r = c.getresponse()
        raw = r.read()
        return r.status, raw, time.time() - t, r.getheader('Set-Cookie')
    except OSError as e:
        return 0, str(e).encode(), time.time() - t, None
    finally:
        c.close()


def shelf(cookie, sid, key):
    code, raw, dt, _ = call(25700, 'POST', '/api/shelf/v1/shelves', {'shelf_id': sid, 'name': 'Полка', 'max_planned': 5}, cookie, key)
    kind = ''
    if code != 201:
        try:
            kind = ' ' + json.loads(raw).get('code', '')
        except ValueError:
            kind = ' ' + raw.decode(errors='replace')[:40]
    return code, '%d%s' % (code, kind), dt


if cmd == 'prepare':
    # регистрация идёт прямо в identity: у шлюза предел 10 входов в минуту
    users = []
    for i in range(int(args[0])):
        code, raw, _, ck = call(25701, 'POST', '/api/auth/register', {'email': 'load%d@netfox.local' % i, 'password': 'parol-2026-load', 'display_name': 'load%d' % i, 'birth_date': '1990-01-01'})
        assert code in (200, 201), (code, raw)
        users.append({'id': json.loads(raw)['id'], 'cookie': ck.split(';')[0]})
    json.dump({'users': users, 'lost': []}, open(STATE, 'w'))
    print('\n'.join(u['id'] for u in users))
    sys.exit()

st = json.load(open(STATE))
if cmd == 'shards':  # строки «id шард» на входе
    where = dict(l.split() for l in sys.stdin if l.strip())
    for u in st['users']:
        u['shard'] = where[u['id']]
    json.dump(st, open(STATE, 'w'))
    print('зрителей:', dict(sorted(collections.Counter(where.values()).items())))
elif cmd == 'flow':
    sec, rates = float(args[0]), {'shard-a': float(args[1]), 'shard-b': float(args[2])}
    res, lock, lost = {k: [] for k in rates}, threading.Lock(), []

    def one(name, u):
        sid, key = str(uuid.uuid4()), 'load-' + str(uuid.uuid4())
        code, kind, dt = shelf(u['cookie'], sid, key)
        with lock:
            res[name].append((kind, dt))
            if code != 201:
                lost.append({'cookie': u['cookie'], 'shelf': sid, 'key': key, 'shard': name, 'kind': kind})

    def stream(name, rate):
        users, start, ts, i = [u for u in st['users'] if u['shard'] == name], time.time(), [], 0
        while i / rate < sec:
            time.sleep(max(0, start + i / rate - time.time()))
            t = threading.Thread(target=one, args=(name, users[i % len(users)])); t.start(); ts.append(t); i += 1
        for t in ts:
            t.join()

    ss = [threading.Thread(target=stream, args=x) for x in rates.items() if x[1] > 0]
    [t.start() for t in ss]; [t.join() for t in ss]
    for name in rates:
        by = collections.defaultdict(list)
        for kind, dt in res[name]:
            by[kind].append(dt)
        for kind, d in sorted(by.items(), key=lambda x: -len(x[1])):
            d.sort()
            print('%s: %4d из %4d — %-24s медиана %6.0f мс, дольше всех %6.0f мс' % (name, len(d), len(res[name]), kind, d[len(d) // 2] * 1000, d[-1] * 1000))
    json.dump(dict(st, lost=lost), open(STATE, 'w'))
elif cmd == 'retry':
    out, ids = collections.Counter(), []
    for l in st['lost']:
        kind = shelf(l['cookie'], l['shelf'], l['key'])[1]
        out[l['shard'] + ' ' + kind] += 1
    for k, v in sorted(out.items()):
        print('%s: %d' % (k, v))
    print('повторено с прежним ключом: %d' % len(st['lost']))
