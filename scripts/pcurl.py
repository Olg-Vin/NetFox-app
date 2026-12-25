#!/usr/bin/env python3
"""curl от имени зрителя: добавляет подписанные заголовки личности, как gateway.

    scripts/pcurl.py <id зрителя> [аргументы curl] URL

Ключ подписи — INTERNAL_KEY (по умолчанию ключ стенда lab-internal-key).
Роль — PCURL_ROLE (по умолчанию viewer; admin — для /api/admin/...).
Метод — из -X, иначе POST при --data*, иначе GET.
"""
import hashlib
import hmac
import os
import sys
import time
from urllib.parse import urlparse

user, args = sys.argv[1], sys.argv[2:]
url = next(a for a in reversed(args) if a.startswith('http'))
method = 'GET'
if any(a.startswith('--data') or a == '-d' for a in args):
    method = 'POST'
if '-X' in args:
    method = args[args.index('-X') + 1]
key = os.environ.get('INTERNAL_KEY', 'lab-internal-key').encode()
ts, role, birth = str(int(time.time())), os.environ.get('PCURL_ROLE', 'viewer'), '0'
path = urlparse(url).path
sig = hmac.new(key, '\n'.join([method, path, user, role, birth, ts]).encode(), hashlib.sha256).hexdigest()
hdr = ['-H', 'X-Plenka-User: ' + user, '-H', 'X-Plenka-Role: ' + role, '-H', 'X-Plenka-Birth: ' + birth,
       '-H', 'X-Plenka-Ts: ' + ts, '-H', 'X-Plenka-Sig: ' + sig]
os.execvp('curl', ['curl', '--noproxy', '*', '--max-time', '5', '-sS'] + hdr + args)
