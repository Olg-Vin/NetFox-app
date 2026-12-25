// Раздаёт собранный интерфейс (UI_DIST, по умолчанию frontend/dist) и передаёт /api шлюзу — то же,
// что nginx в deploy, только без контейнера. node ui_proxy.mjs ПОРТ ШЛЮЗ
import http from 'node:http';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const [port, gw] = process.argv.slice(2);
const dist = process.env.UI_DIST ?? path.join(path.dirname(fileURLToPath(import.meta.url)), '../../frontend/dist');
const types = { '.js': 'application/javascript', '.css': 'text/css', '.html': 'text/html; charset=utf-8', '.svg': 'image/svg+xml' };
http
  .createServer((req, res) => {
    if (req.url.startsWith('/api/')) {
      const up = http.request(gw + req.url, { method: req.method, headers: req.headers }, (r) => {
        res.writeHead(r.statusCode, r.headers);
        r.pipe(res);
      });
      up.on('error', () => res.writeHead(502).end());
      req.pipe(up);
      return;
    }
    let f = path.join(dist, path.normalize(new URL(req.url, 'http://x').pathname));
    if (!f.startsWith(dist) || !fs.existsSync(f) || fs.statSync(f).isDirectory()) f = path.join(dist, 'index.html');
    res.writeHead(200, { 'Content-Type': types[path.extname(f)] ?? 'application/octet-stream' });
    fs.createReadStream(f).pipe(res);
  })
  .listen(Number(port), '127.0.0.1');
