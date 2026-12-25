"""Снимки экранов NetFox: витрина, покупка, кабинет, продажи администратора."""
import sys
import uuid

from playwright.sync_api import sync_playwright

base, out = sys.argv[1], sys.argv[2]
API = """async ([m, p, b, k]) => {
  const h = {'Content-Type': 'application/json', 'X-Plenka-Client': 'web'};
  if (k) h['Idempotency-Key'] = k;
  const r = await fetch(p, {method: m, headers: h, body: b ? JSON.stringify(b) : undefined});
  const t = await r.text();
  if (!r.ok) throw new Error(m + ' ' + p + ' ' + r.status + ' ' + t);
  return t ? JSON.parse(t) : null;
}"""
with sync_playwright() as p:
    br = p.chromium.launch(executable_path='/usr/bin/google-chrome', args=['--no-sandbox', '--no-proxy-server'])

    def session():
        pg = br.new_context(viewport={'width': 820, 'height': 560}, device_scale_factor=2.5, locale='ru-RU').new_page()
        pg.goto(base + '/')
        return pg, lambda m, path, b=None, k=None: pg.evaluate(API, [m, path, b, k])

    def shot(pg, path, name, wait=2500, height=560):
        pg.set_viewport_size({'width': 820, 'height': height})
        pg.goto(base + path)
        pg.wait_for_timeout(wait)
        pg.screenshot(path=f'{out}/{name}.png')

    viewer, api = session()
    api('POST', '/api/auth/register', {'email': 'anna@example.com', 'password': 'nemoe-kino-1927', 'display_name': 'Анна', 'birth_date': '1990-01-01'})
    items = api('GET', '/api/titles?limit=50')['items']
    by = {t['name']: t['id'] for t in items}
    card = '4242424242424242'
    # сначала другие зрители — чтобы у администратора были продажи
    for i in range(6):
        other, oapi = session()
        oapi('POST', '/api/auth/register', {'email': f'viewer{i}@example.com', 'password': 'nemoe-kino-1927', 'display_name': f'Зритель {i}', 'birth_date': '1990-01-01'})
        body = {'kind': 'subscription', 'plan_id': 'month', 'card_number': card} if i % 2 else {'kind': 'purchase', 'title_id': by['Метрополис'], 'card_number': card}
        oapi('POST', '/api/billing/checkout', body, str(uuid.uuid4()))
        other.context.close()
    api('POST', '/api/billing/checkout', {'kind': 'subscription', 'plan_id': 'month', 'card_number': card}, str(uuid.uuid4()))
    for name, sec in (('Генерал', 1500), ('Малыш', 2600)):
        api('POST', '/api/playback/start', {'title_id': by[name]})
        api('PUT', '/api/playback/progress', {'title_id': by[name], 'position_sec': sec, 'duration_sec': 4020, 'client_ms': 1766000000000 + sec})
    shot(viewer, '/', 'ui-home', height=560)
    viewer.goto(f"{base}/title/{by['Метрополис']}")
    viewer.wait_for_timeout(1500)
    viewer.get_by_role('button', name='Купить').first.click()
    viewer.wait_for_timeout(1200)
    viewer.screenshot(path=f'{out}/ui-checkout.png')
    api('POST', '/api/billing/checkout', {'kind': 'purchase', 'title_id': by['Метрополис'], 'card_number': card}, str(uuid.uuid4()))
    shot(viewer, '/cabinet', 'ui-cabinet', height=660)
    adm, aapi = session()
    aapi('POST', '/api/auth/login', {'email': 'admin@netfox.local', 'password': 'admin12345'})
    shot(adm, '/admin/sales', 'ui-sales')
    br.close()
