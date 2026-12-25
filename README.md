# NetFox — онлайн-кинотеатр

Курсовой проект: «Разработка SPA» и практические работы по ПКП и РХД в одной предметной области.
Автор — Орлова Ольга Алексеевна, группа УВП-271.

Зритель смотрит фильмы и сериалы по подписке или покупает фильмы навсегда, продолжает с того места, где остановился, и ведёт список «Смотреть позже». В личном кабинете у него подписка, покупки, история просмотров и устройства. Администратор заводит фильмы и сериалы с описанием и возрастным рейтингом, публикует их, снимает с показа и смотрит продажи.

- **Бэкенд:** Go 1.26, шлюз (gateway) и шесть сервисов: identity, catalog, billing, playback, shelf-command и shelf-query («Полки»: запись на двух шардах, чтение из витрины), PostgreSQL 16, Kafka, gRPC внутри, REST наружу.
- **Фронтенд:** React 18, TypeScript (strict), RTK Query, Chakra UI, webpack + swc.
- **Документация:** [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) — как устроено; [`docs/TRADEOFFS.md`](docs/TRADEOFFS.md) — 133 решения с ценой и условием пересмотра у каждого, дефекты, найденные тестами, и вопросы к защите; [`docs/evidence/01-workload.md`](docs/evidence/01-workload.md) — паспорт нагрузки и замеры (РХД ПР-1); [`docs/evidence/04-outbox.md`](docs/evidence/04-outbox.md) — outbox, контракт событий заказов и сценарии доставки (РХД ПР-4/5).

## Вся система вместе с «Полками»

```bash
scripts/kp/stand.sh                 # из корня репозитория; работает, пока не нажать Ctrl+C
scripts/kp/stand.sh place ПОЧТА     # разместить нового зрителя на шарде, из второго терминала
```

Нужны Docker, Go 1.26, Node 22, jq, Python 3. Интерфейс — http://localhost:25780, администратор — `admin@netfox.local` / `admin12345`, зритель — `anna@netfox.local` / `parol-2026-anna`. Требования курсового проекта и опыты — [`docs/KP_REQUIREMENTS.md`](docs/KP_REQUIREMENTS.md).

## Кинотеатр без «Полок» (Docker)

```bash
cd deploy
docker compose up -d --build
# через ~30 секунд, когда всё поднимется:
python3 ../scripts/seed.py http://localhost:8080 admin@plenka.local admin12345
```

Откройте http://localhost:8080.

| Кто | Вход |
|---|---|
| Администратор | `admin@plenka.local` / `admin12345` (меняется через `ADMIN_EMAIL`, `ADMIN_PASSWORD`) |
| Зритель | зарегистрируйтесь на сайте |

Тестовые карты (платёжный симулятор, деньги не списываются). В окне оплаты они есть кнопками.

| Карта | Результат |
|---|---|
| `4242 4242 4242 4242` | успешно |
| `4000 0000 0000 0002` | банк отклонил |
| `4000 0000 0000 9995` | недостаточно средств |
| `4000 0000 0000 0259` | банк списал, но ответ потерялся — заказ «в обработке», затем восстановление доводит его до конца |

Каталог — классика немого кино 1902–1929 годов с настоящими постерами (всё в общественном достоянии, источники в `scripts/posters/SOURCES.json`). Сами фильмы (около 12 ГБ, archive.org) скачивает `download_films.bat` — каждый становится доступен сразу после загрузки. Пока файла нет, плеер показывает 60-секундный тестовый ролик с плашкой «Демо-ролик».

## Разработка без Docker для сервисов

Нужны PostgreSQL 16 и Kafka (Kafka можно поднять только её: `docker compose up -d kafka` и пробросить 9092).

```bash
# база: роли и схемы
psql -U postgres -c 'CREATE DATABASE plenka' && psql -U postgres -d plenka -f deploy/init.sql

# сервисы (каждый в своём терминале или в фоне)
for s in identity catalog billing playback gateway; do go build -o bin/$s ./services/$s/cmd; done
INTERNAL_KEY=k DATABASE_URL=postgres://identity:identity_pw@localhost/plenka?sslmode=disable HTTP_ADDR=:8081 GRPC_ADDR=:9191 ADMIN_EMAIL=admin@plenka.local ADMIN_PASSWORD=admin12345 ./bin/identity
INTERNAL_KEY=k DATABASE_URL=postgres://catalog:catalog_pw@localhost/plenka?sslmode=disable HTTP_ADDR=:8082 ./bin/catalog
INTERNAL_KEY=k DATABASE_URL=postgres://billing:billing_pw@localhost/plenka?sslmode=disable HTTP_ADDR=:8083 GRPC_ADDR=:9193 ./bin/billing
INTERNAL_KEY=k DATABASE_URL=postgres://playback:playback_pw@localhost/plenka?sslmode=disable HTTP_ADDR=:8084 STREAM_KEY=s BILLING_GRPC=localhost:9193 MEDIA_DIR=deploy/media ./bin/playback
INTERNAL_KEY=k IDENTITY_GRPC=localhost:9191 HTTP_ADDR=:8090 ./bin/gateway

# фронтенд с прокси /api → :8090
cd frontend && npm ci && npm start   # http://localhost:3000
```

## Проверки

```bash
# интеграционные тесты (нужна пустая база; каждый пакет создаёт свою схему)
export TEST_PG_DSN="postgres://user:pass@localhost:5432/plenka_test?sslmode=disable"          # владелец схем
export TEST_PG_APP_DSN="postgres://user_app:pass@localhost:5432/plenka_test?sslmode=disable"  # роль данных, как в бою
for m in kit tools services/*; do (cd $m && go test -race -count=1 ./...); done
# по желанию, если подняты Kafka и есть админский доступ к Postgres:
#   TEST_KAFKA_BROKERS=localhost:9092                         — потребитель на Kafka: DLQ, временная ошибка, падение (kit/bus)
#   TEST_PG_ADMIN_DSN=postgres://postgres:…@localhost/postgres — изоляция ролей (tools/isolation)

# сквозной сценарий через gateway — 33 проверки
python3 scripts/e2e.py http://localhost:8080

# деградация: скрипт попросит остановить billing
python3 scripts/chaos.py http://localhost:8080

# фронтенд: типы, линтер, форматирование
cd frontend && npm run check
```

## Структура

```
contracts/   protobuf (identity.v1, billing.v1) и Go-типы событий
kit/         общая инфраструктура: problem+json, подпись личности, pgkit, outbox, Kafka, breaker
services/    identity, catalog, billing, playback, shelf, gateway
tools/       архитектурный тест
frontend/    SPA
deploy/      compose.yaml, Dockerfile, init.sql, media/sample.mp4
scripts/     seed.py, e2e.py, chaos.py; kp/ — стенд и опыты курсового проекта
docs/        ARCHITECTURE.md, TRADEOFFS.md
```
