# OrderFlow — ПКП-6 «Надёжная доставка» (обязательная часть)

Учебный OrderFlow, на котором Орлова О. А. делала ПКП 1–5, дополненный по заданию 6: inbox команд с хешем тела,
outbox в той же транзакции, ретранслятор с арендой `FOR UPDATE SKIP LOCKED`, опыты A и B.
Перенос в «Плёнку» — в основном репозитории (`kit/outbox`, `kit/inbox`, `services/billing`).

```bash
docker compose -p orlova-lab6 up -d --wait postgres        # PostgreSQL на 25433
goose -dir migrations postgres "postgres://orderflow:orderflow-local@localhost:25433/orderflow?sslmode=disable" up
go build -o bin/ ./cmd/...                                   # order-command-worker, outbox-relay, kafka-producer
bin/order-command-worker & bin/outbox-relay &                # Kafka: localhost:29092 (KAFKA_BROKERS)
go run ./cmd/kafka-producer -order ord-6001 -id cmd-6001
```

Тесты: `TEST_DATABASE_URL=… go test -race ./...`. Ручной `goose up` для тестов не нужен: если таблиц нет,
`internal/testdb` применяет раздел Up миграции сам (под рекомендательной блокировкой — пакеты идут параллельно).

Опыты: `CRASH_AFTER_DB_COMMIT=1` у воркера (код 17), `CRASH_AFTER_PUBLISH=1` у ретранслятора (код 18).
Протокол — `docs/experiments/07-delivery.md`, сырые выводы — `../../docs/evidence/pkp06/`.
