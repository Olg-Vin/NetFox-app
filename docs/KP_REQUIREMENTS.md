# Курсовой проект: требования 14 работ и чем они закрыты

Проверено по коду и запуску на ветке `kp`. Пути — от корня репозитория, сырые выводы — `docs/evidence`.
«Было» — состояние до ветки `kp`.

| Работа | Требование | Код | Тест | Вывод | Статус |
|---|---|---|---|---|---|
| ПКП-1 | единая точка сборки | `services/*/cmd/**/main.go`, `run()` | — | — | было |
| ПКП-1 | `/livez` и `/readyz` с разным смыслом | `kit/web/web.go`, `Health` | `kit/web` `TestLivenessIsNotReadiness` | `kp/01b-probes.txt` | доделано: у «Полок» готовности не было, отрицательного теста не было нигде |
| ПКП-1 | тест настроек, неверный срок остановки прерывает запуск | `kit/env` `DurIn`, `kit/web` `ShutdownFrom` | `kit/env` `TestDurIn`, `TestErrorsAreCollected` | `kp/01a-config.txt` | доделано: срок был зашит в код |
| ПКП-1 | мягкая остановка с активным запросом | `kit/web` `Serve` | `TestShutdownWaitsForActiveRequest`, `TestShutdownBudgetIsLimited` | `kp/01c`, `kp/01d` | доделано |
| ПКП-1 | ожидания отделены от наблюдений | строки «расчёт», «ожидание» пишет сценарий до опыта | — | `kp/01*.txt`, `kp/04*.txt` | доделано |
| ПКП-2 | агрегат, ≥2 ограничения, переход | `services/billing/internal/core/lifecycle.go`: `Validate`, `Move` | `core/order_test.go` | `kp/05b-domain.txt` | доделано: переходы были только в SQL |
| ПКП-2 | домен не импортирует pgx, net/http, Kafka | `kit/problem`, `kit/principal`, `kit/delivery` | `tools/archtest` `TestDomainHasNoInfrastructureTransitively` | `kp/05b-domain.txt` | доделано: домен получал net/http через kit/problem |
| ПКП-3 | фоновый участок: владелец, лимит, backpressure, глубина, остановка | `kit/outbox` `Relay`, `services/billing/cmd/main.go` | `TestClaimStaysCheapOnLongBacklog`, `TestPublishReturnsWhenBrokerIsSilent`, `TestStopReleasesOwnLeases`, `TestStopBetweenSendAndMark` | `kp/02a`, `kp/02b`, `kp/before` | было, найдены и исправлены четыре дефекта |
| ПКП-4 | синхронный вызов: сценарий, бюджет, идемпотентность, порог | `services/playback/internal/adapter/access`, ADR-004 | `access/client_test.go`, `kit/resil`, `TestBulkhead` | `pkp04/` | было |
| ПКП-5 | ключевой поток | `kit/bus`, ADR-005 | `kit/bus` | `pkp05/`, `kp/03b-checkout.txt` (задержка ленты под нагрузкой) | было, дополнен замер |
| ПКП-6 | outbox и inbox во всех потоках | `kit/outbox`, `kit/inbox`, таблица в записке | `outbox_test.go`, `gift_test.go` | `kp/05e`, `pkp06/11`, `pkp06/12` | было |
| ПКП-7 | два `cmd`, квитанция, `min_version` | `services/shelf/cmd/*` | `TestReadYourOwnWrites`, `queryhttp` | `kp/04a` | было |
| ПКП-7 | чтение без записи, команда без проекции | то же, через общий шлюз | — | `kp/04c`, `kp/04d` | опыты сняты заново на общей системе; шлюз «Полок» не знал |
| РХД-1 | паспорт нагрузки, три прогона | `tools/loadgen` | — | `kp/03a`–`03e` | снято заново на текущем коде |
| РХД-2 | модель, ≥2 уровня, ≥3 отрицательных теста | `kit/pgkit` `AsUser`, `playback/migrations`, `kit/principalhttp` | `services/playback` `TestNegative*` (6), `tools/isolation` | `kp/05d-tenancy.txt` | было |
| РХД-3 | воспроизведение, исправление, проверка, другой текст под ключом | `billing/internal/adapter/pgsql` `Prepare` | `TestPurchaseWriteSkewExperiment`, `TestConcurrentCheckoutWriteSkew`, `TestOutboxConflictUnderSameKey` | `kp/05c-write-skew.txt` | было |
| РХД-4 | объект, событие, ответ — одна транзакция; RLS на outbox | `orderEvent`, миграция 003 | `TestOutbox*` (8) | `kp/05e-outbox.txt` | было |
| РХД-5 | обработчик проекции | `playback` `ApplyOrder`, `kit/bus` `Consumer` | `delivery_test.go`, `kit/bus` | `kp/05f-delivery.txt`, `pkp05/03`, `pkp05/06` | было |
| РХД-6 | команда с инвариантом, два запроса, два сервиса | `services/shelf` | `shelf_test.go` | `kp/05g-shelf.txt`, `kp/04a` | было |
| РХД-7 | причина, ADR, хеш, бакеты, снимок, ключ, карта, чужой ключ | `services/shelf/internal/sharding`, ADR-003 | `bucket_test.go`, `router_test.go`, `sharding_test.go` | `kp/09-shard-bench.txt`, `kp/05h`, `kp/04b`, `kp/04e` | было, замер снят заново с видами ошибок |
| РХД-7 | отказ одного шарда не закрывает другой: стоит, завис, сервис перезапущен | `sharding/gate.go`, `sharding/attach.go`, `migrations/shard/102` | `TestHungShardDoesNotBlockOthers`, `TestStartWithOneShardUnavailable`, `TestWrongShardStaysClosed` | `kp/04e`, `kp/08-shard-hang.txt`, `kp/08-shard-restart.txt`, `kp/before/08*` | доделано: держалось только при остановленном шарде |

Вся система одной командой — `scripts/kp/stand.sh`, проверка на чистой копии — `kp/07-stand.txt`.

Запуск одного отрицательного теста (нужны базы, см. `scripts/kp/05-tests.sh`):

    cd services/playback && go test -race -count=1 -v -run TestNegativeOtherViewerReadsNothing .
