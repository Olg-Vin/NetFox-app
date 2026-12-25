# TeamBoard

Это полностью готовое к запуску приложение для седьмой практической работы, а не шаблон для самостоятельной доработки:

* **`command-service`** обрабатывает команды `CreateTask` и `CompleteTask`, выступая владельцем первичных данных задач и таблицы исходящих событий (outbox).
* **`query-service`** формирует собственную проекцию чтения и обслуживает запросы `GetTask` и `ListProjectTasks`.

## Запуск

Для выполнения основного сценария достаточно только каталога `teamboard-cqrs`. Скопируйте эту папку из материалов занятия в любое удобное место, сохранив файл `compose.yaml` и вложенную структуру каталогов. Откройте в ней терминал PowerShell: все относительные пути далее указываются от каталога с `compose.yaml`.


```powershell
docker compose up -d --wait command-db query-db redpanda
if ($LASTEXITCODE -ne 0) { throw 'Infrastructure failed' }
docker compose run --rm topic-init
if ($LASTEXITCODE -ne 0) { throw 'Topic failed' }
docker compose up -d --build command-service query-service
if ($LASTEXITCODE -ne 0) { throw 'Services failed' }
docker compose ps

```

SQL-миграции автоматически накатываются образом PostgreSQL только при инициализации чистых томов (volumes).

## Полный пользовательский сценарий

Переменная окружения `DEMO_TOKENS` связывает статические Bearer-токены с заранее известными идентификаторами арендаторов (tenants):

* Токен `alpha-secret` соответствует арендатору `10000000-0000-0000-0000-000000000001` (проект `11000000-0000-0000-0000-000000000001`).
* Токен `beta-secret` соответствует арендатору `20000000-0000-0000-0000-000000000002` (проект `22000000-0000-0000-0000-000000000002`).

```powershell
$task = [guid]::NewGuid().ToString()
$key = [guid]::NewGuid().ToString()
$headers = @{ Authorization='Bearer alpha-secret'; 'Idempotency-Key'=$key }
$body = @{task_id=$task; project_id='11000000-0000-0000-0000-000000000001'; title='Проверить CQRS'} | ConvertTo-Json
Invoke-RestMethod -Method Post http://localhost:58071/tasks -Headers $headers -ContentType application/json -Body $body
# 201: task_id, status=open, version=1. Повтор возвращает тот же результат.
Invoke-RestMethod -Method Post http://localhost:58071/tasks -Headers $headers -ContentType application/json -Body $body

# Первый GET может вернуть 404, пока событие еще не применено.
Invoke-RestMethod "http://localhost:58072/tasks/$task" -Headers @{Authorization='Bearer alpha-secret'}

$completeKey = [guid]::NewGuid().ToString()
Invoke-RestMethod -Method Post "http://localhost:58071/tasks/$task/complete" -Headers @{Authorization='Bearer alpha-secret'; 'Idempotency-Key'=$completeKey} -ContentType application/json -Body '{"expected_version":1}'
# 200: status=done, version=2. Повтор с completeKey возвращает version=2.
Invoke-RestMethod 'http://localhost:58072/projects/11000000-0000-0000-0000-000000000001/tasks?status=done&limit=20' -Headers @{Authorization='Bearer alpha-secret'}

```

## Что защищают транзакции

Метод `Commands.Execute` выполняет транзакцию с уровнем изоляции `Serializable` и автоматически повторяет ее целиком только при ошибках сериализации или дедлоках (`40001`/`40P01`) — до 5 попыток в пределах общего 5-секундного таймаута HTTP-запроса. Сетевые вызовы к брокеру внутри транзакции отсутствуют. Запись самой задачи, сохранение идемпотентного ответа и добавление события в `outbox_events` фиксируются атомарно. При этом проверка ключа идемпотентности выполняется до бизнес-валидации: если ключ уже использовался с другим телом запроса или для другой операции, сервис немедленно возвращает конфликт (`409 Conflict`).

При создании задачи транзакция блокирует строку проекта (`FOR UPDATE`) и проверяет количество открытых задач; уровень `Serializable` гарантирует соблюдение лимита даже при конкурентных запросах. Завершение задачи выполняется через условный `UPDATE` с проверкой ожидаемой версии (`expected_version`). Очередь неотправленных событий в outbox ограничена 10 000 записей на одного арендатора: при достижении этого порога новые команды отклоняются, тогда как повторные запросы с прежними ключами продолжают штатно возвращать ранее сохраненные ответы. Это жесткий буфер безопасности, а не механизм бесконечной автономной работы при недоступном брокере.

Фоновый ретранслятор (`Relay`) захватывает сессионную блокировку `pg_try_advisory_lock(7101)` на выделенном соединении с БД и вычитывает события строго по порядку возрастания `seq`. Использование сессионной блокировки вместо обычного тайм-аута (lease) исключает ситуацию, когда лидерство переходит к другому процессу прямо во время сетевой отправки пакета. Отметка `published_at` проставляется только после получения подтверждения от брокера; если процесс упадет до обновления этой отметки, событие будет отправлено повторно с тем же `event_id`. Благодаря единому лидеру-издателю новая версия задачи никогда не обгонит старую при отправке (сам по себе ключ партиционирования в Kafka не смог бы исправить нарушение порядка на этапе выборки из outbox). Если же при обрыве SQL-соединения «осиротевший» запрос к брокеру завершится с опозданием, возникнет лишь дубликат сообщения, который штатно отфильтруется таблицей `inbox` на стороне чтения.

На стороне чтения метод `Projector.Apply` в одной локальной транзакции сохраняет запись в `inbox`, обновляет карточку в проекции вместе с ее версией и сдвигает смещение `progress.next_offset`. Транзакционная блокировка `pg_advisory_xact_lock(7102)` сериализует запись и защищает от гонок в том числе вставку самой первой строки, которой еще нет в таблице. Подтверждение смещения в Kafka (`CommitRecords`) выполняется строго после фиксации SQL-транзакции. При перезапуске или ребалансировке точкой восстановления служит именно таблица `progress` в БД: колбэк `AdjustFetchOffsetsFn` принудительно выставляет позицию чтения из базы, даже если коммит смещения в Kafka не успел пройти. Повторное поступление уже известного `event_id` с тем же хешем игнорируется без изменения проекции; несовпадение хеша при том же идентификаторе трактуется как конфликт. Поступление неизвестной устаревшей версии также приводит к остановке обработки — за исключением исторического префикса версий, уже вошедшего в доверенный снимок и зафиксированного в поле `baseline`.

## Начальное заполнение, пересборка, сверка

В базовом протоколе восстановления запись новых команд намеренно приостанавливается на время снятия снимка и пересборки проекции. Чтение из текущего активного поколения при этом остается полностью доступным. Перед началом процедуры проверьте, какое поколение активно в данный момент:

```powershell
docker compose exec -T query-db psql -X -U postgres -d querydb -c 'SELECT * FROM active_projection;'
# Выберите НЕактивную версию. Например, если сейчас v1:

```

Команда экспорта сохраняет снимок в формате JSONL в каталог `evidence/` и защищает существующие файлы от перезаписи — для каждого нового запуска указывайте новое имя файла. Если любой из шагов завершится ошибкой, запись останется заблокированной (`paused=true`). Не снимайте блокировку автоматически до выяснения и устранения причины сбоя.

Административные режимы вызываются напрямую через `go run ./cmd/server` из каталога соответствующего сервиса:

```powershell
New-Item -ItemType Directory -Force 'evidence' | Out-Null
Push-Location command-service
$env:DATABASE_URL='postgres://postgres:command_admin_demo@localhost:55471/commanddb?sslmode=disable'
$env:KAFKA_BROKERS='localhost:59072'
go run ./cmd/server -mode freeze
# Дождитесь pending=0, затем используйте новое имя файла.
go run ./cmd/server -mode export -file ../evidence/manual-snapshot.jsonl
Pop-Location
Push-Location query-service
$env:DATABASE_URL='postgres://postgres:query_admin_demo@localhost:55472/querydb?sslmode=disable'
go run ./cmd/server -mode rebuild -target v2 -file ../evidence/manual-snapshot.jsonl
go run ./cmd/server -mode reconcile -target v2 -file ../evidence/manual-snapshot.jsonl
go run ./cmd/server -mode switch -target v2 -file ../evidence/manual-snapshot.jsonl
Pop-Location
# Только после успешной проверки:
Push-Location command-service
$env:DATABASE_URL='postgres://postgres:command_admin_demo@localhost:55471/commanddb?sslmode=disable'
go run ./cmd/server -mode resume
Pop-Location
Remove-Item Env:DATABASE_URL

```

## Запрос и индекс

Таблица проекции хранит исключительно поля, необходимые для выдачи карточки и списка задач. В ней нет внешних зависимостей (например, от названия проекта, для переименования которого в системе не предусмотрено событий).

Для выборок используется составной индекс `(generation, tenant_id, project_id, status, task_id)`. База записи, напротив, нормализована под защиту инвариантов: она хранит проекты с их лимитами, внешние ключи и журнал идемпотентных команд. Оценить реальный план выполнения запроса с фильтрацией по статусу можно командой:

```sql
EXPLAIN (ANALYZE, BUFFERS)
SELECT task_id,title,status,version
FROM task_projection
WHERE generation='v1'
  AND tenant_id='10000000-0000-0000-0000-000000000001'
  AND project_id='11000000-0000-0000-0000-000000000001'
  AND status='open'
  AND task_id>'00000000-0000-0000-0000-000000000000'
ORDER BY task_id LIMIT 50;

```

Для выборок без фильтрации по статусу под реальной нагрузкой может потребоваться дополнительный индекс. При этом в рамках учебного стенда на малом числе строк оптимизатор вправе выбрать последовательное сканирование, поэтому мы не отключаем `seqscan` искусственно ради формального получения `Index Scan` в отчете.
