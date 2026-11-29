# Integration Platform

Бэкенд low-code интеграций. FastAPI принимает события и управляет версиями графов,
воркер выполняет ноды, планировщик запускает опрос и расписания и возвращает задачи
с истёкшей арендой. PostgreSQL хранит inbox, версии графов, состояния запусков и очередь.

## Запуск

Нужны Docker Compose и Python 3.12+ для генерации локальной конфигурации.

```powershell
python scripts/init_env.py
docker compose up --build -d --wait
Invoke-RestMethod http://127.0.0.1:8000/health
```

Скрипт создаёт `.env` из `.env.example` со случайными ключами и паролем.
При повторном запуске он сохраняет существующую конфигурацию. Сохраните
`FERNET_KEY` вместе с резервной копией БД, чтобы расшифровывать подключения
после восстановления. Compose выполняет `platform migrate` перед стартом
`platform api`, `platform worker` и `platform scheduler`.

API доступен на `http://127.0.0.1:8000`. Интерактивная документация находится в
`/docs`. Управляющие запросы требуют заголовок `X-API-Key` из `.env`.
`/health` проверяет PostgreSQL. На входе `/hooks/{token}` проверяются токен
маршрута и токен коннектора.

| Настройка | Назначение |
| --- | --- |
| `DATABASE_URL` | Строка подключения `postgresql+asyncpg://…` |
| `API_KEY` | Ключ управляющего API |
| `FERNET_KEY` | Ключ шифрования секретов подключений |
| `LEASE_SECONDS` | Длительность аренды, по умолчанию 300 секунд |
| `RETENTION_DAYS` | Хранение истории, по умолчанию 30 дней |
| `WEBHOOK_MAX_BYTES` | Лимит тела вебхука, по умолчанию 1 МиБ |
| `LOG_LEVEL` | Уровень JSON-логов, по умолчанию `INFO` |

## Граф и исполнение

Граф содержит `schema_version`, `name`, `settings`, `nodes` и `edges`.
Нода задаёт `id`, `type`, `config` и при необходимости `retry`.
Поля интерфейса `position` и `ui` сохраняются в JSON.
Ребро задаёт `id`, `source`, `target` и для `flow.filter` порт
`sourceHandle` со значением `true` или `false`.

Строки с префиксом `=` вычисляются через JMESPath. Например,
`=nodes.get_deal.TITLE` возвращает поле результата ноды `get_deal`.
В выражениях доступны `trigger`, `run` и выходы завершённых предков в `nodes`.
Конфигурации триггеров задаются литералами. Каталог типов и JSON Schema
конфигураций доступны через `GET /node-types`.

Черновик сохраняется вместе со списком ошибок. Публикация проверяет граф
и создаёт версию с планом исполнения. Каждый запуск закреплён за своей
версией. Нода ждёт завершения всех прямых предшественников. Она выполняется
при наличии хотя бы одного успешного входа через выбранный порт, а после
остановки всех входящих веток получает статус `skipped`.

## Пример Битрикс24 → 1С

Следующие команды создают черновик из `examples/bitrix_deal_to_1c.json`,
публикуют его и извлекают bindings.

```powershell
$apiKeyLine = Get-Content .env | Where-Object { $_ -like 'API_KEY=*' }
$headers = @{ 'X-API-Key' = $apiKeyLine.Split('=', 2)[1] }
$api = 'http://127.0.0.1:8000'
$graph = Get-Content -Raw -Encoding UTF8 examples/bitrix_deal_to_1c.json
$body = '{ "definition": ' + $graph + ' }'
$flow = Invoke-RestMethod "$api/flows" -Method Post -Headers $headers `
  -ContentType 'application/json; charset=utf-8' -Body $body
Invoke-RestMethod "$api/flows/$($flow.id)/publish" -Method Post -Headers $headers
Invoke-RestMethod "$api/flows/$($flow.id)/triggers" -Headers $headers
```

Перед первым событием создайте подключения через `POST /connections`.
Тело запроса содержит `name`, `type`, `config` и `secrets`.
Секреты передаются при записи и маскируются в ответах.

| Имя и тип | `config` | `secrets` |
| --- | --- | --- |
| `b24_main`, `bitrix24` | `integration_user_id`, `requests_per_second`, `max_concurrency` | `base_url` входящего вебхука портала и `application_token` исходящего вебхука |
| `onec_main`, `onec` | `base_url` публикации OData, `idempotency_field`, `max_concurrency` | `username` и `password` |
| Произвольное имя, `http` | `base_url`, `max_concurrency` | `headers` для аутентификации |

В Битрикс24 укажите общедоступный HTTPS-адрес, который проксирует
`/hooks/{token}` к API, и подпишитесь на события добавления и обновления сделок.
Подставьте свои поля сделки, URL обогащения и набор сущностей 1С в графе.
Для `onec.poll` укажите поле изменения вашей конфигурации и его часовой пояс.
Для `onec.upsert` опубликуйте в OData строковый реквизит маркера длиной
не менее 64 символов с возможностью поиска и уникальностью на стороне 1С.

У стандартного вебхука Битрикс24 есть время доставки. Для точной
дедупликации вебхука с опросом нужен `DATE_MODIFY` той же ревизии.
Сценарии и границы надёжности описаны в [ADR 001](docs/adr/001-runtime-decisions.md).

## Операции и проверки

- `GET /inbox` показывает принятые и отсеянные события.
  `POST /inbox/{id}/replay` запускает сохранённое событие на активной версии.
- `GET /runs` фильтрует запуски по интеграции, статусу и периоду.
  `GET /runs/{id}` показывает вход, выход, ошибки и число попыток шагов.
- `POST /runs/{id}/steps/{node_id}/retry` повторяет шаг со статусом `failed`.
- `docker compose logs -f worker scheduler` показывает ход выполнения.
- `max_concurrency` действует в пределах процесса воркера. Глобальный лимит
  требует отдельной реализации слотов PostgreSQL.

```powershell
uv sync --locked
uv run ruff check .
uv run mypy
uv run pytest
```

При заданном `TEST_DATABASE_URL` тесты интеграции и E2E применяют миграции
к отдельной временной схеме PostgreSQL для каждого теста.
Пользователю тестовой БД нужны права на создание схем.
Пример запуска из отдельного локального контейнера:

```powershell
$env:POSTGRES_PASSWORD = [Guid]::NewGuid().ToString('N')
docker run --rm -d --name integration-test-db -p 127.0.0.1:55432:5432 `
  -e POSTGRES_PASSWORD postgres:17-alpine
$env:TEST_DATABASE_URL = "postgresql+asyncpg://postgres:${env:POSTGRES_PASSWORD}@127.0.0.1:55432/postgres"
docker exec integration-test-db pg_isready -U postgres
uv run pytest
docker stop integration-test-db
```

Порядок добавления типов нод, коннекторов и политик описан в
[руководстве по расширению](docs/extending.md).
