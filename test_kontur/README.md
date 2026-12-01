# Нагрузочный контур Битрикс24 → 1С

Стенд запускается как Docker Compose-проект `ipo-vk-loadtest` со своей сетью, базой и томом PostgreSQL. API, воркер и планировщик запускаются из Dockerfile платформы. Битрикс24, обогащение и OData 1С имитируются через [WireMock](https://wiremock.org/docs/standalone/). Генератор нагрузки читает [декларативный сценарий Artillery](https://www.artillery.io/docs/reference/test-script).

| Сервис | Адрес с компьютера |
|---|---|
| API платформы | `http://127.0.0.1:18080` |
| Имитация Битрикс24 и обогащения | `http://127.0.0.1:18081` |
| Имитация 1С | `http://127.0.0.1:18082` |
| PostgreSQL | Внутри сети Compose, доступ к SQL через `docker compose exec` |

## Запуск подготовленного стенда

Выполните из корня репозитория в PowerShell.

```powershell
function Invoke-LoadCompose {
    docker compose --env-file test_kontur/.env -f test_kontur/compose.yaml @args
}

Invoke-LoadCompose up -d --wait
Invoke-RestMethod http://127.0.0.1:18080/health
```

В настроенном стенде граф `loadtest-bitrix-to-onec` уже опубликован, а путь вебхука записан в `test_kontur/.env`. Перед замером убедитесь, что предыдущая очередь разобрана.

## Нагрузочные сценарии

```powershell
$ordersUrl = 'http://127.0.0.1:18082/__admin/state-extension/contexts'
$ordersBefore = @((Invoke-RestMethod $ordersUrl) | Where-Object { $_ -like 'order-*' }).Count
$runStart = [DateTimeOffset]::UtcNow.ToString('o')
Invoke-LoadCompose run --rm artillery run --output /results/baseline.json /scenarios/load.yaml
```

JSON-результат сохранится в `test_kontur/results/baseline.json`. Для следующих прогонов задавайте новое имя результата и перед запуском обновляйте `$runStart` и `$ordersBefore`.

| Профиль | Параметры |
|---|---|
| Базовый, без параметра `--environment` | 1 виртуальный пользователь в секунду, 30 секунд |
| `steady` | 5 пользователей в секунду, 60 секунд |
| `ramp` | Рост с 5 до 25 пользователей в секунду за 60 секунд |
| `spike` | 25 пользователей в секунду, 10 секунд |

Например, для ступенчатого роста:

```powershell
$ordersBefore = @((Invoke-RestMethod $ordersUrl) | Where-Object { $_ -like 'order-*' }).Count
$runStart = [DateTimeOffset]::UtcNow.ToString('o')
Invoke-LoadCompose run --rm artillery run --environment ramp --output /results/ramp.json /scenarios/load.yaml
```

У каждого пользователя свой ID сделки. Примерно один из десяти пользователей отправляет тот же вебхук второй раз. Поэтому количество HTTP-запросов немного больше числа уникальных сделок. В отчёте Artillery смотрите число запросов, коды ответа и задержку HTTP.

## Сверка после прогона

Проверьте очередь. Пустой результат означает, что задач в ожидании или обработке больше нет.

```powershell
Invoke-LoadCompose exec -T postgres psql -U loadtest -d loadtest -c 'SELECT status, count(*) FROM tasks GROUP BY status;'
```

Сверьте события, запуски, связи и сквозную задержку с начала конкретного прогона.

```powershell
$runSummary = @"
WITH batch AS (
    SELECT i.payload->>'entity_id' AS deal_id, i.received_at, r.status, r.finished_at
    FROM inbox_messages i
    JOIN flows f ON f.id = i.flow_id
    LEFT JOIN runs r ON r.id = i.run_id
    WHERE f.name = 'loadtest-bitrix-to-onec'
      AND i.received_at >= '$runStart'::timestamptz
)
SELECT count(*) AS inbox,
       count(status) AS runs,
       count(*) FILTER (WHERE status = 'succeeded') AS succeeded,
       count(*) FILTER (WHERE status = 'failed') AS failed,
       (SELECT count(DISTINCT l.target_entity_id)
        FROM batch b JOIN entity_links l ON l.source_entity_id = b.deal_id
        WHERE l.source_connection = 'load_bitrix' AND l.target_connection = 'load_onec') AS linked_orders,
       round((percentile_cont(0.95) WITHIN GROUP (
           ORDER BY extract(epoch FROM (finished_at - received_at))
       ) FILTER (WHERE status = 'succeeded'))::numeric, 3) AS end_to_end_p95_seconds
FROM batch;
"@
Invoke-LoadCompose exec -T postgres psql -U loadtest -d loadtest -c $runSummary
```

Для базового сценария сравните число завершённых виртуальных пользователей Artillery с `inbox`, `runs`, `succeeded` и `linked_orders`. Если значения расходятся, проверьте HTTP-ошибки и состояние очереди. Суммарное число заказов и поля заказа доступны через [WireMock State API](https://github.com/wiremock/wiremock-state-extension#admin-api) на порту 18082. Контексты с префиксом `order-` соответствуют созданным заказам. Для каждого прогона сравнивайте прирост счётчика с его начальным значением.

```powershell
$ordersAfter = @((Invoke-RestMethod $ordersUrl) | Where-Object { $_ -like 'order-*' }).Count
$ordersAfter - $ordersBefore
docker stats --no-stream (Invoke-LoadCompose ps -q)
```

Имитация 1С хранит заказы в памяти. При перезапуске контейнера это состояние очищается, а данные PostgreSQL платформы остаются в томе. Начальные нагрузочные сценарии используют вебхук. Для прогонов с бэклогом опроса и длительных тестов потребуются отдельные входные данные и профили.

## Медленная 1С и временная ошибка обогащения

Чтобы замедлить ответы имитации 1С на 2,5 секунды, задайте задержку через административный API. После прогона верните её к нулю. [Глобальная задержка WireMock](https://wiremock.org/docs/simulating-faults/#global-fixed-stub-delays)

```powershell
$onecSettings = 'http://127.0.0.1:18082/__admin/settings'
Invoke-RestMethod $onecSettings -Method Post -ContentType 'application/json' -Body '{"fixedDelay":2500}'
# Запустите нужный профиль Artillery в том же окне.
Invoke-RestMethod $onecSettings -Method Post -ContentType 'application/json' -Body '{"fixedDelay":0}'
```

Для временного `503` добавьте правило с высоким приоритетом. Удалите его во время прогона или сразу после остановки нагрузки, чтобы дать очереди обработать повторы. [Управление правилами WireMock](https://wiremock.org/docs/stubbing/)

```powershell
$bitrixMappings = 'http://127.0.0.1:18081/__admin/mappings'
$outage = Invoke-RestMethod $bitrixMappings -Method Post -ContentType 'application/json' -Body '{
  "priority": 1,
  "request": {"method": "POST", "urlPath": "/enrichment"},
  "response": {"status": 503}
}'
# После заданного интервала восстановите ответы.
Invoke-RestMethod "$bitrixMappings/$($outage.id)" -Method Delete
```

## Настройка в чистой копии

Заполните `test_kontur/.env` по [шаблону](.env.example). Для PostgreSQL используйте случайный пароль, одинаковый в `POSTGRES_PASSWORD` и `DATABASE_URL`. Строка подключения имеет вид `postgresql+asyncpg://loadtest:<пароль>@postgres:5432/loadtest`. Задайте ключ Fernet, API-ключ длиной от 16 символов и отдельный токен вебхука `LOAD_APPLICATION_TOKEN`.

Соберите стенд командой `Invoke-LoadCompose up -d --build --wait`. Затем через Swagger `http://127.0.0.1:18080/docs` создайте подключения. Управляющие запросы используют заголовок `X-API-Key` со значением `API_KEY`.

| Имя, тип | Публичная конфигурация | Поля секретов |
|---|---|---|
| `load_bitrix`, `bitrix24` | `requests_per_second: 100`, `max_concurrency: 8` | `base_url` со значением `http://bitrix:8080/rest/load/`, `application_token` со значением `LOAD_APPLICATION_TOKEN` |
| `load_onec`, `onec` | `base_url: http://onec:8080/odata/`, `idempotency_field: IntegrationKey`, `max_concurrency: 8` | `username: loadtest` и случайный `password` |

Передайте [граф](flow.json) в поле `definition` запроса `POST /flows`. Опубликуйте его, получите `webhook_url` через `GET /flows/{id}/triggers` и запишите этот путь в `LOAD_HOOK_PATH`. Файл `.env` и результаты прогонов исключены из Git.

## Остановка

```powershell
Invoke-LoadCompose stop
```
