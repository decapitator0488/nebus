# Payments — асинхронный сервис процессинга платежей

Учебно-прикладной сервис: принимает платёж по HTTP, надёжно публикует событие через
transactional outbox, обрабатывает его отдельным consumer'ом, эмулирует платёжный шлюз и
отправляет клиенту JSON-webhook. Сообщения RabbitMQ сериализуются protobuf, retry и DLQ
реализованы на TTL-очередях RabbitMQ.

Стек: Python 3.13, FastAPI, Pydantic v2, SQLAlchemy 2.0 async + asyncpg, PostgreSQL 17,
RabbitMQ 4 + FastStream 0.7.x, Alembic, httpx, protobuf (runtime), grpcio-tools (только
build/dev), Docker Compose.

## Быстрый старт: одна команда

Нужен только Docker (с Compose v2). Ни Python, ни `protoc`, ни `.env` на хосте не требуются:
все переменные имеют значения по умолчанию, а `*_pb2.py` и type stubs `*_pb2.pyi`
генерируются внутри Docker build.

```bash
docker compose up --build -d
docker compose ps
```

Что произойдёт:

1. `postgres` и `rabbitmq` поднимаются и становятся healthy.
2. одноразовый `migrate` применяет `alembic upgrade head` и завершается с кодом `0`.
3. `api` стартует на `http://localhost:8000` (только после успешной миграции, без зависимости
   от RabbitMQ).
4. `relay` и `consumer` объявляют топологию RabbitMQ и начинают работу.
5. `webhook-sink` всегда доступен на `http://localhost:9000`.

Полезные адреса:

| Что | Адрес |
| --- | --- |
| Swagger UI | http://localhost:8000/docs |
| OpenAPI | http://localhost:8000/openapi.json |
| Health | http://localhost:8000/health |
| Webhook sink | http://localhost:9000/received |
| RabbitMQ Management | http://localhost:15672 (по умолчанию `payments` / `payments`) |

Ключ API по умолчанию: `change-me-in-production` (заголовок `X-API-Key`). Для изменения
скопируйте `.env.example` в `.env` или задайте переменные окружения, например
`API_KEY=... docker compose up --build -d`.

Остановка:

```bash
docker compose down          # сохранить данные
docker compose down -v       # удалить также тома PostgreSQL и RabbitMQ
```

## Примеры curl

### Создать платёж

`webhook_url` должен быть доступен **из контейнера consumer**, поэтому для демо используется
имя сервиса `webhook-sink`:

```bash
curl -i -X POST http://localhost:8000/api/v1/payments \
  -H 'X-API-Key: change-me-in-production' \
  -H 'Idempotency-Key: order-1001' \
  -H 'Content-Type: application/json' \
  -d '{
    "amount": "125.50",
    "currency": "RUB",
    "description": "Оплата заказа 1001",
    "metadata": {"order_id": 1001},
    "webhook_url": "http://webhook-sink:9000/webhook"
  }'
```

Ответ `202 Accepted`, заголовок `Location: /api/v1/payments/{payment_id}` и тело:

```json
{"payment_id":"...","status":"pending","created_at":"2026-01-01T12:00:00Z"}
```

### Получить платёж

```bash
PAYMENT_ID=<payment_id из ответа>
curl http://localhost:8000/api/v1/payments/$PAYMENT_ID \
  -H 'X-API-Key: change-me-in-production'
```

`amount` в JSON — строка (`"125.50"`). После обработки (2–5 секунд эмуляции шлюза) `status`
станет `succeeded` или `failed`, появится `processed_at`.

### Webhook sink

```bash
curl http://localhost:9000/received
curl -X DELETE http://localhost:9000/received
```

В `GET /received` хранятся последние 100 запросов: заголовки (включая `x-webhook-event-id` и
`x-webhook-attempt`) и JSON-payload. Успех webhook — только HTTP 2xx; редиректы не
выполняются, таймаут 5 секунд.

### Идемпотентность

```bash
# Тот же ключ + эквивалентное тело (порядок ключей и "125.5"/"125.50" не важны):
# 202 и тот же payment_id, новая запись outbox не создаётся.
curl -sS -X POST http://localhost:8000/api/v1/payments \
  -H 'X-API-Key: change-me-in-production' \
  -H 'Idempotency-Key: order-1001' \
  -H 'Content-Type: application/json' \
  -d '{"metadata":{"order_id":1001},"webhook_url":"http://webhook-sink:9000/webhook","description":"Оплата заказа 1001","currency":"RUB","amount":"125.5"}'

# Тот же ключ + другое тело: 409 Conflict.
curl -i -X POST http://localhost:8000/api/v1/payments \
  -H 'X-API-Key: change-me-in-production' \
  -H 'Idempotency-Key: order-1001' \
  -H 'Content-Type: application/json' \
  -d '{"amount":"125.51","currency":"RUB","webhook_url":"http://webhook-sink:9000/webhook"}'
```

`request_hash` = SHA-256 канонизированного тела: `amount` приводится к двум знакам после
запятой, JSON сериализуется с сортировкой ключей. Гонка параллельных запросов обрабатывается
через уникальный индекс `payments.idempotency_key` (`IntegrityError` → повторное чтение): все
запросы получают один `payment_id`, в БД остаются один платёж и одно событие outbox.

### Ошибки валидации и доступа

```bash
# 401 — нет/неверный X-API-Key
curl -i http://localhost:8000/api/v1/payments/$PAYMENT_ID

# 422 — невалидный UUID (или NaN/Infinity в metadata, metadata > 16 КиБ и т.п.)
curl -i http://localhost:8000/api/v1/payments/not-a-uuid \
  -H 'X-API-Key: change-me-in-production'

# 404 — неизвестный платёж
curl -i http://localhost:8000/api/v1/payments/00000000-0000-0000-0000-000000000000 \
  -H 'X-API-Key: change-me-in-production'
```

Ответ валидации: `422 {"detail":[{"type","loc","msg"}]}` — исходный `input` не эхируется,
поэтому `NaN`/`Infinity` в теле не ломают сериализацию ответа. `/health`, `/docs`,
`/openapi.json` открыты без ключа; `/health` проверяет БД (`200 {"status":"ok"}` или `503`).
Каждый ответ содержит `X-Request-ID` (входящий или сгенерированный).

## Retry, DLQ и replay

Топология (объявляется идемпотентно при старте `relay` и `consumer`):

```text
payments (direct) ──payments.new──▶ payments.new ──reject──▶ payments.dlx ──▶ payments.new.dlq
                                         ▲
payments.retry (direct)                  │ TTL + DLX(payments / payments.new)
  ├─ payments.new.retry.1 (TTL 1000 ms) ─┘
  └─ payments.new.retry.2 (TTL 2000 ms) ─┘
```

- Всего 3 попытки: первая + 2 ретрая через 1 с и 2 с.
- При ошибке handler'а `RetryMiddleware` публикует **исходные байты** с тем же `content-type`
  в `payments.new.retry.{n}`, добавляет `x-retry-count=n` и `x-last-error`, дожидается
  publisher confirm и только потом подтверждает оригинал.
- После третьей неудачи сообщение отклоняется без requeue и попадает в `payments.new.dlq`
  с `x-death`.
- `MessageDecodeError`, Pydantic `ValidationError` и событие о несуществующем платеже уходят
  в DLQ сразу, без ретраев.
- Публикация: `persistent=True`, `mandatory=True`, publisher confirms; ошибка/неподтверждение
  → `PublishError`. `prefetch_count=1`.
- Consumer идемпотентен: при ретрае статус уже terminal, эмуляция шлюза не повторяется —
  переотправляется только webhook. После успешной отправки выставляется `notified_at`, и
  повторная доставка игнорируется.

### Сценарий: webhook всегда 500 → DLQ → replay

1. Создайте платёж с `"webhook_url": "http://webhook-sink:9000/fail"`.
2. Consumer отправит webhook три раза (заголовки `X-Webhook-Attempt: 1, 2, 3`), после чего
   сообщение окажется в `payments.new.dlq`. Платёж уже terminal (`succeeded`/`failed`),
   `processed_at` заполнен, `notified_at` — нет.
3. Исправьте URL (в демо — прямо в БД; PostgreSQL наружу не проброшен, используем `exec`):

   ```bash
   PAYMENT_ID=<id платежа>
   docker compose exec postgres psql -U payments -d payments \
     -c "UPDATE payments SET webhook_url='http://webhook-sink:9000/webhook' WHERE id='$PAYMENT_ID';"
   ```

4. Переиграйте DLQ (сырые protobuf-байты и `content-type` сохраняются, `x-death`,
   `x-retry-count`, `x-last-error` удаляются — бюджет попыток свежий):

   ```bash
   docker compose exec relay python -m scripts.replay_dlq --limit 10
   ```

5. Webhook придёт в `webhook-sink` с `X-Webhook-Attempt: 1`, `notified_at` заполнится,
   `processed_at` не изменится, DLQ станет пуст. Без `--limit` переигрываются все сообщения.

Посмотреть очереди можно в RabbitMQ Management UI или так:

```bash
docker compose exec rabbitmq rabbitmqctl list_queues name messages
```

### Бизнес-исход `failed`

`failed` — это нормальный результат обработки, а не ошибка: ретраев и DLQ нет. Чтобы всегда
получать `failed`, пересоздайте consumer с `GATEWAY_SUCCESS_RATE=0`:

```bash
GATEWAY_SUCCESS_RATE=0 docker compose up -d --no-deps --force-recreate consumer
curl -sS -X DELETE http://localhost:9000/received
# создайте платёж на http://webhook-sink:9000/webhook — придёт payment.failed, attempt=1,
# DLQ останется пуст
docker compose up -d --no-deps --force-recreate consumer   # вернуть 0.9 из .env/дефолта
```

### Poison-сообщение

Битые protobuf-байты или неверный `content-type` попадают в DLQ без ретраев. Пример отправки
сырого сообщения из контейнера `relay`:

```bash
docker compose exec -T relay python - <<'PY'
import asyncio, aio_pika
from common_tools.config import RabbitMQSettings

async def main():
    connection = await aio_pika.connect_robust(RabbitMQSettings().url)
    channel = await connection.channel(publisher_confirms=True)
    exchange = await channel.get_exchange("payments", ensure=False)
    message = aio_pika.Message(
        body=b"\xff\xff\xff",
        content_type="application/x-protobuf",
        delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
    )
    await exchange.publish(message, routing_key="payments.new", mandatory=True)
    await connection.close()

asyncio.run(main())
PY
```

Сообщение сразу окажется в `payments.new.dlq` с `x-death` (`queue=payments.new`,
`reason=rejected`) и без `x-retry-count`.

## Архитектура

```text
                 ┌──────────────────────────── services/api ───────────────────────────┐
HTTP ──▶ middleware (request-id, access-log, API-key guard) ──▶ routers ──▶ use cases  │
                 │                                         GetPaymentUseCase             │
                 │                    payments.infrastructure.persistence (SQLAlchemy)  │
                 └──────────────────────────────────────────┬───────────────────────────┘
                                                            │ одна транзакция
                                               ┌────────────▼────────────┐
                                               │ payments + outbox (JSONB)│
                                               └────────────┬────────────┘
                                                            │ SELECT ... FOR UPDATE SKIP LOCKED
                 ┌──────────────────────────── services/relay ──────────────────────────┐
                 │ RelayOutboxUseCase ──▶ EventPublisher ──▶ RabbitMQClient + ProtobufCodec│
                 └──────────────────────────────────────────┬───────────────────────────┘
                                                            │ payments / payments.new
                                                            │ application/x-protobuf
                 ┌────────────────────────── services/consumer ─────────────────────────┐
                 │ ProtobufCodec.decode → PaymentCreatedEvent → ProcessPaymentUseCase   │
                 │        ├─ EmulatedPaymentGateway (2–5 c, 90%/10%) → payments          │
                 │        └─ HttpxWebhookNotifier (JSON, 5 c, без редиректов)            │
                 └──────────────────────────────────────────────────────────────────────┘
```

Слои и правило зависимостей (`payments/`):

- `payments.domain` — сущность `Payment`, переходы `pending → succeeded|failed`, отметка
  `notified_at`; только stdlib + `common_model.enums`.
- `payments.application` — порты (`UnitOfWork`, репозитории, `PaymentGateway`,
  `WebhookNotifier`, `EventPublisher`), команды, ошибки и use cases
  `CreatePayment`, `GetPayment`, `ProcessPayment`, `RelayOutbox`. Без SQLAlchemy, FastAPI,
  FastStream и httpx.
- `payments.infrastructure` — реализации портов: SQLAlchemy persistence, эмулятор шлюза,
  httpx notifier, RabbitMQ топология и publisher, protobuf codec.
- `services/*` — тонкие adapter'ы и composition root в `main.py`: HTTP-схемы, роутеры,
  маппинг ошибок, consumer handler; бизнес-логики и SQL нет.
- `common_model` — только контракты (Pydantic enums/events/webhooks + protobuf), без
  SQLAlchemy и зависимостей от проекта.
- `common_tools` — переиспользуемая инфраструктура (settings, JSON logging, DB, HTTP,
  RabbitMQ client/topology/retry/codec), без бизнес-логики и зависимостей от
  `common_model`, `payments`, `services`.

Границы проверяются `import-linter` (контракты в `pyproject.toml`).

### Protobuf

- `common_model/common_model/proto/payments/v1/payments.proto` — proto3, пакет
  `nebus.payments.v1`, сообщение `PaymentCreatedEvent {event_id, payment_id, occurred_at}`.
- `mapping.py` — `PaymentCreatedEvent ↔ proto`; `payments_pb2.py` и `payments_pb2.pyi`
  генерируются `python -m scripts.generate_proto` и в git не коммитятся
  (`*_pb2.py`, `*_pb2.pyi` в `.gitignore`). Stub `.pyi` даёт Pylance/Pyright полную
  типизацию сгенерированных protobuf-классов.
- Outbox хранит Pydantic-событие в `JSONB`; в protobuf оно превращается только при публикации.
- `ProtobufCodec` реализует `CodecProto` FastStream (`encode`/`decode`), принимает
  `message_cls` (protobuf-класс), `to_proto`, `from_proto`; content-type
  `application/x-protobuf`. `decode` возвращает Pydantic-модель, поэтому handler consumer
  и прикладной код не знают о protobuf. Битые байты/неверный content-type →
  `MessageDecodeError`. `bytes` в `encode` проходят без изменений.
- `RabbitMQClient` принимает опциональный `codec=` и передаёт его в `RabbitBroker`; без кодека
  сохраняется обычный JSON. REST API и webhook'и всегда JSON.

### Outbox relay и очистка

Relay выбирает пачку `SELECT ... FOR UPDATE SKIP LOCKED ORDER BY created_at, id LIMIT N`,
валидирует `payload` как `PaymentCreatedEvent`, публикует через `EventPublisher` (protobuf),
проставляет `published_at` и коммитит ту же транзакцию. При ошибке транзакция откатывается,
пишется лог, loop делает backoff. Гарантия — at-least-once (падение между confirm и commit
может дать дубль; consumer идемпотентен). Раз в `OUTBOX_CLEANUP_INTERVAL_SECONDS` удаляются
опубликованные записи старше `OUTBOX_RETENTION_HOURS` (по умолчанию 168 ч; `0` отключает
очистку).

### Схема БД

- `payments`: `id UUID PK`, `idempotency_key VARCHAR(255) UNIQUE`, `request_hash VARCHAR(64)`,
  `amount NUMERIC(18,2) CHECK > 0`, `currency VARCHAR(3) CHECK IN (RUB,USD,EUR)`,
  `description TEXT`, `metadata JSONB`, `status VARCHAR(16) CHECK IN (pending,succeeded,failed)`,
  `webhook_url TEXT`, `created_at TIMESTAMPTZ`, `processed_at TIMESTAMPTZ NULL`,
  `notified_at TIMESTAMPTZ NULL`.
- `outbox`: `id UUID PK` (= `event_id`), `payment_id UUID FK → payments.id ON DELETE CASCADE`,
  `event_type VARCHAR(64)`, `payload JSONB`, `created_at TIMESTAMPTZ`,
  `published_at TIMESTAMPTZ NULL`; частичный индекс `(created_at) WHERE published_at IS NULL`.

ORM-модели и `Base` находятся в `payments/infrastructure/persistence`, Alembic берёт metadata
оттуда; миграция `alembic/versions/0001_initial_schema.py` создаёт обе таблицы.

## Структура проекта

```text
common_model/
  pyproject.toml
  common_model/
    enums.py, events.py, webhooks.py
    proto/payments/v1/
      payments.proto, mapping.py, payments_pb2.py/.pyi (генерируются)
common_tools/
  pyproject.toml
  common_tools/
    config.py, logging.py, db.py, http.py
    rabbit/
      topology.py, client.py, retry.py, codec.py, exceptions.py
payments/
  pyproject.toml
  payments/
    domain/entities.py, errors.py
    application/
      ports.py, commands.py, errors.py
      use_cases/create_payment.py, get_payment.py, process_payment.py, relay_outbox.py
    infrastructure/
      persistence/base.py, models.py, mappers.py, repositories.py, uow.py
      gateway/emulated.py
      webhook/httpx_notifier.py
      messaging/topology.py, publisher.py
services/
  api/main.py, config.py, schemas.py, dependencies.py, errors.py, middleware.py, routers/
  consumer/main.py, config.py, handler.py
  relay/main.py, config.py
alembic/env.py, versions/0001_initial_schema.py
scripts/generate_proto.py, webhook_sink.py, replay_dlq.py
tests/unit/... (domain, application, infrastructure, services, fakes)
Dockerfile, docker-compose.yml, .env.example, requirements.txt, requirements-dev.txt
pyproject.toml (ruff, pytest, import-linter), README.md
```

## Конфигурация

Все переменные необязательны: `docker-compose.yml` подставляет значения по умолчанию.
Для локального запуска вне Docker можно скопировать `.env.example` в `.env`.

| Переменная | По умолчанию | Назначение |
| --- | --- | --- |
| `ENVIRONMENT` | `docker` / `local` | Имя окружения в логах |
| `LOG_LEVEL` | `INFO` | Уровень structured JSON-логов |
| `API_KEY` | `change-me-in-production` | Статический `X-API-Key` (обязательно сменить в production) |
| `API_PORT` | `8000` | Порт API на хосте |
| `POSTGRES_USER` / `POSTGRES_PASSWORD` / `POSTGRES_DB` | `payments` | Креды и БД PostgreSQL |
| `DATABASE_URL` | `postgresql+asyncpg://payments:payments@localhost:5432/payments` | URL для локального запуска; в compose собирается автоматически на `postgres:5432` |
| `RABBITMQ_USER` / `RABBITMQ_PASSWORD` | `payments` | Креды RabbitMQ |
| `RABBITMQ_PORT` / `RABBITMQ_MANAGEMENT_PORT` | `5672` / `15672` | Порты RabbitMQ на хосте |
| `RABBITMQ_URL` | `amqp://payments:payments@localhost:5672/` | URL для локального запуска; в compose — `rabbitmq:5672` |
| `RABBITMQ_PREFETCH_COUNT` | `1` | Prefetch consumer'а |
| `WEBHOOK_TIMEOUT_SECONDS` | `5` | Таймаут webhook |
| `GATEWAY_MIN_DELAY_SECONDS` / `GATEWAY_MAX_DELAY_SECONDS` | `2` / `5` | Задержка эмулятора шлюза |
| `GATEWAY_SUCCESS_RATE` | `0.9` | Вероятность `succeeded` (иначе бизнес-`failed`) |
| `OUTBOX_BATCH_SIZE` | `50` | Размер пачки relay |
| `OUTBOX_POLL_INTERVAL_SECONDS` | `0.5` | Пауза relay при неполной пачке |
| `OUTBOX_ERROR_BACKOFF_SECONDS` | `2` | Backoff relay при ошибке |
| `OUTBOX_RETENTION_HOURS` | `168` | Удалять опубликованные outbox старше N часов; `0` — выключено |
| `OUTBOX_CLEANUP_INTERVAL_SECONDS` | `3600` | Интервал очистки outbox |
| `WEBHOOK_SINK_PORT` | `9000` | Порт webhook-sink на хосте |

В compose PostgreSQL намеренно не публикует порт на хост (используйте
`docker compose exec postgres psql -U payments -d payments`). RabbitMQ Management доступен на
`http://localhost:15672`.

## Тесты и качество

Unit-тесты не требуют PostgreSQL и RabbitMQ: use cases проверяются на in-memory фейках портов,
кодек и retry middleware — на Bytes/JSON/protobuf-сообщениях, webhook — через
`httpx.MockTransport`, API — через `httpx.ASGITransport`.

```bash
python3.13 -m venv .venv
source .venv/bin/activate
pip install -r requirements-dev.txt

# Генерация protobuf-модулей и type stubs (grpcio-tools только в dev-зависимостях)
python -m scripts.generate_proto

# Локальные пакеты (обычная установка, не editable: это нужно для корректной
# работы import-linter с вложенной структурой packages)
pip install --no-deps ./common_model ./common_tools ./payments

pytest
ruff check .
ruff format --check .
lint-imports
pyright
```

После изменения исходников локальных пакетов переустановите их (или используйте Docker), чтобы
`lint-imports` видел актуальный код. В Docker-образе всё это уже выполнено на build-стадии.

Проверка миграций на живой БД (например, в поднятом compose):

```bash
docker compose exec api alembic check     # No new upgrade operations detected.
```

### Проверка в Docker с нуля

```bash
docker compose down -v
docker compose up --build -d
docker compose ps                          # api/webhook-sink/postgres/rabbitmq healthy, migrate Exited (0)
```

Проверено в Docker:

- `payments_pb2.py` и `payments_pb2.pyi` присутствуют в образе;
- сообщения в `payments.new` имеют `content_type=application/x-protobuf`, `delivery_mode=2`;
- happy path: `POST → 202 → GET pending → succeeded/failed → webhook JSON`;
- идемпотентность: повтор ключа → тот же `payment_id` (202), другое тело → 409, параллельные
  запросы → один платёж и одна запись outbox;
- бизнес-`failed` (`GATEWAY_SUCCESS_RATE=0`) → `payment.failed`, без ретраев и DLQ;
- `/fail` → 3 попытки (1 с, 2 с) → DLQ с `x-death`, платёж terminal, эмуляция один раз;
  после смены URL и `replay_dlq` webhook доставлен, DLQ пуст;
- poison-сообщение (битый protobuf/JSON) → DLQ сразу, без ретраев.

### Docker-сборка

`Dockerfile` multi-stage:

1. `proto-builder` (`python:3.13-slim` + `grpcio-tools`): копирует `common_model` и
   `scripts/generate_proto.py`, генерирует `payments_pb2.py` и `payments_pb2.pyi`.
2. `runtime` (`python:3.13-slim`, non-root `app`): ставит `requirements.txt` (там `protobuf`,
   но нет `grpcio-tools`), копирует исходники и сгенерированные `*_pb2.py`/`*_pb2.pyi` из
   builder-стадии, устанавливает локальные пакеты `common_model`, `common_tools`, `payments`.

У сервисов `api`, `relay`, `consumer` (и остальных app-сервисов) свои теги образов
(`nebus-payments-<service>:local`), поэтому параллельная сборка Compose не конфликтует.
