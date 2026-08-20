# Сервис импорта остатков

Backend-сервис импорта CSV-снимков остатков товаров по складам.

Стек: **Python 3.12**, **FastAPI**, **PostgreSQL**, **MinIO**, **Celery**, **RabbitMQ**, **Docker Compose**.

## Быстрый старт

Нужны Docker и Docker Compose. Проект рассчитан на Linux-окружение; на Windows работает через Docker Desktop.

Если каталог проекта содержит не-ASCII символы, задайте имя проекта явно и при необходимости отключите BuildKit (уже есть в `.env.example`):

```bash
docker compose -p stock-import up -d --build
```

```bash
cp .env.example .env
docker compose up -d --build
```

Миграции применяются автоматически при старте `api`. Swagger: [http://localhost:8000/docs](http://localhost:8000/docs).

Проверка готовности:

```bash
curl -s http://localhost:8000/health
curl -s http://localhost:8000/ready
```

Простой импорт через потоковый эндпоинт (удобно для Swagger/проверки):

```bash
python scripts/stream_upload.py examples/success.csv
```

Полный multipart upload напрямую в MinIO:

```bash
bash scripts/multipart_upload.sh examples/success.csv
```

Остановка:

```bash
docker compose down
```

## Архитектура

```
Клиент
  → FastAPI создаёт сессию загрузки
  → выдаёт presigned URL частей multipart
  → клиент загружает файл напрямую в MinIO (incoming/{upload_id})
  → клиент завершает сессию загрузки
  → объект копируется в неизменяемый ключ reports/{report_id}/original.csv
  → в одной транзакции создаются отчёт (pending) и событие outbox
  → beat публикует report_id в RabbitMQ
  → worker Celery (concurrency=1) обрабатывает CSV
  → поток в PostgreSQL COPY (staging)
  → set-based валидация
  → одной транзакцией применяются склады/товары/остатки
  → отчёт получает статус completed или failed
```

Компоненты Compose: `postgres`, `minio`, `minio-init`, `rabbitmq`, `api`, `worker`, `beat`.

Транзакционный outbox исключает ситуацию «отчёт создан, а задача безвозвратно не опубликована». Beat забирает неопубликованные события и кладёт в очередь только `report_id`.

## Команды

| Действие | Команда |
| --- | --- |
| Запуск | `docker compose up -d --build` |
| Миграции | `docker compose run --rm api alembic upgrade head` |
| Тесты | `make test` или `docker compose run --rm -e DATABASE_URL=postgresql+psycopg://stock:stock@postgres:5432/stock_import_test api pytest -q` |
| Линтер | `docker compose run --rm api ruff check src tests` |
| Форматтер | `docker compose run --rm api ruff format src tests` |
| Проверка типов | `docker compose run --rm api mypy src/stock_import` |
| Всё сразу | `make check` |

Pre-commit (опционально, на хосте):

```bash
pip install pre-commit
pre-commit install
```

Переменные окружения описаны в `.env.example`. Секреты в код не попадают.

## API

Базовый префикс: `/api/v1`.

- `POST /api/v1/uploads` — создать сессию загрузки
- `POST /api/v1/uploads/{id}/parts` — presigned URL частей
- `POST /api/v1/uploads/{id}/complete` — завершить multipart
- `POST /api/v1/uploads/{id}/abort` — отмена и очистка multipart
- `PUT /api/v1/uploads/{id}/content` — потоковая загрузка для Swagger/проверки
- `GET /api/v1/reports` — список отчётов, пагинация `offset`/`limit`
- `GET /api/v1/reports/{id}` — статус и счётчики
- `GET /api/v1/reports/{id}/errors` — ошибки CSV
- `GET /api/v1/reports/{id}/download` — presigned GET оригинала
- `GET /api/v1/warehouses|products|stocks` — справочники; stocks фильтруются по `warehouse_code` и `sku`
- `GET /health`, `/ready`, `/health/postgres|minio|rabbitmq`

Инициализация и complete/stream идемпотентны: повторный complete уже завершённой сессии возвращает тот же `report_id`. `size_bytes` обязателен: по нему проверяется полнота multipart и фактический размер объекта. В статусе `finalizing` нельзя запросить новые части, переключить способ загрузки или вызвать abort; повтор допускается только тем же методом. Зависшая финализация снимается beat после `FINALIZING_GRACE_SECONDS`.

### Пример: потоковая загрузка

```bash
UPLOAD_ID=$(curl -sS http://localhost:8000/api/v1/uploads \
  -H 'Content-Type: application/json' \
  -d '{"filename":"success.csv","size_bytes":180,"content_type":"text/csv"}' \
  | python -c "import json,sys; print(json.load(sys.stdin)['upload_id'])")

curl -sS -X PUT "http://localhost:8000/api/v1/uploads/$UPLOAD_ID/content" \
  -F "file=@examples/success.csv;type=text/csv"
```

### Пример: multipart напрямую в MinIO

1. `POST /api/v1/uploads` — получить `upload_id` и `part_size_bytes`.
2. `POST /api/v1/uploads/{id}/parts` с `{"part_numbers":[1]}` — получить presigned PUT.
3. `curl -T file PUT <url>` — загрузить часть, сохранить заголовок `ETag`.
4. `POST /api/v1/uploads/{id}/complete` с `{"parts":[{"part_number":1,"etag":"..."}]}`.
5. Поллить `GET /api/v1/reports/{report_id}`, пока статус не `completed` или `failed`.

Готовый скрипт: `scripts/multipart_upload.sh`.

Для браузерной загрузки в MinIO нужны CORS и доступ к `ETag` (`ExposeHeaders`). Это настраивается в `scripts/init-minio.sh`. Presigned URL подписываются на `MINIO_PUBLIC_ENDPOINT` (`http://localhost:9000` с хоста), тогда как API/worker ходят на `MINIO_ENDPOINT` (`http://minio:9000` в Docker-сети).

## Формат CSV и нормализация

Обязательные колонки: `warehouse_code`, `warehouse_name`, `sku`, `product_name`, `quantity`.

- Кодировка UTF-8, допускается BOM.
- Разделитель `,`, заголовок обязателен, поля в кавычках и переносы строк поддерживаются стандартным CSV.
- Пробелы по краям всех ячеек обрезаются.
- Регистр кодов **не** меняется: `MSK-1` и `msk-1` — разные склады.
- Внутренние пробелы сохраняются.
- `quantity` после trim должен совпадать с `^[0-9]+$` и помещаться в BIGINT. `10.0`, `-1`, `+10`, пустая строка — ошибки.

Ограничения длины: коды 64, названия 255, одна CSV-запись 8192 байт. NUL и некорректный UTF-8 — ошибка всего отчёта.

## Всё или ничего

Основные таблицы не меняются, пока CSV не прошёл полную валидацию. Применение идёт одной PostgreSQL-транзакцией:

1. upsert складов;
2. upsert товаров;
3. upsert остатков;
4. обнуление отсутствующих пар только для складов текущего отчёта;
5. `status=completed` в той же транзакции.

Любая ошибка откатывает транзакцию. `failed` и `report_errors` пишутся отдельной транзакцией. Staging (`report_rows`) загружается через `COPY` и не держит весь файл в памяти Python.

Счётчики:

- `created` — пар склад+товар не было, строка есть в CSV;
- `updated` — пара уже была и есть в CSV (даже если quantity не изменился);
- `zeroed` — пара была на складе из отчёта, строки в CSV нет, quantity был больше 0; устанавливается в 0. Уже нулевые остатки не считаются и не обновляются.

## Конкурентность

Для тестового решения:

- отчёты применяются в порядке успешного завершения загрузки (`apply_sequence`);
- `apply_sequence` выдаётся под `pg_advisory_xact_lock` до коммита сессии загрузки, поэтому номер совпадает с порядком фиксации;
- одна очередь Celery, `worker --concurrency=1`;
- дополнительный `pg_advisory_xact_lock` на применение снимка;
- если пришла задача более позднего отчёта, worker не применяет её и ретраит, пока не обработан предыдущий `pending/processing`.

Ограничение: пропускная способность упирается в один worker. В production валидацию и COPY можно распараллелить, а применение сериализовать по складам (партиции/лок на `warehouse_code`) или через очередь apply-событий.

Повторная доставка Celery безопасна: `completed` повторно остатки не меняет. Зависший `processing` снимается по lease (`PROCESSING_LEASE_SECONDS`). Во время обработки worker продлевает lease отдельной транзакцией (heartbeat по прочитанным байтам), чтобы долгий импорт не считался зависшим. После исчерпания попыток (`MAX_PROCESSING_ATTEMPTS` / Celery retries) отчёт переводится в `failed` с `technical_error`. Временные ошибки MinIO/PostgreSQL снимают claim и возвращают отчёт в `pending`, чтобы ближайший retry мог взять его снова. Повторная постановка `pending` в очередь идёт только если с `last_enqueued_at` прошло `STALE_PENDING_SECONDS` (по умолчанию 5 минут).

## Защита от опасного снимка

После подсчёта метрик отчёт сохраняет `snapshot_warning`:

- доля падения числа строк относительно предыдущего completed-отчёта, который затрагивал те же склады;
- доля обнулений среди ненулевых остатков складов текущего отчёта.

По умолчанию это **только флаг**, импорт не блокируется (`SNAPSHOT_BLOCK=false`), чтобы не ломать обязательные сценарии задания. Ручное подтверждение и dry-run можно добавить поверх этого поля.

## Предметные неоднозначности

- Во входном CSV нет `generated_at`. Снимок считается актуальным на момент успешной загрузки, а не на момент выгрузки во внешней системе.
- Нельзя выразить полностью пустой склад: отсутствие склада в файле означает «не трогать», а пустой склад без единой строки в CSV передать нельзя.
- Структурно валидный CSV может быть логически неполным (забыли SKU — он обнулится). Отсюда предупреждение `snapshot_warning`.
- Товары и склады автоматически не удаляются.
- Конкурентные отчёты применяются строго по `apply_sequence`.

Расширение для production — отдельный manifest (JSON рядом с CSV или как первый объект загрузки):

```json
{
  "generated_at": "2026-08-20T12:00:00Z",
  "external_report_id": "erp-stock-2026-08-20",
  "version": 3,
  "warehouse_codes": ["MSK-1", "SPB-1"],
  "expected_rows": 120000,
  "checksum_sha256": "..."
}
```

По нему можно отвергать устаревшие снимки, проверять полноту и требовать ручное подтверждение.

## Примеры CSV

| Файл | Сценарий |
| --- | --- |
| `examples/success.csv` | успешный импорт двух складов |
| `examples/update_and_zero.csv` | обновление MSK-1 и обнуление отсутствующего SKU |
| `examples/multi_warehouse.csv` | несколько складов |
| `examples/bom.csv` | UTF-8 с BOM |
| `examples/duplicates.csv` | дубликат warehouse_code+sku |
| `examples/invalid_quantity.csv` | отрицательный / дробный / нечисловой quantity |
| `examples/name_conflict.csv` | разные названия одного склада/SKU |
| `examples/missing_columns.csv` | нет обязательной колонки |
| `examples/empty_fields.csv` | пустые обязательные поля |

## Структура проекта

```
src/stock_import/
  api/                 HTTP API версии 1
  application/         сценарии: загрузка, обработка, outbox, справочники
  domain/              статусы и ошибки
  csv_pipeline/        поток CSV → COPY → SQL-валидация → применение
  infrastructure/      модели SQLAlchemy, MinIO
  workers/             задачи Celery
examples/              демонстрационные CSV
alembic/               миграции
```

## Ограничения и риски для production

- Один apply-worker: просто и безопасно, но не масштабируется линейно.
- Staging на 1 ГБ CSV занимает место в PostgreSQL на время обработки.
- Нет аутентификации API; лимит только на число активных сессий загрузки. Для production нужны authN/Z и ограниченный CORS.
- Checksum считается во время чтения worker'ом, а не на стороне клиента.
- Presigned URL живут `PRESIGNED_TTL_SECONDS` (15 минут).
- Незавершённые multipart чистятся задачей истечения сессий в beat.
- Тесты используют отдельную базу `stock_import_test` и не очищают рабочую `stock_import`.

Возможные улучшения: authN/Z, per-warehouse apply, manifest с `generated_at`, dry-run, ручной approve подозрительных снимков, object lock на `reports/`.
