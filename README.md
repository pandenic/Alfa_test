# Stream Analytics Pipeline

Конвейер обработки ордерлога в реальном времени: приём L3-событий биржи, публикация через Kafka, поддержание in-memory книги заявок со скользящими метриками и сохранение данных в ClickHouse.

## Быстрый старт (Docker)

### Требования

- Docker и Docker Compose
- [uv](https://docs.astral.sh/uv/) (для локальной разработки / генерации тестовых данных)

### 1. Подготовка данных

Поместите `GAZP.npz` в директорию `data/` или сгенерируйте синтетические тестовые данные:

```bash
uv run --with numpy scripts/generate_test_data.py
```

### 2. Настройка окружения

Для каждого сервиса в `docker/` есть свой env-файл. Скопируйте примеры и при необходимости отредактируйте:

```bash
cd docker
cp example.env.kafka           .env.kafka
cp example.env.rest-service    .env.rest-service
cp example.env.kafka-transport .env.kafka-transport
cp example.env.consumer        .env.consumer
cp example.env.clickhouse-writer .env.clickhouse-writer
```

### 3. Запуск через Docker

```bash
docker compose up --build -d
```

### 4. Проверка сервисов

```bash
# Проверка состояния
curl http://localhost:8080/api/v1/health

# Получение среза ордерлога (записи 0-9)
curl "http://localhost:8080/api/v1/orderlog?symbol=GAZP&from=0&to=10"

# Потоковая передача событий (Ctrl-C для остановки)
curl -N "http://localhost:8080/api/v1/online?symbol=GAZP&from=0"
```

### 5. Остановка стека

```bash
docker compose down
```

## Доступ к ClickHouse

ClickHouse доступен на хост-машине. Подключение через DBeaver, DataGrip или CLI-клиент.

| Параметр  | Значение            |
|-----------|---------------------|
| Хост      | `localhost`         |
| HTTP-порт | `8123`              |
| TCP-порт  | `9000`              |
| Имя пользователя | `default`   |
| Пароль    | *(пустой, без пароля)* |
| База данных | `stream_analytics` |

**Настройка DBeaver:**
1. Новое подключение -> ClickHouse
2. Хост: `localhost`, Порт: `8123`
3. Имя пользователя: `default`, Пароль: оставить пустым
4. База данных: `stream_analytics`

**CLI:**

```bash
docker exec -it stream-clickhouse clickhouse-client

# Затем внутри клиента:
SELECT count() FROM stream_analytics.orderlog;
SELECT * FROM stream_analytics.orderbook ORDER BY orderlog_idx DESC LIMIT 10;
```

**Таблицы:**

- `stream_analytics.orderlog` — сырые L3-события ордерлога (idx, DateTime, OrderID, Price, Size, Action, Side, DealID, DealPrice)
- `stream_analytics.orderbook` — агрегированные снимки (orderlog_idx, best_bid, best_ask, mid_price, avg_mid_60). Поле `orderlog_idx` ссылается на позицию в ордерлоге в момент генерации снимка.

## Доступ к Kafka

Kafka доступна на хост-машине в режиме PLAINTEXT (без аутентификации).

| Параметр         | Значение         |
|------------------|------------------|
| Bootstrap-сервер | `localhost:9092` |
| Безопасность     | PLAINTEXT (нет)  |
| Топики           | `orderlog`, `orderbook` |

**Offset Explorer / Conduktor / любой Kafka UI:**
1. Bootstrap servers: `localhost:9092`
2. Аутентификация не требуется

**CLI (из контейнера Kafka):**

```bash
# Список топиков
docker exec -it stream-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --list

# Чтение топика orderlog с начала
docker exec -it stream-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic orderlog --from-beginning --max-messages 5

# Чтение топика orderbook с начала
docker exec -it stream-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic orderbook --from-beginning --max-messages 5
```

## Запуск тестов

У каждого сервиса свой набор тестов. Запуск из соответствующей директории:

```bash
# REST-сервис (14 тестов)
cd rest_service && uv sync --dev && uv run pytest tests/ -v

# Kafka transport (9 тестов)
cd kafka_transport && uv sync --dev && uv run pytest tests/ -v

# Consumer / логика книги заявок (15 тестов)
cd consumer && uv sync --dev && uv run pytest tests/ -v

# ClickHouse writer (6 тестов)
cd clickhouse_writer && uv sync --dev && uv run pytest tests/ -v
```

## Качество кода

```bash
uvx ruff check .
uvx ruff format .
```

## Конфигурация

Каждый сервис читает конфигурацию из переменных окружения через `pydantic-settings`. В Docker переменные загружаются из отдельных `.env.*`-файлов в `docker/`. Для локальной разработки каждый сервис имеет свой `.env.<имя-сервиса>` в корневой директории.

| Переменная                | Сервис(ы)             | По умолчанию         | Описание                        |
|---------------------------|-----------------------|----------------------|---------------------------------|
| `DATA_DIR`                | rest-service          | `data`               | Путь к .npz-файлам данных      |
| `STREAM_DELAY_SEC`        | rest-service          | `0.0001`             | Задержка между потоковыми событиями |
| `HOST`                    | rest-service          | `0.0.0.0`            | Адрес привязки                  |
| `PORT`                    | rest-service          | `8080`               | Порт привязки                   |
| `REST_SERVICE_URL`        | kafka-transport       | `http://localhost:8080` | URL REST-сервиса             |
| `REST_API_PREFIX`         | kafka-transport       | `/api/v1`            | Префикс пути REST API           |
| `SYMBOL`                  | kafka-transport       | `GAZP`               | Символ инструмента              |
| `BATCH_AHEAD`             | kafka-transport       | `100000`             | Записей для batch-загрузки при восстановлении |
| `KAFKA_BOOTSTRAP_SERVERS` | все кроме rest        | `localhost:9092`     | Адрес брокера Kafka             |
| `KAFKA_TOPIC`             | kafka-transport       | `orderlog`           | Целевой топик Kafka             |
| `KAFKA_INPUT_TOPIC`       | consumer              | `orderlog`           | Входной топик consumer          |
| `KAFKA_OUTPUT_TOPIC`      | consumer              | `orderbook`          | Выходной топик для снимков      |
| `KAFKA_ORDERLOG_TOPIC`    | clickhouse-writer     | `orderlog`           | Топик-источник ордерлога        |
| `KAFKA_ORDERBOOK_TOPIC`   | clickhouse-writer     | `orderbook`          | Топик-источник книги заявок     |
| `KAFKA_CONSUMER_GROUP`    | consumer, ch-writer   | различается          | ID группы потребителей Kafka     |
| `CLICKHOUSE_HOST`         | clickhouse-writer     | `localhost`          | Хост сервера ClickHouse         |
| `CLICKHOUSE_PORT`         | clickhouse-writer     | `8123`               | HTTP-порт ClickHouse            |
| `BATCH_SIZE`              | clickhouse-writer     | `5000`               | Строк на batch-вставку в ClickHouse |
| `FLUSH_INTERVAL_SEC`      | clickhouse-writer     | `2.0`                | Макс. секунд между сбросами     |
| `LOG_LEVEL`               | все                   | `INFO`               | Уровень логирования             |

## Структура проекта

```
Alfa_test/
├── docker/
│   ├── docker-compose.yml
│   ├── Dockerfile                    # Общий (kafka-transport, consumer, clickhouse-writer)
│   ├── Dockerfile.rest_service       # REST-сервис (включает curl для healthcheck)
│   ├── .env.kafka                    # Конфигурация брокера Kafka
│   ├── .env.rest-service             # Конфигурация REST-сервиса
│   ├── .env.kafka-transport          # Конфигурация Kafka transport
│   ├── .env.consumer                 # Конфигурация Consumer
│   ├── .env.clickhouse-writer        # Конфигурация ClickHouse writer
│   └── example.env.*                 # Шаблоны-примеры для всех вышеперечисленных
├── rest_service/
│   ├── src/
│   │   ├── main.py                   # Фабрика приложения, логирование
│   │   ├── config.py                 # pydantic-settings
│   │   ├── dependencies.py           # Провайдеры DI для FastAPI
│   │   ├── exception.py              # Пользовательские HTTP-исключения
│   │   ├── endpoints/
│   │   │   └── endpoints.py          # /health, /orderlog, /online
│   │   └── services/
│   │       └── orderlog_service.py   # Загрузка датасетов, потоковая передача, health
│   └── tests/
├── kafka_transport/
│   ├── src/
│   │   ├── main.py                   # Восстановление пропуска + онлайн-поток
│   │   ├── config.py                 # pydantic-settings
│   │   └── services/
│   │       ├── kafka_service.py      # Управление топиками, producer, публикация
│   │       └── rest_client.py        # HTTP-клиент для REST-сервиса
│   └── tests/
├── consumer/
│   ├── src/
│   │   ├── main.py                   # Цикл Kafka consumer
│   │   ├── config.py                 # pydantic-settings
│   │   └── services/
│   │       ├── orderbook.py          # L3 книга заявок с логикой торговых пачек
│   │       └── kafka_helpers.py      # Фабрики consumer/producer
│   └── tests/
├── clickhouse_writer/
│   ├── src/
│   │   ├── main.py                   # Потребитель двух топиков, batch-вставки
│   │   ├── config.py                 # pydantic-settings
│   │   └── services/
│   │       └── clickhouse_service.py # Подключение, flush_orderlog, flush_orderbook
│   ├── init/
│   │   └── init.sql                  # DDL для базы stream_analytics
│   └── tests/
├── data/
│   └── GAZP.npz                      # Датасет L3 ордерлога
├── scripts/
│   └── generate_test_data.py
├── Explanations.md
└── pyproject.toml                    # Корневой конфиг ruff
```

## Схема данных

| Поле       | Тип    | Описание                                 |
|------------|--------|------------------------------------------|
| DateTime   | int64  | Временная метка в unixtime (микросекунды) |
| OrderID    | int64  | Идентификатор ордера                     |
| Price      | float64| Запрашиваемая цена                       |
| Size       | uint32 | Запрашиваемое количество                 |
| Action     | int8   | 0=отмена, 1=выставление, 2=сделка        |
| Side       | str    | B=покупка, S=продажа                     |
| DealID     | int64  | ID сделки (0 если не сделка)             |
| DealPrice  | float64| Цена исполнения сделки                   |

## Обзор архитектуры

Проект реализует событийно-ориентированный конвейер потоковой аналитики, состоящий из четырёх Python-микросервисов и двух инфраструктурных компонентов, взаимодействующих через топики Apache Kafka.

**Поток данных:** REST-сервис -> Kafka Transport -> Kafka (топик `orderlog`) -> Consumer + ClickHouse Writer. Consumer обрабатывает события, строит книгу заявок и публикует снимки во второй топик Kafka (`orderbook`). ClickHouse Writer подписывается на оба топика и выполняет batch-вставки строк в две таблицы ClickHouse.

Все сервисы следуют единообразной слоистой структуре: `config.py` (pydantic-settings), `services/` (бизнес-логика), `main.py` (точка входа / оркестрация). Конфигурация загружается из переменных окружения. Во всех сервисах используется структурированное JSON-логирование (structlog).

### REST-сервис

FastAPI-приложение с тремя эндпоинтами под `/api/v1`: `/health` (статус + информация об активных потоках), `/orderlog` (получение записей по диапазону индексов), `/online` (потоковая передача NDJSON с keep-alive). Загружает `.npz`-датасеты с диска в память при первом запросе.

### Kafka Transport

Мост между REST и Kafka. При запуске выполняет восстановление пропуска: запрашивает последний offset в топике Kafka, пакетно загружает недостающий интервал через `GET /orderlog`, затем переключается на потоковую передачу через `GET /online`.

### Consumer (Stream Processor)

Читает события ордерлога из Kafka и поддерживает in-memory L3 книгу заявок. Отслеживает все активные ордера по OrderID, обрабатывает новые ордера (Action=1), отмены (Action=0) и сделки (Action=2), включая частичное исполнение. Реализует буферизацию торговых пачек: во время последовательности сделок (когда книга временно пересечена) обновления не отправляются до завершения пачки. Вычисляет лучшие цены bid/ask и скользящее среднее mid-price за последние 60 обновлений. Публикует снимки книги заявок (с соответствующим индексом ордерлога) во второй топик Kafka.

### ClickHouse Writer

Kafka-потребитель двух топиков, подписанный на `orderlog` и `orderbook`. Накапливает строки в памяти и выполняет batch-вставки в таблицы ClickHouse `stream_analytics.orderlog` и `stream_analytics.orderbook`, сбрасывая данные по порогу количества строк или временному интервалу. Таблица `orderbook` содержит столбец `orderlog_idx`, ссылающийся на позицию в ордерлоге в момент генерации каждого снимка.

## Что стоит сделать перед выкаткой на прод

- Настроить аутентификацию в Kafka и ClickHouse: придумать логин / пароль
- Настроить TLS для сервисов
- Добавить Vault для хранения секретов
- Завернуть в k8s и настроить партицирование для Kafka и репликацию для ClickHouse.
- Добавить prometheus и grafana для мониторинга
- Настроить идемпотентность
- Настроить CI / CD
- Провалидировать настройки Kafka
