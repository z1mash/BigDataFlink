# Отчёт по лабораторной работе №3
## Streaming processing с помощью Apache Flink

---

## Цель работы

Реализовать потоковую обработку данных с помощью Apache Flink: чтение топика Kafka, трансформация данных в модель звезда и запись результата в PostgreSQL в режиме streaming.

---

## Используемые технологии

| Технология | Версия | Назначение |
|---|---|---|
| Apache Flink | 1.18 | Потоковая обработка данных |
| Apache Kafka | 7.4.0 (Confluent) | Брокер сообщений |
| PostgreSQL | 15 | Хранение трансформированных данных |
| Python | 3.11 | Producer — отправка данных в Kafka |
| Java | 11 | Flink-джоба |
| Docker / Docker Compose | — | Запуск инфраструктуры |

---

## Архитектура решения

```
CSV файлы (10 × 1000 строк)
        │
        ▼
   Python Producer
  (CSV → JSON)
        │
        ▼
  Apache Kafka
  топик: pet-sales
        │
        ▼
  Apache Flink Job
  (трансформация в модель звезда)
        │
        ▼
   PostgreSQL
  (модель звезда)
```

---

## Модель данных звезда

```
              dim_date
                 │
dim_customer ────┤
                 │
dim_seller ──── fact_sales ──── dim_product
                 │
dim_store ───────┤
                 │
dim_supplier ────┘
```

### Таблица фактов

**fact_sales** — содержит метрики продаж:
- `sale_id` — суррогатный ключ
- `customer_id`, `seller_id`, `product_id`, `store_id`, `supplier_id`, `date_id` — внешние ключи на измерения
- `quantity` — количество товара
- `total_price` — сумма продажи

### Таблицы измерений

| Таблица | Описание | Ключевые атрибуты |
|---|---|---|
| dim_customer | Покупатель | имя, email, страна, тип питомца |
| dim_seller | Продавец | имя, email, страна |
| dim_product | Товар | название, категория, цена, бренд, рейтинг |
| dim_store | Магазин | название, город, страна, телефон |
| dim_supplier | Поставщик | название, контакт, адрес |
| dim_date | Дата | день, месяц, год |

---

## Структура проекта

```
BigDataFlink/
├── data/                          # Исходные CSV файлы (10 файлов × 1000 строк)
│   ├── mock_data.csv
│   ├── mock_data(1).csv
│   └── ... mock_data(9).csv
├── producer/                      # Python producer
│   ├── producer.py                # Отправка CSV → JSON → Kafka
│   ├── requirements.txt
│   └── Dockerfile
├── flink-job/                     # Java Flink-джоба
│   ├── src/main/java/com/bigdata/flink/
│   │   ├── PetSalesJob.java       # Основная джоба
│   │   └── SaleRecord.java        # POJO модель входящей записи
│   ├── pom.xml
│   └── Dockerfile
├── sql/
│   └── init.sql                   # DDL схемы БД
├── docker-compose.yml             # Вся инфраструктура
├── TUTORIAL.md                    # Инструкция по запуску
└── report.md                      # Данный отчёт
```

---

## Реализация

### 1. Producer (Python)

Producer читает все CSV файлы из папки `data/`, преобразует каждую строку в JSON и отправляет в топик Kafka `pet-sales`.

```python
with open(filepath, encoding="utf-8") as f:
    reader = csv.DictReader(f)
    for row in reader:
        producer.send(TOPIC, value=dict(row))
```

### 2. Flink-джоба (Java)

Джоба читает топик Kafka, десериализует JSON в объект `SaleRecord`, затем параллельно записывает данные в 7 таблиц PostgreSQL через JDBC sink.

```java
KafkaSource<String> kafkaSource = KafkaSource.<String>builder()
    .setBootstrapServers(KAFKA_BROKERS)
    .setTopics(KAFKA_TOPIC)
    .setStartingOffsets(OffsetsInitializer.latest())
    .build();

DataStream<SaleRecord> records = env
    .fromSource(kafkaSource, WatermarkStrategy.noWatermarks(), "Kafka Source")
    .map(new JsonToSaleRecord());
```

Запись в каждую таблицу через `JdbcSink` с батчингом (100 записей / 2 секунды).

---

## Результаты

### Количество записей в PostgreSQL

| Таблица | Количество записей |
|---|---|
| fact_sales | 10 000 |
| dim_customer | 1 000 |
| dim_seller | 1 000 |
| dim_product | 1 000 |
| dim_store | 1 000 |
| dim_supplier | 1 000 |
| dim_date | 1 000 |

### Пример данных из fact_sales (с JOIN)

| sale_id | customer | product | category | quantity | total_price | date |
|---|---|---|---|---|---|---|
| 1 | Conni Leydon | Bird Cage | Food | 3 | 83.32 | 2/27/2021 |
| 2 | Alec Chamberlayne | Dog Food | Cage | 4 | 384.20 | 2/27/2021 |
| 3 | Vaughan Shapiro | Dog Food | Food | 6 | 11.58 | 11/30/2021 |

### Статус Flink-джобы

```
Pet Sales Star Schema Job — RUNNING
Job ID: b88bd631df4028a7afb8967f2863b106
```

---

## Инструкция по запуску

### Требования
- Docker + Docker Compose

### Шаг 1 — Собрать Flink JAR

Cборка maven выполняется внутри Docker:

```bash
cd flink-job
docker build --output type=local,dest=./target .
cd ..
```

После этого появится файл `flink-job/target/flink-pet-sales-1.0-SNAPSHOT.jar`.

### Шаг 2 — Запустить инфраструктуру

```bash
docker-compose up -d zookeeper kafka postgres flink-jobmanager flink-taskmanager
```

Подождать ~30 секунд. Проверить что Flink UI доступен: http://localhost:8081

### Шаг 3 — Запустить Flink-джобу

Скопировать JAR в контейнер и запустить джобу:

```bash
docker cp flink-job/target/flink-pet-sales-1.0-SNAPSHOT.jar bigdataflink-flink-jobmanager-1:/opt/flink/

docker exec bigdataflink-flink-jobmanager-1 flink run /opt/flink/flink-pet-sales-1.0-SNAPSHOT.jar
```

Джоба будет в статусе **RUNNING** в Flink UI (http://localhost:8081).

### Шаг 4 — Запустить producer

Producer читает CSV файлы и отправляет каждую строку как JSON в топик `pet-sales`:

```bash
docker-compose up producer
```

Логи:
```bash
docker-compose logs -f producer
```

### Шаг 5 — Проверить данные в PostgreSQL

Подключение:
```
Host: localhost  Port: 5432  Database: petshop  User/Password: postgres/postgres
```

```sql
-- Проверка количества записей
SELECT 'fact_sales' as t, COUNT(*) FROM fact_sales
UNION ALL SELECT 'dim_customer', COUNT(*) FROM dim_customer
UNION ALL SELECT 'dim_seller', COUNT(*) FROM dim_seller
UNION ALL SELECT 'dim_product', COUNT(*) FROM dim_product
UNION ALL SELECT 'dim_store', COUNT(*) FROM dim_store
UNION ALL SELECT 'dim_supplier', COUNT(*) FROM dim_supplier
UNION ALL SELECT 'dim_date', COUNT(*) FROM dim_date;

-- Пример аналитического запроса
SELECT p.category, SUM(f.total_price) as revenue
FROM fact_sales f
JOIN dim_product p ON f.product_id = p.product_id
GROUP BY p.category
ORDER BY revenue DESC;
```

---

## Выводы

В ходе лабораторной работы была реализована полноценная pipeline потоковой обработки данных:

1. Python-приложение эмулирует источник данных, читая CSV файлы и отправляя каждую строку как JSON-сообщение в Kafka
2. Apache Flink в режиме streaming читает сообщения из Kafka-топика и трансформирует плоскую структуру данных в модель звезда
3. Трансформированные данные записываются в PostgreSQL — 1 таблица фактов и 6 таблиц измерений
4. Вся инфраструктура развёрнута через Docker Compose
