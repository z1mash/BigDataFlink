# Туториал по запуску

## Требования
- Docker + Docker Compose
- Java 11 + Maven (для сборки Flink-джобы)

---

## Шаг 1 — Собрать Flink JAR

```bash
cd flink-job
mvn clean package -DskipTests
cd ..
```

После этого появится файл `flink-job/target/flink-pet-sales-1.0-SNAPSHOT.jar`.

---

## Шаг 2 — Запустить инфраструктуру

```bash
docker-compose up -d zookeeper kafka postgres flink-jobmanager flink-taskmanager
```

Подождать ~30 секунд пока всё поднимется. Проверить:
- Flink UI: http://localhost:8081
- PostgreSQL: localhost:5432, база `petshop`, user/pass: `postgres/postgres`

---

## Шаг 3 — Запустить Flink-джобу

Скопировать JAR в контейнер и отправить джобу:

```bash
docker cp flink-job/target/flink-pet-sales-1.0-SNAPSHOT.jar bigdataflink-flink-jobmanager-1:/opt/flink/

docker exec bigdataflink-flink-jobmanager-1 flink run \
  -e POSTGRES_URL=jdbc:postgresql://postgres:5432/petshop \
  -e POSTGRES_USER=postgres \
  -e POSTGRES_PASSWORD=postgres \
  -e KAFKA_BOOTSTRAP_SERVERS=kafka:29092 \
  -e KAFKA_TOPIC=pet-sales \
  /opt/flink/flink-pet-sales-1.0-SNAPSHOT.jar
```

Или через Flink UI (http://localhost:8081) → Submit New Job → загрузить JAR.

> Переменные окружения через `-e` не поддерживаются в `flink run`. Используйте UI или передайте параметры через `--` аргументы (см. ниже альтернативу).

**Альтернатива — через Flink Web UI:**
1. Открыть http://localhost:8081
2. Submit New Job → Upload JAR → выбрать `flink-pet-sales-1.0-SNAPSHOT.jar`
3. Entry Class: `com.bigdata.flink.PetSalesJob`
4. Нажать Submit

---

## Шаг 4 — Запустить producer (отправка данных в Kafka)

```bash
docker-compose up producer
```

Producer прочитает все CSV файлы из папки `data/` и отправит каждую строку как JSON-сообщение в топик `pet-sales`.

Логи можно смотреть:
```bash
docker-compose logs -f producer
```

---

## Шаг 5 — Проверить данные в PostgreSQL

Подключиться через DBeaver или psql:

```
Host: localhost
Port: 5432
Database: petshop
User: postgres
Password: postgres
```

Проверочные запросы:

```sql
SELECT COUNT(*) FROM fact_sales;
SELECT COUNT(*) FROM dim_customer;
SELECT COUNT(*) FROM dim_product;

-- Топ продаж по продуктам
SELECT p.name, SUM(f.total_price) as revenue
FROM fact_sales f
JOIN dim_product p ON f.product_id = p.product_id
GROUP BY p.name
ORDER BY revenue DESC
LIMIT 10;

-- Продажи по странам покупателей
SELECT c.country, COUNT(*) as sales_count
FROM fact_sales f
JOIN dim_customer c ON f.customer_id = c.customer_id
GROUP BY c.country
ORDER BY sales_count DESC;
```

---

## Структура модели звезда

```
                    dim_date
                       |
dim_customer ---- fact_sales ---- dim_product
                       |
dim_seller        dim_store
                       |
                  dim_supplier
```

**fact_sales** — таблица фактов с метриками: `quantity`, `total_price`

**Измерения:**
- `dim_customer` — данные покупателя и его питомца
- `dim_seller` — данные продавца
- `dim_product` — характеристики товара
- `dim_store` — данные магазина
- `dim_supplier` — данные поставщика
- `dim_date` — дата продажи

---

## Остановка

```bash
docker-compose down
```

Удалить данные PostgreSQL:
```bash
docker-compose down -v
```
